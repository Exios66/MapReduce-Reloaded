// Package worker runs tasks for a coordinator (§3.1): it registers, then
// repeatedly asks for a task, runs it and reports the outcome, until the
// coordinator tells it to shut down.
//
// Map output stays in the worker's own work directory. A worker that
// advertises a shuffle address serves it from there, and reducers fetch it
// over the network (§3.1 step 5). A worker without one writes to a directory
// shared by all workers, and reducers read it from there by URI. The map
// output of a job that asks for the storage shuffle goes to the storage that
// holds the job's output instead, where it outlives the worker (ADR 0026).
package worker

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
	"github.com/exios66/mapreduce-reloaded/go/internal/extsort"
	"github.com/exios66/mapreduce-reloaded/go/internal/formats/kv"
	"github.com/exios66/mapreduce-reloaded/go/internal/logs"
	"github.com/exios66/mapreduce-reloaded/go/internal/shuffle"
	"github.com/exios66/mapreduce-reloaded/go/internal/storage"
	"github.com/exios66/mapreduce-reloaded/go/internal/task"
	"github.com/exios66/mapreduce-reloaded/go/internal/udfhost"
	"github.com/exios66/mapreduce-reloaded/go/internal/wire"
	"github.com/exios66/mapreduce-reloaded/go/pkg/api"
)

// defaultWait is how long to wait when the coordinator sends no assignment
// this worker understands.
const defaultWait = time.Second

// Worker runs tasks for one coordinator.
type Worker struct {
	coordinator pb.CoordinatorServiceClient
	workDir     string // where map output goes
	info        *pb.WorkerInfo
	shuffle     shuffle.Clients
	id          string
	logger      *slog.Logger
	stats       stats
	pruning     atomic.Bool // a prune is deleting ended jobs' map output
	freeBytes   func(dir string) (uint64, error)

	// MinFreeDisk is the free space, in bytes, the work directory's file
	// system must have before the worker takes a task. Zero means any.
	MinFreeDisk uint64
	// KeepEndedJobs keeps the map output of jobs that have ended, for
	// debugging and for tests that inspect it.
	KeepEndedJobs bool
	// PythonHost is the command that runs Python job files, if any (ADR 0029).
	PythonHost []string
}

// New returns a worker that writes map output under workDir. If
// info.ShuffleAddress is set, the caller serves workDir there with a
// shuffle.Server.
func New(coordinator pb.CoordinatorServiceClient, workDir string, info *pb.WorkerInfo) *Worker {
	return &Worker{coordinator: coordinator, workDir: workDir, info: info, logger: slog.Default(), freeBytes: freeBytes}
}

// Capabilities says what this program's workers can run, for WorkerInfo: the
// programs compiled into it, job files in Go and, if python, in Python,
// and every codec and storage backend it has (ADR 0027).
func Capabilities(python bool) *pb.WorkerCapabilities {
	languages := []string{wire.LanguageGo}
	if python {
		languages = append(languages, wire.LanguagePython)
	}
	return &pb.WorkerCapabilities{
		Programs:         api.Programs(),
		JobFileLanguages: languages,
		Codecs:           kv.Codecs(), StorageSchemes: storage.Schemes(),
	}
}

// fatalError is the error of an attempt that no attempt of the job can
// avoid: the worker cannot load or validate the job's program (#176).
type fatalError struct{ err error }

func (e *fatalError) Error() string { return e.err.Error() }
func (e *fatalError) Unwrap() error { return e.err }

// errForgotten means the coordinator no longer knows this worker: it
// declared it dead (§3.3), or restarted.
var errForgotten = errors.New("the coordinator forgot this worker")

// errShutdown ends a session when a disk-space poll receives shutdown.
var errShutdown = errors.New("the coordinator is shutting down")

// Run registers and runs tasks until the coordinator says to shut down, or
// ctx is done, or an RPC fails. If the coordinator forgets the worker,
// cannot be reached, as while it restarts, cancels a call, as when it stops,
// or fails one with Internal, as when a handler panics, the worker registers
// again under a new ID.
func (w *Worker) Run(ctx context.Context) (err error) {
	defer func() { err = errors.Join(err, w.shuffle.Close()) }()
	for {
		err = w.session(ctx)
		switch {
		case errors.Is(err, errForgotten):
		case slices.Contains([]codes.Code{codes.Unavailable, codes.Canceled, codes.Internal}, status.Code(err)):
			select { // registering waits for the coordinator, but it may fail again at once
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(defaultWait):
			}
		default:
			return err
		}
		w.logger.Warn("registering again", "err", err)
	}
}

// session registers, then runs tasks under that registration, sending
// heartbeats while it does. It ends with errForgotten if a heartbeat says
// to register again.
func (w *Worker) session(parent context.Context) error {
	// Wait for the coordinator to come up: workers may start before it.
	reg, err := w.coordinator.RegisterWorker(parent, &pb.RegisterWorkerRequest{Worker: w.info}, grpc.WaitForReady(true))
	if err != nil {
		return fmt.Errorf("register: %w", err)
	}
	w.stats.registrations.Add(1)
	w.id = reg.GetWorkerId()
	w.logger = slog.Default().With("worker", w.id)
	w.logger.Info("registered", "heartbeat_interval", reg.GetHeartbeatInterval().AsDuration())
	ctx, end := context.WithCancelCause(parent)
	defer end(nil)
	cur := new(current)
	go w.heartbeat(ctx, end, w.id, reg.GetHeartbeatInterval().AsDuration(), cur)
	err = w.serve(ctx, cur)
	if cause := context.Cause(ctx); errors.Is(cause, errForgotten) {
		return cause
	}
	return err
}

// serve runs tasks until the coordinator says to shut down, or ctx is
// done, or an RPC fails. An attempt runs under its own context, which a
// heartbeat cancels if the coordinator says to stop it.
// It waits for disk space before each task request. Unknown-worker replies
// return errForgotten; other RPC and context errors propagate. Task failures
// are reported to the coordinator and do not themselves end the loop.
func (w *Worker) serve(ctx context.Context, cur *current) error {
	for {
		if err := w.waitForDisk(ctx); err != nil {
			if errors.Is(err, errShutdown) {
				return nil
			}
			return err
		}
		resp, err := w.requestTask(ctx, false)
		if err != nil {
			return err
		}
		var report *pb.ReportTaskRequest
		user := &logs.Tail{Max: maxLog}
		switch a := resp.GetAssignment().(type) {
		case *pb.RequestTaskResponse_MapTask:
			log, done := w.attemptLogger(a.MapTask.GetAttempt()), w.stats.start(mapKind)
			log.Info("task started", "input", a.MapTask.GetSplit().GetUri(), "offset", a.MapTask.GetSplit().GetOffset(), "length", a.MapTask.GetSplit().GetLength(), "skip_records", len(a.MapTask.GetSkipRecords()))
			began := time.Now()
			actx, stop := cur.start(ctx, a.MapTask.GetAttempt())
			outputs, counts, err := w.runMap(actx, a.MapTask, user.Logger(log), cur.advance)
			stop()
			done(err)
			logEnd(log, began, err)
			report = w.finish(cur, a.MapTask.GetAttempt(), log, outputs, counts, err)
		case *pb.RequestTaskResponse_ReduceTask:
			log, done := w.attemptLogger(a.ReduceTask.GetAttempt()), w.stats.start(reduceKind)
			log.Info("task started", "sources", len(a.ReduceTask.GetSources()), "skip_records", len(a.ReduceTask.GetSkipRecords()))
			began := time.Now()
			actx, stop := cur.start(ctx, a.ReduceTask.GetAttempt())
			counts, err := w.runReduce(actx, a.ReduceTask, user.Logger(log), cur.advance)
			stop()
			done(err)
			logEnd(log, began, err)
			report = w.finish(cur, a.ReduceTask.GetAttempt(), log, nil, counts, err)
		case *pb.RequestTaskResponse_Shutdown:
			return nil
		default:
			wait := defaultWait
			if d := resp.GetWait().GetRetryAfter(); d != nil {
				wait = d.AsDuration()
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(wait):
			}
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err() // the coordinator forgot the attempt with the worker
		}
		if report == nil {
			continue
		}
		report.Log = user.String()
		_, err = w.coordinator.ReportTask(ctx, report)
		if status.Code(err) == codes.NotFound {
			// The coordinator no longer knows the job, as after a restart
			// without its log or once it forgets an ended job: there is
			// no one to tell, and the worker can still run other jobs.
			w.logger.Warn("report for an unknown job dropped", "err", err)
			continue
		}
		if err != nil {
			return fmt.Errorf("report task: %w", err)
		}
	}
}

// logEnd logs that an attempt that began at began has ended with err. A
// failure is logged again, with its kind, when it is reported.
func logEnd(log *slog.Logger, began time.Time, err error) {
	log.Info("task ended", "seconds", time.Since(began).Seconds(), "ok", err == nil)
}

func (w *Worker) requestTask(ctx context.Context, paused bool) (*pb.RequestTaskResponse, error) {
	resp, err := w.coordinator.RequestTask(ctx, &pb.RequestTaskRequest{WorkerId: w.id, Paused: paused})
	if status.Code(err) == codes.NotFound {
		return nil, errForgotten
	}
	if err != nil {
		return nil, fmt.Errorf("request task: %w", err)
	}
	return resp, nil
}

// finish returns the report on an attempt, or nil if the coordinator said
// to stop it, and so has nothing to hear.
func (w *Worker) finish(cur *current, attempt *pb.TaskAttemptId, log *slog.Logger, outputs []*pb.PartitionLocation, counts map[string]int64, err error) *pb.ReportTaskRequest {
	if cur.cancelled() {
		log.Info("attempt stopped by the coordinator")
		return nil
	}
	return w.report(attempt, log, outputs, counts, err)
}

// current is the attempt a session runs, shared with its heartbeats.
type current struct {
	mu      sync.Mutex
	attempt *pb.TaskAttemptId // nil between attempts
	cancel  context.CancelFunc
	stopped bool // the coordinator said to stop the last attempt

	// progress is the float32 bits of the fraction of the attempt's input
	// processed. The attempt writes it once per record or read, so it is not
	// guarded by mu.
	progress atomic.Uint32
}

// start makes attempt the current one, and returns its context and a
// function to call when it ends.
func (c *current) start(ctx context.Context, attempt *pb.TaskAttemptId) (context.Context, func()) {
	actx, cancel := context.WithCancel(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.attempt, c.cancel, c.stopped = attempt, cancel, false
	c.progress.Store(0)
	return actx, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.attempt = nil
		cancel()
	}
}

// running lists the current attempt, if any, with its progress, for a
// heartbeat.
func (c *current) running() []*pb.TaskProgress {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.attempt == nil {
		return nil
	}
	return []*pb.TaskProgress{{Attempt: c.attempt, FractionDone: math.Float32frombits(c.progress.Load())}}
}

// advance records that the current attempt has processed fraction of its
// input. The reported fraction never decreases and never exceeds 1; a
// fraction that is NaN or not above the last is ignored. Only the attempt's
// goroutine may call it.
func (c *current) advance(fraction float64) {
	if !(fraction > 0) { // also NaN
		return
	}
	if f := float32(min(fraction, 1)); f > math.Float32frombits(c.progress.Load()) {
		c.progress.Store(math.Float32bits(f))
	}
}

// stop cancels the current attempt if it is one of attempts.
func (c *current) stop(attempts []*pb.TaskAttemptId) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, a := range attempts {
		if c.attempt != nil && proto.Equal(a, c.attempt) {
			c.cancel()
			c.stopped = true
		}
	}
}

// cancelled reports whether the coordinator said to stop the last attempt.
func (c *current) cancelled() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stopped
}

// heartbeat tells the coordinator every interval that worker id is alive,
// and which attempt it runs and how far it has got, until ctx is done.
// Asking for a task counts as a heartbeat too; these cover the time a task
// runs. The reply may say to stop the attempt (§3.6), or to end the session
// with errForgotten, and lists the jobs still running so the worker can
// delete the others' map output. A failed heartbeat is not retried: the
// next one, or the next task request, tells the coordinator.
func (w *Worker) heartbeat(ctx context.Context, end context.CancelCauseFunc, id string, interval time.Duration, cur *current) {
	if interval <= 0 {
		return
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			sent := time.Now()
			resp, err := w.coordinator.Heartbeat(ctx, &pb.HeartbeatRequest{WorkerId: id, Running: cur.running()})
			switch {
			case err != nil:
			case resp.GetReregister():
				end(errForgotten)
				return
			default:
				cur.stop(resp.GetCancel())
				if a := resp.GetActiveJobs(); a != nil {
					w.prune(a.GetJobIds(), sent)
				}
			}
		}
	}
}

// maxLog is how much of what an attempt's user code logs, in bytes, its
// report carries to the coordinator: the end of it, for mr logs.
const maxLog = 4 << 10

// attemptLogger returns the worker's logger tagged with attempt's job and
// task, for the attempt's user code and the worker's own messages about it.
func (w *Worker) attemptLogger(attempt *pb.TaskAttemptId) *slog.Logger {
	log := w.logger.With("job", attempt.GetTask().GetJobId())
	if id, err := wire.TaskID(attempt); err == nil { // else the attempt fails with err
		log = log.With("task", id)
	}
	return log
}

// runMap runs a map task and returns where its output partitions are. It
// calls progress, if not nil, with the fraction of the split read (see
// task.WithProgress).
func (w *Worker) runMap(ctx context.Context, m *pb.MapTask, log *slog.Logger, progress func(float64)) ([]*pb.PartitionLocation, map[string]int64, error) {
	spec, err := wire.JobSpec(m.GetJob(), w.PythonHost)
	if err != nil {
		return nil, nil, &fatalError{err}
	}
	id, err := wire.TaskID(m.GetAttempt())
	if err != nil {
		return nil, nil, err
	}
	split, err := wire.Split(m.GetSplit())
	if err != nil {
		return nil, nil, err
	}
	dir := filepath.Join(w.workDir, m.GetAttempt().GetTask().GetJobId())
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, err
	}
	ctx = task.WithProgress(task.WithJob(ctx, m.GetAttempt().GetTask().GetJobId()), progress)
	addr, name := w.info.GetShuffleAddress(), func(r int) string { return task.MapOutput(dir, int(id.Index), r) }
	run := func() ([]int64, map[string]int64, error) {
		return task.Map(ctx, spec, id, split, dir, m.GetSkipRecords(), log)
	}
	if m.GetJob().GetShuffle() == wire.ShuffleStorage {
		job := m.GetAttempt().GetTask().GetJobId()
		addr, name = "", func(r int) string { return task.StoredMapOutput(spec.Output, job, id, r) }
		run = func() ([]int64, map[string]int64, error) {
			return task.MapToStorage(ctx, spec, job, id, split, dir, m.GetSkipRecords(), log)
		}
	}
	locations := make([]*pb.PartitionLocation, spec.R)
	for r := range locations {
		loc := &pb.PartitionLocation{
			MapIndex: id.Index, Partition: uint32(r), SizeBytes: math.MaxUint64, // until it is known
			WorkerAddress: addr,
		}
		if addr == "" {
			if loc.Uri, err = wire.URI(name(r)); err != nil {
				return nil, nil, err
			}
		}
		locations[r] = loc
	}
	ctx = w.withReportCheck(ctx, m.GetAttempt(), locations)
	sizes, counts, err := run()
	if err != nil {
		return nil, nil, err
	}
	for r, size := range sizes {
		locations[r].SizeBytes = uint64(size)
		w.stats.mapOutputBytes.Add(uint64(size))
	}
	// Clamped: a user program may count on a framework name too.
	w.stats.mapInputBytes.Add(uint64(max(0, counts[task.MapInputBytes])))
	return locations, counts, nil
}

// runReduce runs a reduce task over the map outputs it lists. It calls
// progress, if not nil, with the fraction of their bytes read so far. The
// merge fetches and reduces in one pass, with no separate copy and sort
// phases, so the bytes read from all the sources measure the whole task.
func (w *Worker) runReduce(ctx context.Context, m *pb.ReduceTask, log *slog.Logger, progress func(float64)) (counts map[string]int64, err error) {
	spec, err := wire.JobSpec(m.GetJob(), w.PythonHost)
	if err != nil {
		return nil, &fatalError{err}
	}
	id, err := wire.TaskID(m.GetAttempt())
	if err != nil {
		return nil, err
	}
	sources := make([]extsort.Records, len(m.GetSources()))
	read := newMeter(m.GetSources(), progress)
	for i, src := range m.GetSources() {
		var r io.ReadCloser
		if r, err = w.open(ctx, m.GetAttempt().GetTask().GetJobId(), src); err != nil {
			return nil, err
		}
		defer func() { err = errors.Join(err, r.Close()) }()
		sources[i] = checked(kv.NewReader(read.wrap(r)), src)
	}
	ctx = task.WithJob(ctx, m.GetAttempt().GetTask().GetJobId())
	if counts, err = task.Reduce(w.withReportCheck(ctx, m.GetAttempt(), nil), spec, id, sources, m.GetSkipRecords(), log); err == nil {
		w.stats.outputBytes.Add(uint64(max(0, counts[task.ReduceOutputBytes])))
	}
	return counts, err
}

// meter reports the progress of a reduce task as its sources are read.
type meter struct {
	read, total atomic.Int64 // bytes read from all the sources; their sizes
	report      func(float64)
}

// newMeter returns a meter for srcs that calls report, or nil if there is
// nothing to report to or no bytes to read.
func newMeter(srcs []*pb.PartitionLocation, report func(float64)) *meter {
	m := &meter{report: report}
	for _, src := range srcs {
		m.total.Add(int64(src.GetSizeBytes()))
	}
	if report == nil || m.total.Load() <= 0 {
		return nil
	}
	return m
}

// wrap returns r with its reads counted. A nil meter returns r.
func (m *meter) wrap(r io.ReadCloser) io.ReadCloser {
	if m == nil {
		return r
	}
	return &metered{r, m}
}

type metered struct {
	io.ReadCloser
	m *meter
}

func (r *metered) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	r.m.report(float64(r.m.read.Add(int64(n))) / float64(r.m.total.Load()))
	return n, err
}

// open opens one map output: from the worker that holds it, or from shared
// storage when its location has no worker address. One that is gone from
// there is lost, as it is when a worker no longer has it.
func (w *Worker) open(ctx context.Context, job string, src *pb.PartitionLocation) (io.ReadCloser, error) {
	if addr := src.GetWorkerAddress(); addr != "" {
		client, err := w.shuffle.Get(addr)
		if err != nil {
			return nil, err
		}
		r := shuffle.NewReader(ctx, client, &pb.FetchPartitionRequest{
			JobId: job, MapIndex: src.GetMapIndex(), Partition: src.GetPartition(),
		})
		return fetch{r, src, &w.stats.fetchedBytes}, nil
	}
	path, err := wire.Path(src.GetUri())
	if err != nil {
		return nil, err
	}
	r, err := storage.Open(ctx, path, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, &lostOutput{src, err}
	}
	return r, err
}

// report builds the report of an attempt that returned outputs and counts,
// or failed with err, which it logs to log.
func (w *Worker) report(id *pb.TaskAttemptId, log *slog.Logger, outputs []*pb.PartitionLocation, counts map[string]int64, err error) *pb.ReportTaskRequest {
	req := &pb.ReportTaskRequest{WorkerId: w.id, Attempt: id}
	if err != nil {
		log.Warn("task failed", "err", err)
		failure := &pb.TaskFailure{Message: sendable(err.Error())}
		var lost *lostOutput
		if errors.As(err, &lost) {
			failure.LostOutput = lost.src
		}
		var fatal *fatalError
		var user *udfhost.Failure
		failure.Fatal = errors.As(err, &fatal) || errors.As(err, &user) && user.Fatal
		var crash *task.CrashError
		if errors.As(err, &crash) {
			failure.FailedRecord = &crash.Record
		}
		req.Outcome = &pb.ReportTaskRequest_Failure{Failure: failure}
	} else {
		req = w.success(id, outputs, counts)
		if err := checkReport(req); err != nil {
			return w.report(id, log, nil, nil, err)
		}
	}
	return req
}

// gRPC refuses a report over 4 MiB, and user code may put its data in one.
const (
	maxReport  = 4<<20 - maxLog - 8 // bytes of a report, before its log and that field's header
	maxMessage = 10_000             // bytes of a failure's message
)

// success builds the report of an attempt that returned outputs and counts.
func (w *Worker) success(id *pb.TaskAttemptId, outputs []*pb.PartitionLocation, counts map[string]int64) *pb.ReportTaskRequest {
	values := make(map[string]int64, len(counts))
	for name, n := range counts {
		values[strings.ToValidUTF8(name, "\uFFFD")] += n
	}
	return &pb.ReportTaskRequest{WorkerId: w.id, Attempt: id, Outcome: &pb.ReportTaskRequest_Success{
		Success: &pb.TaskSuccess{Outputs: outputs, Counters: &pb.Counters{Values: values}},
	}}
}

// checkReport returns an error if a report of success is too big to send.
func checkReport(req *pb.ReportTaskRequest) error {
	if n := proto.Size(req); n > maxReport {
		return fmt.Errorf("the task's report is %d bytes, over %d: it has %d counters", n, maxReport, len(req.GetSuccess().GetCounters().GetValues()))
	}
	return nil
}

// withReportCheck makes attempt id fail before it commits its output if its
// report would be too big: afterwards there is no taking the output back, and
// it would keep the job from running again. outputs are as they will be, but
// for their sizes, which must not be too small.
func (w *Worker) withReportCheck(ctx context.Context, id *pb.TaskAttemptId, outputs []*pb.PartitionLocation) context.Context {
	return task.WithCheck(ctx, func(counts map[string]int64) error {
		return checkReport(w.success(id, outputs, counts))
	})
}

// sendable returns s as gRPC takes it: at most maxMessage bytes, and UTF-8.
func sendable(s string) string {
	return strings.ToValidUTF8(s[:min(len(s), maxMessage)], "\uFFFD")
}

// fetch reads a map output from the worker that holds it, adding the bytes
// read to fetched. When that worker cannot serve it, the error says which
// output was lost.
type fetch struct {
	*shuffle.Reader
	src     *pb.PartitionLocation
	fetched *atomic.Uint64
}

func (f fetch) Read(p []byte) (int, error) {
	n, err := f.Reader.Read(p)
	f.fetched.Add(uint64(n))
	switch status.Code(err) {
	case codes.Unavailable, codes.NotFound, codes.DeadlineExceeded:
		err = &lostOutput{f.src, err}
	}
	return n, err
}

// checked returns the records of map output src, read by r. An error that
// shows the output is damaged, such as a checksum that does not match,
// says the output was lost, as when its file is gone: the map task must run
// again, since every attempt to reduce it would fail the same way.
func checked(r *kv.Reader, src *pb.PartitionLocation) extsort.Records { return damage{r, src} }

type damage struct {
	*kv.Reader
	src *pb.PartitionLocation
}

// damaged are the Reader's errors for a file that is not as written.
var damaged = []error{
	kv.ErrBadMagic, kv.ErrUnsupportedVersion, kv.ErrUnsupportedCodec, kv.ErrBadHeader,
	kv.ErrChecksumMismatch, kv.ErrBadBlock, kv.ErrTruncated, kv.ErrCountMismatch, kv.ErrTrailingData,
}

func (d damage) Err() error {
	err := d.Reader.Err()
	var lost *lostOutput
	if err == nil || errors.As(err, &lost) {
		return err
	}
	for _, e := range damaged {
		if errors.Is(err, e) {
			return &lostOutput{d.src, err}
		}
	}
	return err
}

// lostOutput is the error of reading a map output whose worker is gone, or
// that is missing or damaged where it was written (§3.3).
type lostOutput struct {
	src *pb.PartitionLocation
	err error
}

func (e *lostOutput) Error() string {
	return fmt.Sprintf("map %d output at %s: %v", e.src.GetMapIndex(), cmp.Or(e.src.GetWorkerAddress(), e.src.GetUri()), e.err)
}

func (e *lostOutput) Unwrap() error { return e.err }
