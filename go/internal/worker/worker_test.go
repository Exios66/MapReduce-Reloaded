package worker

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
	"github.com/exios66/mapreduce-reloaded/go/internal/formats/kv"
	"github.com/exios66/mapreduce-reloaded/go/internal/task"
	"github.com/exios66/mapreduce-reloaded/go/internal/udfhost"
)

// A failure report says which record crashed the user's code, which map
// output could not be fetched, or that no attempt of the job can run,
// however deeply the error is wrapped.
func TestReportFailure(t *testing.T) {
	w := New(nil, "", nil)
	src := &pb.PartitionLocation{MapIndex: 2, WorkerAddress: "w1:1"}
	for _, tc := range []struct {
		err  error
		want *pb.TaskFailure
	}{
		{errors.New("boom"), &pb.TaskFailure{}},
		{fmt.Errorf("map: %w", &udfhost.Failure{Fatal: true}), &pb.TaskFailure{Fatal: true}},
		{fmt.Errorf("map: %w", &udfhost.Failure{}), &pb.TaskFailure{}},
		{fmt.Errorf("map: %w", &task.CrashError{Record: 7}), &pb.TaskFailure{FailedRecord: proto.Uint64(7)}},
		{fmt.Errorf("reduce: %w", &lostOutput{src, errors.New("gone")}), &pb.TaskFailure{LostOutput: src}},
		{fmt.Errorf("map: %w", &fatalError{errors.New("bad job")}), &pb.TaskFailure{Fatal: true}},
	} {
		got := w.report(&pb.TaskAttemptId{}, slog.New(slog.DiscardHandler), nil, nil, tc.err).GetFailure()
		tc.want.Message = tc.err.Error()
		if !proto.Equal(got, tc.want) {
			t.Errorf("report(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

// A fetched map output that turns out to be damaged is lost, as one that is
// gone, so that its map task runs again; otherwise the reduce task fails on
// it every time. So is one in shared storage, since the map task's next
// attempt replaces it (ADR 0026). An error that is not damage is not.
// TestReportCanBeSent checks that a report can be sent whatever user code
// says: gRPC refuses a string that is not UTF-8, and a message over 4 MiB.
func TestReportCanBeSent(t *testing.T) {
	w, log := &Worker{}, slog.New(slog.DiscardHandler)
	for _, req := range []*pb.ReportTaskRequest{
		w.report(nil, log, nil, nil, errors.New("bad caf\xe9")),
		w.report(nil, log, nil, map[string]int64{"caf\xe9": 1, "ok": 2}, nil),
		w.report(nil, log, nil, nil, errors.New(strings.Repeat("é", 5<<20))),
		w.report(nil, log, nil, map[string]int64{strings.Repeat("é", 5<<20): 1}, nil),
	} {
		if b, err := proto.Marshal(req); err != nil || len(b) > 1<<20 {
			t.Errorf("%d bytes, %v", len(b), err)
		}
	}
	counts := map[string]int64{}
	for i := range 400_000 { // as user code that counts each word it sees
		counts[fmt.Sprint("word-", i)] = 1
	}
	if got := w.report(nil, log, nil, counts, nil); !strings.Contains(got.GetFailure().GetMessage(), "counters") {
		t.Errorf("a report of %d bytes is not a failure that names the counters", proto.Size(got))
	}
}

func TestAReportHasRoomForTheLog(t *testing.T) {
	w := New(nil, "", nil)
	id := &pb.TaskAttemptId{Task: &pb.TaskId{JobId: "job-1"}}
	name := strings.Repeat("x", maxReport)
	over := proto.Size(w.success(id, nil, map[string]int64{name: 1})) - maxReport
	report := w.success(id, nil, map[string]int64{name[over:]: 1}) // the longest that passes
	if err := checkReport(report); err != nil {
		t.Fatal(err)
	}
	report.Log = strings.Repeat("y", maxLog)
	if n := proto.Size(report); n > 4<<20 {
		t.Errorf("a report of %d bytes, which gRPC refuses", n)
	}
}

// An attempt with too many counters to report fails before it commits its
// output, which would keep the job from running again.
func TestTooManyCountersCommitNothing(t *testing.T) {
	// Far too many; and so few too many that only the whole report is too big.
	for name, count := range map[string]string{
		"many": `
	for i := 0; i < 400000; i++ {
		ctx.Count(strconv.Itoa(i)+"-word", 1)
	}`,
		"just too many": `
	ctx.Count(strings.Repeat("x", ` + strconv.Itoa(maxReport-40) + `)+strconv.Itoa(1), 1)`,
	} {
		t.Run(name, func(t *testing.T) { tooManyCounters(t, count) })
	}
}

func tooManyCounters(t *testing.T, count string) {
	dir := t.TempDir()
	in, out := filepath.Join(dir, "in"), filepath.Join(dir, "out")
	if err := errors.Join(os.WriteFile(in, []byte("a\n"), 0o644), task.Setup(t.Context(), out, "job-1")); err != nil {
		t.Fatal(err)
	}
	count = `
	f, err := ctx.SideOutput("side")
	if err != nil {
		return err
	}
` + count + `
	_, err = f.Write(key)
	return err
}
`
	const partitions = 500 // whose places are part of a map task's report
	job := &pb.JobSpec{
		Program: "x.go", Inputs: []string{in}, Output: out, NumReduceTasks: partitions,
		ProgramSource: `package job

import (
	"strconv"
	"strings"

	"mapreduce/api"
)

func Map(ctx api.Context, key, value []byte, emit api.Emitter) error {` + count + `
func Reduce(ctx api.Context, key []byte, values func(yield func([]byte) bool), emit api.Emitter) error {` + count + `
var _ = strings.Repeat
`,
	}
	attempt := func(kind pb.TaskKind) *pb.TaskAttemptId {
		return &pb.TaskAttemptId{Task: &pb.TaskId{JobId: "job-1", Kind: kind}}
	}
	mapOutput := filepath.Join(dir, "m")
	f, err := os.Create(mapOutput)
	if err != nil {
		t.Fatal(err)
	}
	kvs := kv.NewWriter(f)
	if err := errors.Join(kvs.Write([]byte("a"), nil), kvs.Close(), f.Close()); err != nil {
		t.Fatal(err)
	}
	w, log := New(nil, filepath.Join(dir, "work"), &pb.WorkerInfo{ShuffleAddress: "w1:1"}), slog.New(slog.DiscardHandler)
	w.id = "r1-w1"
	_, _, mapErr := w.runMap(t.Context(), &pb.MapTask{Attempt: attempt(pb.TaskKind_TASK_KIND_MAP), Job: job, Split: &pb.InputSplit{Uri: in, Length: 2}}, log, nil)
	_, reduceErr := w.runReduce(t.Context(), &pb.ReduceTask{Attempt: attempt(pb.TaskKind_TASK_KIND_REDUCE), Job: job, Sources: []*pb.PartitionLocation{{Uri: mapOutput}}}, log, nil)
	for _, err := range []error{mapErr, reduceErr} {
		if err == nil || !strings.Contains(err.Error(), "counters") {
			t.Errorf("got %v; want an error that names the counters", err)
		}
	}
	left, err := filepath.Glob(filepath.Join(out, "*"))
	if err != nil || len(left) != 1 || filepath.Base(left[0]) != task.TempDir {
		t.Errorf("left %v, %v; want only %s", left, err, task.TempDir)
	}
	for _, root := range []string{w.workDir, out} { // where a map task may have put its output
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				t.Errorf("left %s", path)
			}
			return err
		})
		if err != nil {
			t.Error(err)
		}
	}
}

func TestDamagedOutputIsLost(t *testing.T) {
	fetched := &pb.PartitionLocation{MapIndex: 2, WorkerAddress: "w1:1"}
	stored := &pb.PartitionLocation{MapIndex: 2, Uri: "file:///out/m2"}
	for _, tc := range []struct {
		src  *pb.PartitionLocation
		in   io.Reader
		lost bool
	}{
		{fetched, strings.NewReader("not an mrkv file at all"), true},
		{stored, strings.NewReader("not an mrkv file at all"), true},
		{stored, iotest.ErrReader(errors.New("boom")), false},
		{fetched, iotest.ErrReader(errors.New("boom")), false},
	} {
		r := checked(kv.NewReader(tc.in), tc.src)
		for r.Next() {
		}
		var lost *lostOutput
		if got := errors.As(r.Err(), &lost) && proto.Equal(lost.src, tc.src); got != tc.lost {
			t.Errorf("%v from %v: lost %v, want %v", r.Err(), tc.src, got, tc.lost)
		}
	}
}

// A job that cannot be loaded, such as a job file that does not compile,
// fails its map and reduce attempts as fatal (#176).
func TestBadJobIsFatal(t *testing.T) {
	w := New(nil, "", nil)
	job := &pb.JobSpec{Program: "wc.go", ProgramSource: "package main\n\nfunc Map("}
	log := slog.New(slog.DiscardHandler)
	var fatal *fatalError
	if _, _, err := w.runMap(t.Context(), &pb.MapTask{Job: job}, log, nil); !errors.As(err, &fatal) {
		t.Errorf("map: %v; want a fatal error", err)
	}
	if _, err := w.runReduce(t.Context(), &pb.ReduceTask{Job: job}, log, nil); !errors.As(err, &fatal) {
		t.Errorf("reduce: %v; want a fatal error", err)
	}
}

// Messages about an attempt, the worker's and its user code's, carry the
// attempt's job and task.
func TestAttemptLogger(t *testing.T) {
	var b bytes.Buffer
	w := New(nil, "", nil)
	w.logger = slog.New(slog.NewJSONHandler(&b, nil))
	w.attemptLogger(&pb.TaskAttemptId{
		Task:    &pb.TaskId{JobId: "job-1", Kind: pb.TaskKind_TASK_KIND_REDUCE, Index: 3},
		Attempt: 1,
	}).Info("x")
	want := `"job":"job-1","task":{"kind":"reduce","index":3,"attempt":1}}`
	if !strings.HasSuffix(strings.TrimSpace(b.String()), want) {
		t.Fatalf("got %s, want suffix %s", b.String(), want)
	}
}

// A heartbeat reports the current attempt's progress: never above 1, never
// less than before, starting at 0 for each attempt.
func TestCurrentProgress(t *testing.T) {
	cur := new(current)
	if got := cur.running(); got != nil {
		t.Fatalf("running between attempts: %v", got)
	}
	reported := func() float32 { return cur.running()[0].GetFractionDone() }
	first, second := &pb.TaskAttemptId{Attempt: 1}, &pb.TaskAttemptId{Attempt: 2}

	_, stop := cur.start(t.Context(), first)
	if got := reported(); got != 0 {
		t.Fatalf("new attempt reports %v, want 0", got)
	}
	for _, tc := range []struct {
		fraction float64
		want     float32
	}{
		{0.25, 0.25},
		{0.1, 0.25}, // never less than before
		{math.NaN(), 0.25},
		{-1, 0.25},
		{0.5, 0.5},
		{2, 1}, // clamped
		{math.Inf(1), 1},
		{0.75, 1},
	} {
		cur.advance(tc.fraction)
		if got := reported(); got != tc.want {
			t.Errorf("after advance(%v): reported %v, want %v", tc.fraction, got, tc.want)
		}
	}
	stop()
	if got := cur.running(); got != nil {
		t.Fatalf("running after the attempt: %v", got)
	}

	_, stop = cur.start(t.Context(), second)
	defer stop()
	if got := reported(); got != 0 {
		t.Errorf("next attempt starts at %v, want 0", got)
	}
}

// A reduce task's progress is the share of its sources' bytes read, and
// stays within 1 however much is read.
func TestReduceMeter(t *testing.T) {
	srcs := []*pb.PartitionLocation{{SizeBytes: 6}, {SizeBytes: 4}}
	var got []float64
	m := newMeter(srcs, func(f float64) { got = append(got, f) })
	a := m.wrap(io.NopCloser(strings.NewReader("123456")))
	b := m.wrap(io.NopCloser(strings.NewReader("abcd")))
	buf := make([]byte, 3)
	for _, r := range []io.Reader{a, b, a, b, b} {
		_, _ = r.Read(buf)
	}
	if want := []float64{0.3, 0.6, 0.9, 1, 1}; len(got) != len(want) {
		t.Fatalf("reported %v, want %v", got, want)
	} else {
		for i := range want {
			if math.Abs(got[i]-want[i]) > 1e-9 {
				t.Fatalf("reported %v, want %v", got, want)
			}
		}
	}

	r := io.NopCloser(strings.NewReader("x"))
	for _, m := range []*meter{newMeter(srcs, nil), newMeter([]*pb.PartitionLocation{{}}, func(float64) {})} {
		if m != nil || m.wrap(r) != r {
			t.Errorf("a meter with nothing to report: %v, want a nil one that passes reads through", m)
		}
	}
}

// An attempt's end is logged with how long it ran and whether it worked.
func TestLogEnd(t *testing.T) {
	var b bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&b, nil))
	logEnd(log, time.Now().Add(-2*time.Second), nil)
	logEnd(log, time.Now(), errors.New("boom"))
	lines := strings.Split(strings.TrimSpace(b.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d records, want 2: %s", len(lines), b.String())
	}
	var ok, failed struct {
		Msg     string  `json:"msg"`
		Seconds float64 `json:"seconds"`
		OK      bool    `json:"ok"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &ok); err != nil || ok.Msg != "task ended" || ok.Seconds < 2 || !ok.OK {
		t.Fatalf("got %s (%v)", lines[0], err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &failed); err != nil || failed.OK {
		t.Fatalf("got %s (%v)", lines[1], err)
	}
}
