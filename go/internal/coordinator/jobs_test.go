package coordinator

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"unsafe"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
	"github.com/exios66/mapreduce-reloaded/go/internal/storage"
	"github.com/exios66/mapreduce-reloaded/go/internal/storage/s3test"
	mrtask "github.com/exios66/mapreduce-reloaded/go/internal/task"
)

// The tests of jobs that run at the same time (#52, ADR 0030).

// active returns the first of the server's running jobs, or nil.
func active(s *Server) *job {
	if len(s.running) == 0 {
		return nil
	}
	return s.running[0]
}

// submitMaps submits word count with m map tasks and one reduce task.
func submitMaps(t *testing.T, s *Server, m int, change func(*pb.JobSpec)) string {
	t.Helper()
	in := filepath.Join(t.TempDir(), "in.txt")
	if err := os.WriteFile(in, []byte(strings.Repeat("a b\n", m)), 0o644); err != nil {
		t.Fatal(err)
	}
	return submitJob(t, s, t.TempDir(), 1, func(spec *pb.JobSpec) {
		spec.Inputs, spec.SplitSizeBytes = []string{in}, 4
		if change != nil {
			change(spec)
		}
	})
}

func priority(p int32) func(*pb.JobSpec) { return func(spec *pb.JobSpec) { spec.Priority = p } }

// ask has each worker request a task, and returns the job each got one of.
func ask(t *testing.T, s *Server, workers ...string) []string {
	t.Helper()
	var jobs []string
	for _, w := range workers {
		jobs = append(jobs, next(t, s, w).GetTask().GetJobId())
	}
	return jobs
}

func registerN(t *testing.T, s *Server, n int) []string {
	t.Helper()
	var ws []string
	for range n {
		ws = append(ws, register(t, s))
	}
	return ws
}

func TestJobsShareTheWorkers(t *testing.T) {
	s := NewServer(Config{})
	w := registerN(t, s, 6)
	a, b := submitMaps(t, s, 4, nil), submitMaps(t, s, 4, nil)
	// The one with the fewest running attempts goes first, then the older.
	if got, want := ask(t, s, w[:4]...), []string{a, b, a, b}; !slices.Equal(got, want) {
		t.Fatalf("tasks of %v, want %v", got, want)
	}
	// A job that comes late catches up.
	c := submitMaps(t, s, 1, nil)
	if got, want := ask(t, s, w[4:]...), []string{c, a}; !slices.Equal(got, want) {
		t.Fatalf("tasks of %v, want %v", got, want)
	}
	hb, err := s.Heartbeat(ctx, &pb.HeartbeatRequest{WorkerId: w[0]})
	if err != nil || !slices.Equal(hb.GetActiveJobs().GetJobIds(), []string{a, b, c}) {
		t.Errorf("active jobs %v, %v", hb, err)
	}
	// Cancelling one frees its share, and leaves the others running.
	if _, err := s.CancelJob(ctx, &pb.CancelJobRequest{JobId: a}); err != nil {
		t.Fatal(err)
	}
	if got, want := ask(t, s, register(t, s), register(t, s), register(t, s)), []string{b, b, ""}; !slices.Equal(got, want) {
		t.Errorf("tasks of %v, want %v", got, want)
	}
	if got := jobStatus(t, s, b).GetState(); got != pb.JobState_JOB_STATE_MAPPING {
		t.Errorf("%s is %v", b, got)
	}
}

// A job of higher priority gets every worker it has tasks for; the others
// get the rest.
func TestPriority(t *testing.T) {
	s := NewServer(Config{})
	w := registerN(t, s, 5)
	low, normal, high := submitMaps(t, s, 2, priority(-1)), submitMaps(t, s, 1, nil), submitMaps(t, s, 2, priority(7))
	if got, want := ask(t, s, w...), []string{high, high, normal, low, low}; !slices.Equal(got, want) {
		t.Fatalf("tasks of %v, want %v", got, want)
	}
	l, err := s.ListJobs(ctx, &pb.ListJobsRequest{})
	if err != nil || l.GetJobs()[0].GetPriority() != -1 || l.GetJobs()[2].GetPriority() != 7 {
		t.Errorf("listed %v, %v", l, err)
	}
}

func TestPendingUntilATaskIsAssigned(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coordinator.log")
	s := recoverServer(t, Config{}, path)
	first, second := submitMaps(t, s, 1, nil), submitMaps(t, s, 1, nil)
	next(t, s, register(t, s))
	s = recoverServer(t, Config{}, path)
	for job, want := range map[string]pb.JobState{first: pb.JobState_JOB_STATE_MAPPING, second: pb.JobState_JOB_STATE_PENDING} {
		if got := jobStatus(t, s, job).GetState(); got != want {
			t.Errorf("%s is %v, want %v", job, got, want)
		}
	}
}

// No job gets a backup attempt while another has a task nobody runs.
func TestBackupsWaitForEveryJobsTasks(t *testing.T) {
	for _, mode := range []string{SpeculationPaper, SpeculationLate} {
		now := time.Unix(1000, 0)
		s := NewServer(Config{Speculation: mode, SlowTaskPercentile: 100, Now: func() time.Time { return now }})
		w := registerN(t, s, 4)
		a := submitMaps(t, s, 1, nil)
		run := next(t, s, w[0])
		now = now.Add(time.Minute)
		if _, err := s.Heartbeat(ctx, &pb.HeartbeatRequest{WorkerId: w[0], Running: []*pb.TaskProgress{{Attempt: run, FractionDone: 0.1}}}); err != nil {
			t.Fatal(err)
		}
		b := submitMaps(t, s, 1, priority(-1))
		if got, want := ask(t, s, w[1:3]...), []string{b, a}; !slices.Equal(got, want) {
			t.Errorf("%s: tasks of %v, want %v", mode, got, want)
		}
		if got := jobStatus(t, s, a).GetBackupAttempts(); got != 1 {
			t.Errorf("%s: %d backups of %s", mode, got, a)
		}
	}
}

// Jobs of the same priority take turns, however few workers there are, and a
// new one is next.
func TestJobsTakeTurns(t *testing.T) {
	s := NewServer(Config{})
	w := register(t, s)
	jobs := []string{submitMaps(t, s, 3, nil), submitMaps(t, s, 3, nil)}
	var got []string
	run := func() {
		id := next(t, s, w)
		got = append(got, id.GetTask().GetJobId())
		succeed(t, s, w, id, outputs(id.GetTask().GetIndex(), 1))
	}
	run()
	run()
	run()
	jobs = append(jobs, submitMaps(t, s, 1, nil))
	run()
	run()
	if want := []string{jobs[0], jobs[1], jobs[0], jobs[2], jobs[1]}; !slices.Equal(got, want) {
		t.Errorf("tasks of %v, want %v", got, want)
	}
}

// A job that holds a map task back for a worker nearer to its input starts
// no backup attempt either: it still has a task that nobody runs.
func TestNoBackupWhileATaskIsHeldBack(t *testing.T) {
	s := NewServer(Config{Backups: true, LocalityWait: time.Hour, Locate: func(sp *pb.InputSplit) []string {
		return []string{fmt.Sprint("host-", sp.GetOffset()/4)}
	}})
	w := registerN(t, s, 2)
	near, err := s.RegisterWorker(ctx, &pb.RegisterWorkerRequest{Worker: &pb.WorkerInfo{Host: "host-0"}})
	if err != nil {
		t.Fatal(err)
	}
	job := submitMaps(t, s, 2, nil)
	if got := ask(t, s, near.GetWorkerId(), w[0], w[1]); !slices.Equal(got, []string{job, "", ""}) {
		t.Errorf("tasks of %q, want one of %s and no backup", got, job)
	}
}

// A job no worker can run holds up no other (ADR 0027).
func TestUnrunnableJobHoldsUpNoOther(t *testing.T) {
	s := NewServer(Config{})
	reg, err := s.RegisterWorker(ctx, &pb.RegisterWorkerRequest{Worker: &pb.WorkerInfo{Capabilities: &pb.WorkerCapabilities{Programs: []string{"wordcount"}}}})
	if err != nil {
		t.Fatal(err)
	}
	submitMaps(t, s, 1, func(spec *pb.JobSpec) { spec.IntermediateCodec, spec.Priority = "zstd", 5 })
	job := submitMaps(t, s, 1, nil)
	if got := ask(t, s, reg.GetWorkerId()); got[0] != job {
		t.Errorf("task of %q, want %s", got, job)
	}
}

// Two running jobs may not write to the same output, however it is spelled.
func TestRunningJobsNeedOutputsOfTheirOwn(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coordinator.log")
	s := recoverServer(t, Config{}, path)
	dir := t.TempDir()
	out := filepath.Join(dir, "out")
	job := submitJob(t, s, out, 1, nil)
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	s = recoverServer(t, Config{}, path)
	for _, same := range []string{out, out + "/", "file://" + out, filepath.Join(dir, "x") + "/../out", dir + "//out", filepath.Join(link, "out")} {
		_, err := s.SubmitJob(ctx, &pb.SubmitJobRequest{Job: &pb.JobSpec{
			Program: "wordcount", Inputs: []string{oneLine(t)}, Output: same, NumReduceTasks: 1,
		}})
		assertCode(t, err, codes.AlreadyExists)
		if !strings.Contains(err.Error(), job) {
			t.Errorf("%s: %v; want %s named", same, err, job)
		}
	}
	if _, err := s.CancelJob(ctx, &pb.CancelJobRequest{JobId: job}); err != nil {
		t.Fatal(err)
	}
	submitJob(t, s, out, 1, nil)
}

// The temporary files of an output go when its job ends, so no other output
// may be among them.
func TestNoOutputAmongTemporaryFiles(t *testing.T) {
	s := NewServer(Config{})
	for _, out := range []string{filepath.Join(t.TempDir(), "_temporary"), filepath.Join(t.TempDir(), "_temporary/x"), "s3://b/out/_temporary/x/"} {
		_, err := s.SubmitJob(ctx, &pb.SubmitJobRequest{Job: &pb.JobSpec{
			Program: "wordcount", Inputs: []string{oneLine(t)}, Output: out, NumReduceTasks: 1,
		}})
		assertCode(t, err, codes.InvalidArgument)
		if !strings.Contains(err.Error(), "_temporary") {
			t.Errorf("%s: %v", out, err)
		}
	}
	submitJob(t, s, filepath.Join(t.TempDir(), "my_temporary"), 1, nil)
}

// slowList is a storage whose List waits until it may go on.
type slowList struct {
	storage.Backend
	listing, goOn chan struct{}
}

func (s slowList) List(ctx context.Context, pattern string) ([]string, error) {
	s.listing <- struct{}{}
	<-s.goOn
	return s.Backend.List(ctx, pattern)
}

// Recovering from a log failure may bring back a job that writes to an output,
// or remove what a submission put there. A submission that was checking its
// output meanwhile must start over.
func TestRecoveryStopsASubmission(t *testing.T) {
	out := storage.Join(s3test.Start(t), "out")
	st, err := storage.For(out)
	if err != nil {
		t.Fatal(err)
	}
	slow := slowList{st, make(chan struct{}), make(chan struct{})}
	storage.Register("s3", slow)
	s := recoverServer(t, Config{}, filepath.Join(t.TempDir(), "coordinator.log"))
	in, submitted := oneLine(t), make(chan error)
	submit := func() {
		_, err := s.SubmitJob(ctx, &pb.SubmitJobRequest{Job: &pb.JobSpec{Program: "wordcount", Inputs: []string{in}, Output: out, NumReduceTasks: 1}})
		submitted <- err
	}
	go submit()
	<-slow.listing
	s.mu.Lock()
	err = s.heal()
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	slow.goOn <- struct{}{}
	assertCode(t, <-submitted, codes.Unavailable)
	go submit()
	<-slow.listing
	slow.goOn <- struct{}{}
	if err := <-submitted; err != nil {
		t.Error(err)
	}
}

// A store that is slow to say whether a new job's output is free holds up
// no other job, and the output is taken meanwhile.
func TestSlowOutputHoldsUpNoOtherJob(t *testing.T) {
	out := storage.Join(s3test.Start(t), "out")
	st, err := storage.For(out)
	if err != nil {
		t.Fatal(err)
	}
	slow := slowList{st, make(chan struct{}), make(chan struct{})}
	storage.Register("s3", slow)
	s := NewServer(Config{})
	job := submitMaps(t, s, 1, nil)
	in := oneLine(t)
	submit := func() error {
		_, err := s.SubmitJob(ctx, &pb.SubmitJobRequest{Job: &pb.JobSpec{Program: "wordcount", Inputs: []string{in}, Output: out, NumReduceTasks: 1}})
		return err
	}
	submitted := make(chan error)
	go func() { submitted <- submit() }()
	<-slow.listing
	if !s.mu.TryLock() {
		t.Error("the coordinator is locked while it waits for the store")
	} else {
		s.mu.Unlock()
		if got := jobStatus(t, s, job).GetState(); got != pb.JobState_JOB_STATE_PENDING {
			t.Errorf("%s is %v", job, got)
		}
		assertCode(t, submit(), codes.AlreadyExists)
	}
	slow.goOn <- struct{}{}
	if err := <-submitted; err != nil {
		t.Fatal(err)
	}
	if _, err := s.CancelJob(ctx, &pb.CancelJobRequest{JobId: "job-2"}); err != nil {
		t.Fatal(err)
	}
	go func() { submitted <- submit() }() // the output is free again
	<-slow.listing
	slow.goOn <- struct{}{}
	if err := <-submitted; err != nil {
		t.Error(err)
	}
}

// Each job has a directory for its temporary files, also if another took the
// ID it was to have while its output was being checked.
func TestEachJobHasATemporaryDirectory(t *testing.T) {
	out := storage.Join(s3test.Start(t), "out")
	st, err := storage.For(out)
	if err != nil {
		t.Fatal(err)
	}
	slow := slowList{st, make(chan struct{}), make(chan struct{})}
	storage.Register("s3", slow)
	making := slowMkdir{slow, make(chan struct{}), make(chan struct{})}
	storage.Register("s3", making)
	s := NewServer(Config{})
	in, submitted := oneLine(t), make(chan string)
	go func() {
		sub, err := s.SubmitJob(ctx, &pb.SubmitJobRequest{Job: &pb.JobSpec{Program: "wordcount", Inputs: []string{in}, Output: out, NumReduceTasks: 1}})
		if err != nil {
			t.Error(err)
		}
		submitted <- sub.GetJobId()
	}()
	<-slow.listing
	slow.goOn <- struct{}{}
	<-making.making // of job-1
	local := t.TempDir()
	if id := submitJob(t, s, local, 1, nil); id != "job-1" || !exists(filepath.Join(local, mrtask.TempDir, id)) {
		t.Errorf("%s has no temporary directory", id)
	}
	making.goOn <- struct{}{}
	<-making.making
	making.goOn <- struct{}{}
	id := <-submitted
	f, err := storage.Create(ctx, storage.Join(out, mrtask.TempDir, id, "f")) // which needs the directory
	if err != nil || id != "job-2" {
		t.Fatalf("%s: %v", id, err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// slowMkdir is a storage whose MkdirAll waits until it may go on.
type slowMkdir struct {
	storage.Backend
	making, goOn chan struct{}
}

func (s slowMkdir) MkdirAll(ctx context.Context, dir string) error {
	s.making <- struct{}{}
	<-s.goOn
	return s.Backend.MkdirAll(ctx, dir)
}

// A job that an older coordinator accepted has no directory of its own for
// its temporary files, and gets one when this coordinator takes over.
func TestRecoveryMakesTemporaryDirectories(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coordinator.log")
	s := recoverServer(t, Config{}, path)
	running, cancelled := t.TempDir(), t.TempDir()
	job := submitJob(t, s, running, 1, nil)
	if _, err := s.CancelJob(ctx, &pb.CancelJobRequest{JobId: submitJob(t, s, cancelled, 1, nil)}); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(running, mrtask.TempDir, job)); err != nil {
		t.Fatal(err)
	}
	recoverServer(t, Config{}, path)
	if !exists(filepath.Join(running, mrtask.TempDir, job)) {
		t.Error("the running job has no temporary directory")
	}
	if exists(filepath.Join(cancelled, mrtask.TempDir)) {
		t.Error("the cancelled job has one")
	}
}

// A lost worker and a restart stop the attempts of every running job, and
// the log recovers them all.
func TestRecoverSeveralJobs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coordinator.log")
	cfg := Config{WorkerTimeout: time.Minute}
	s := recoverServer(t, cfg, path)
	w := registerN(t, s, 2)
	a, b := submitMaps(t, s, 2, nil), submitMaps(t, s, 2, nil)
	for i, job := range []string{a, b} { // each has a map done and a map running on w[0]
		for range 2 {
			run := next(t, s, w[0])
			if run.GetTask().GetIndex() == 0 && !succeed(t, s, w[0], run, []*pb.PartitionLocation{{WorkerAddress: "w:1"}}) {
				t.Fatalf("job %d: %s not accepted", i, job)
			}
		}
	}
	now := time.Now()
	s.workers.Heartbeat(w[1], now.Add(2*time.Minute))
	if lost := s.Expire(now.Add(2 * time.Minute)); !slices.Equal(lost, w[:1]) {
		t.Fatalf("lost %v", lost)
	}
	if got := s.Status().Lost[0].Tasks; len(got) != 4 || got[0].Job != a || got[3].Job != b {
		t.Errorf("reset %v; want two tasks of each job", got)
	}
	run := next(t, s, w[1])
	before := []*pb.GetJobStatusResponse{jobStatus(t, s, a), jobStatus(t, s, b)}
	s = recoverServer(t, cfg, path)
	for i, job := range []string{a, b} {
		if got := jobStatus(t, s, job); !proto.Equal(got, before[i]) || got.GetMapTasksCompleted() != 0 {
			t.Errorf("recovered %v, want %v", got, before[i])
		}
	}
	w = registerN(t, s, 4)
	if got, want := ask(t, s, w...), []string{a, b, a, b}; !slices.Equal(got, want) {
		t.Errorf("after the restart: tasks of %v, want %v", got, want)
	}
	if hb, _ := s.Heartbeat(ctx, &pb.HeartbeatRequest{WorkerId: w[0], Running: []*pb.TaskProgress{{Attempt: run}}}); len(hb.GetCancel()) != 1 {
		t.Errorf("an attempt of before the restart still counts")
	}
}

// finishJob runs a job's one map and one reduce task on worker, which must
// be given no task of another job.
func finishJob(t *testing.T, s *Server, worker, job string) {
	t.Helper()
	for _, out := range [][]*pb.PartitionLocation{outputs(0, 1), nil} {
		id := next(t, s, worker)
		if id.GetTask().GetJobId() != job || !succeed(t, s, worker, id, out) {
			t.Fatalf("%v is not an accepted task of %s", id, job)
		}
	}
}

// KeepJobs counts ended jobs, from the last to end. A job that outlasts
// younger ones is kept with its records, whatever the log drops around it,
// also if the coordinator restarts with a lower limit.
func TestKeepJobsOfALongJob(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coordinator.log")
	s := recoverServer(t, Config{KeepJobs: 3}, path)
	w := register(t, s)
	long := submitMaps(t, s, 2, priority(-1))
	run := next(t, s, w)
	succeed(t, s, w, run, outputs(0, 1))
	kept := func(want ...string) {
		t.Helper()
		l, err := s.ListJobs(ctx, &pb.ListJobsRequest{})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, j := range l.GetJobs() {
			got = append(got, j.GetStatus().GetJobId())
		}
		if !slices.Equal(got, want) {
			t.Fatalf("keeps %v, want %v", got, want)
		}
	}
	for i := range 5 {
		finishJob(t, s, w, submitMaps(t, s, 1, nil))
		if i == 2 {
			s.Expire(time.Now()) // no timeout: nothing expires
		}
	}
	kept(long, "job-4", "job-5", "job-6")
	s = recoverServer(t, Config{KeepJobs: 1}, path)
	kept(long, "job-6")
	if st := jobStatus(t, s, long); st.GetMapTasksCompleted() != 1 || st.GetState() != pb.JobState_JOB_STATE_MAPPING {
		t.Fatalf("%s recovered as %v", long, st)
	}
	s = recoverServer(t, Config{KeepJobs: 1}, path) // from the log that dropped the others
	w = register(t, s)
	if m := next(t, s, w); m.GetTask().GetJobId() != long || !succeed(t, s, w, m, outputs(1, 1)) || !succeed(t, s, w, next(t, s, w), nil) {
		t.Fatal("the long job does not finish")
	}
	kept(long, "job-6") // the last to end, and the newest, whose number the next one follows
	if id := submitMaps(t, s, 1, nil); id != "job-7" {
		t.Errorf("the next job is %s", id)
	}
}

// No ID is given out twice, even if the newest job is the first to be
// forgotten: a client may still ask for it.
func TestIDsAreNotReusedAfterForgetting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coordinator.log")
	s := recoverServer(t, Config{KeepJobs: 1}, path)
	var jobs []string
	for range 3 {
		jobs = append(jobs, submitMaps(t, s, 1, nil))
	}
	for _, id := range []string{jobs[2], jobs[1], jobs[0]} {
		if _, err := s.CancelJob(ctx, &pb.CancelJobRequest{JobId: id}); err != nil {
			t.Fatal(err)
		}
	}
	s = recoverServer(t, Config{KeepJobs: 1}, path)
	if id := submitMaps(t, s, 1, nil); id != "job-4" {
		t.Errorf("the next job is %s, want job-4", id)
	}
}

// A job keeps the limit on failures it was submitted under: a restart with
// another neither revives a failed job, beside one that now writes to its
// output, nor ends one that ran on.
func TestAJobKeepsItsFailureLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coordinator.log")
	s := recoverServer(t, Config{MaxTaskFailures: 2}, path)
	fail := func(times int) {
		w := register(t, s)
		for range times {
			req := &pb.ReportTaskRequest{WorkerId: w, Attempt: next(t, s, w), Outcome: &pb.ReportTaskRequest_Failure{Failure: &pb.TaskFailure{Message: "boom"}}}
			if _, err := s.ReportTask(ctx, req); err != nil {
				t.Fatal(err)
			}
		}
	}
	out := t.TempDir()
	failed := submitJob(t, s, out, 1, nil)
	fail(2)
	submitJob(t, s, out, 1, nil)
	s = recoverServer(t, Config{MaxTaskFailures: 5}, path)
	if got := jobStatus(t, s, failed).GetState(); got != pb.JobState_JOB_STATE_FAILED {
		t.Errorf("a failed job is %v after a restart with a higher limit", got)
	}
	long := submitMaps(t, s, 1, priority(1))
	fail(4)
	s = recoverServer(t, Config{MaxTaskFailures: 2}, path)
	if got := jobStatus(t, s, long).GetState(); got != pb.JobState_JOB_STATE_MAPPING {
		t.Errorf("a running job is %v after a restart with a lower limit", got)
	}
}

// A compacted log keeps the loss of a worker for each job it applied to.
func TestCompactKeepsLossesOfKeptJobs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coordinator.log")
	cfg := Config{KeepJobs: 1, WorkerTimeout: time.Minute}
	s := recoverServer(t, cfg, path)
	w := register(t, s)
	long := submitMaps(t, s, 1, nil)
	succeed(t, s, w, next(t, s, w), []*pb.PartitionLocation{{WorkerAddress: "w:1"}})
	between := submitMaps(t, s, 1, priority(1))
	s.Expire(time.Now().Add(2 * time.Minute)) // both jobs run; the long one loses its map output
	w = register(t, s)
	finishJob(t, s, w, between)
	finishJob(t, s, w, submitMaps(t, s, 1, priority(1))) // forgets the one between
	want := jobStatus(t, s, long)
	if want.GetMapTasksCompleted() != 0 {
		t.Fatalf("%s kept its lost map output: %v", long, want)
	}
	s = recoverServer(t, cfg, path)
	if got := jobStatus(t, s, long); !proto.Equal(got, want) {
		t.Errorf("recovered %v, want %v", got, want)
	}
}

// A job cancelled before the coordinator died is cleaned up when it comes
// back, unless a running job writes to the same output by another name.
func TestRecoverSparesARunningJobsFiles(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coordinator.log")
	s := recoverServer(t, Config{}, path)
	out := t.TempDir()
	if _, err := s.CancelJob(ctx, &pb.CancelJobRequest{JobId: submitJob(t, s, out, 1, nil)}); err != nil {
		t.Fatal(err)
	}
	submitJob(t, s, out+"/", 1, nil)
	submitMaps(t, s, 1, nil)
	recoverServer(t, Config{}, path)
	if !exists(filepath.Join(out, "_temporary")) {
		t.Error("recovery removed the running job's temporary directory")
	}
}

// A job's attempts can be read with their errors and the end of their logs,
// which stay out of the coordinator's own log.
func TestGetJobAttempts(t *testing.T) {
	log := &memLog{}
	s := NewServer(Config{Log: log})
	w := register(t, s)
	job := submitMaps(t, s, 1, nil)
	report := func(id *pb.TaskAttemptId, text string, f *pb.TaskFailure) {
		t.Helper()
		req := &pb.ReportTaskRequest{WorkerId: w, Attempt: id, Log: text, Outcome: &pb.ReportTaskRequest_Failure{Failure: f}}
		if f == nil {
			req.Outcome = &pb.ReportTaskRequest_Success{Success: &pb.TaskSuccess{Outputs: outputs(0, 1)}}
		}
		if _, err := s.ReportTask(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	report(next(t, s, w), "SECRET\n", &pb.TaskFailure{Message: "boom"})
	report(next(t, s, w), strings.Repeat("é", maxLog), nil)
	next(t, s, w)
	resp, err := s.GetJobAttempts(ctx, &pb.GetJobAttemptsRequest{JobId: job})
	if err != nil || len(resp.GetAttempts()) != 3 {
		t.Fatalf("got %v, %v; want 3 attempts", resp, err)
	}
	a, b, c := resp.GetAttempts()[0], resp.GetAttempts()[1], resp.GetAttempts()[2]
	if a.GetOutcome() != "failed" || a.GetError() != "boom" || a.GetLog() != "SECRET\n" || a.GetWorkerId() != w ||
		a.GetKind() != mapKind || a.GetStartedAt() == nil || a.GetEndedAt() == nil {
		t.Errorf("the failed attempt is %v", a)
	}
	if b.GetOutcome() != "completed" || b.GetError() != "" || b.GetAttempt() != 1 || b.GetLog() != strings.Repeat("é", maxLog/2) {
		t.Errorf("the completed attempt has outcome %q, error %q and %d bytes of log", b.GetOutcome(), b.GetError(), len(b.GetLog()))
	}
	if c.GetKind() != reduceKind || c.GetOutcome() != "" || c.GetEndedAt() != nil {
		t.Errorf("the running attempt is %v", c)
	}
	for _, rec := range log.records {
		if strings.Contains(fmt.Sprint(rec), "SECRET") {
			t.Errorf("the user's log is in the coordinator's: %v", rec)
		}
	}
	_, err = s.GetJobAttempts(ctx, &pb.GetJobAttemptsRequest{JobId: "job-9"})
	assertCode(t, err, codes.NotFound)
	log.err = fmt.Errorf("disk full")
	_, _ = s.CancelJob(ctx, &pb.CancelJobRequest{JobId: job})
	_, err = s.GetJobAttempts(ctx, &pb.GetJobAttemptsRequest{JobId: job})
	assertCode(t, err, codes.Unavailable)
}

// An attempt that was running when its job ended is not running any more: it
// was abandoned when the job ended.
func TestGetJobAttemptsOfAnEndedJob(t *testing.T) {
	s := NewServer(Config{})
	w := register(t, s)
	job := submitMaps(t, s, 1, nil)
	next(t, s, w)
	c, err := s.CancelJob(ctx, &pb.CancelJobRequest{JobId: job})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := s.GetJobAttempts(ctx, &pb.GetJobAttemptsRequest{JobId: job})
	if err != nil || len(resp.GetAttempts()) != 1 {
		t.Fatalf("got %v, %v; want 1 attempt", resp, err)
	}
	if a := resp.GetAttempts()[0]; a.GetOutcome() != "abandoned" || !proto.Equal(a.GetEndedAt(), c.GetStatus().GetFinishedAt()) {
		t.Errorf("got %v; want it abandoned at %v", a, c.GetStatus().GetFinishedAt())
	}
}

// A job keeps its most recent logs, up to maxJobLogs bytes.
func TestAttemptLogsAreBounded(t *testing.T) {
	j := &job{}
	now := time.Unix(1, 0)
	n := maxJobLogs/maxLog + 3
	for i := range n {
		task := Task{mapKind, uint32(i)}
		j.attempt(task, 0, "w1", now, false)
		j.attemptReported(task, 0, "w1", "", strings.Repeat("x", 2*maxLog))
	}
	total := 0
	for i, a := range j.attempts {
		if total += len(a.Log); (a.Log == "") != (i < 3) {
			t.Errorf("attempt %d has %d bytes of log", i, len(a.Log))
		}
	}
	if total != maxJobLogs {
		t.Errorf("%d bytes of logs, want %d", total, maxJobLogs)
	}
	j.attemptReported(Task{mapKind, 5}, 0, "another", "", "y")
	if strings.HasPrefix(j.attempts[5].Log, "y") {
		t.Error("took a log from another worker than the attempt's")
	}
	for i := range maxAttempts { // attempts that drop off take their logs along
		j.attempt(Task{reduceKind, uint32(i)}, 0, "w1", now, false)
	}
	if j.logBytes != 0 {
		t.Errorf("%d bytes counted for logs that are gone", j.logBytes)
	}
	// So that the attempts of a job that fails a lot fit in one gRPC reply.
	j.attemptReported(Task{reduceKind, 0}, 0, "w1", "x"+strings.Repeat("é", maxLog), "")
	if got := j.attempts[0].Error; got != "x"+strings.Repeat("é", maxLog/2-1) {
		t.Errorf("kept %d bytes of an error", len(got))
	}
	long := strings.Repeat("x", 2*maxLog)
	j.attemptReported(Task{reduceKind, 0}, 0, "w1", long, "")
	if unsafe.StringData(j.attempts[0].Error) == unsafe.StringData(long) {
		t.Error("the start of an error keeps all of it in memory")
	}
}
