package coordinator

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
	mrtask "github.com/exios66/mapreduce-reloaded/go/internal/task"
	"github.com/exios66/mapreduce-reloaded/go/internal/wire"
)

// oneLine writes a one-line input file and returns its path.
func oneLine(t *testing.T) string {
	t.Helper()
	in := filepath.Join(t.TempDir(), "in.txt")
	if err := os.WriteFile(in, []byte("a b\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return in
}

// submitJob submits word count over one split with r reduce tasks, after
// change, if not nil, has changed the job. It returns the job's ID.
func submitJob(t *testing.T, s *Server, output string, r uint32, change func(*pb.JobSpec)) string {
	t.Helper()
	spec := &pb.JobSpec{Program: "wordcount", Inputs: []string{oneLine(t)}, Output: output, NumReduceTasks: r}
	if change != nil {
		change(spec)
	}
	sub, err := s.SubmitJob(ctx, &pb.SubmitJobRequest{Job: spec})
	if err != nil {
		t.Fatal(err)
	}
	return sub.GetJobId()
}

func exists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// Cancelling a job stops its attempts, removes its temporary files, makes
// room for the next job, and survives a restart. A repeated cancel
// succeeds, and an ended job's outcome cannot change.
func TestCancelJob(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coordinator.log")
	s := recoverServer(t, Config{}, path)
	w, out := register(t, s), t.TempDir()
	job := submitJob(t, s, out, 2, nil)
	attempt := next(t, s, w)

	resp, err := s.CancelJob(ctx, &pb.CancelJobRequest{JobId: job})
	if err != nil {
		t.Fatal(err)
	}
	st := resp.GetStatus()
	if st.GetState() != pb.JobState_JOB_STATE_CANCELLED || st.GetError() != "" || st.GetFinishedAt() == nil {
		t.Fatalf("cancelled job's status %v", st)
	}
	if exists(filepath.Join(out, mrtask.TempDir)) {
		t.Error("the cancelled job left its temporary directory")
	}
	hb, err := s.Heartbeat(ctx, &pb.HeartbeatRequest{WorkerId: w, Running: []*pb.TaskProgress{{Attempt: attempt}}})
	if err != nil || len(hb.GetCancel()) != 1 || len(hb.GetActiveJobs().GetJobIds()) != 0 {
		t.Fatalf("heartbeat after the cancel: %v, %v; want the attempt stopped and no active job", hb, err)
	}
	if succeed(t, s, w, attempt, outputs(0, 2)) {
		t.Error("accepted a report for a cancelled job")
	}
	again, err := s.CancelJob(ctx, &pb.CancelJobRequest{JobId: job})
	if err != nil || !proto.Equal(again.GetStatus(), st) {
		t.Fatalf("second cancel: %v, %v; want the same status as the first", again, err)
	}
	_, err = s.CancelJob(ctx, &pb.CancelJobRequest{JobId: "job-99"})
	assertCode(t, err, codes.NotFound)

	// The next job runs, and once it has succeeded it cannot be cancelled.
	other := submitJob(t, s, t.TempDir(), 1, nil)
	succeed(t, s, w, next(t, s, w), outputs(0, 1))
	succeed(t, s, w, next(t, s, w), nil)
	_, err = s.CancelJob(ctx, &pb.CancelJobRequest{JobId: other})
	assertCode(t, err, codes.FailedPrecondition)

	if err := os.Mkdir(filepath.Join(out, mrtask.TempDir), 0o755); err != nil { // as if it died before cleaning up
		t.Fatal(err)
	}
	s = recoverServer(t, Config{}, path)
	if got := jobStatus(t, s, job); !proto.Equal(got, st) {
		t.Fatalf("after a restart the cancelled job is %v, want %v", got, st)
	}
	if exists(filepath.Join(out, mrtask.TempDir)) {
		t.Error("recovery did not finish the cancelled job's cleanup")
	}
	if got := jobStatus(t, s, other).GetState(); got != pb.JobState_JOB_STATE_SUCCEEDED {
		t.Fatalf("after a restart the other job is %v", got)
	}
}

// A cancel that cannot be logged is refused, and changes nothing.
func TestCancelJobLogFails(t *testing.T) {
	log := &memLog{}
	s := NewServer(Config{Log: log})
	out := t.TempDir()
	job := submitJob(t, s, out, 1, nil)
	log.err = fmt.Errorf("disk full")
	_, err := s.CancelJob(ctx, &pb.CancelJobRequest{JobId: job})
	assertCode(t, err, codes.Unavailable)
	if active(s) == nil || !exists(filepath.Join(out, mrtask.TempDir)) {
		t.Fatal("the job ended although its cancel was not logged")
	}
	_, err = s.ListJobs(ctx, &pb.ListJobsRequest{})
	assertCode(t, err, codes.Unavailable)
	_, err = s.CancelJob(ctx, &pb.CancelJobRequest{JobId: job})
	assertCode(t, err, codes.Unavailable)
}

// ListJobs lists the jobs still kept, oldest first, without their counters.
func TestListJobs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coordinator.log")
	s := recoverServer(t, Config{KeepJobs: 2}, path)
	if l, err := s.ListJobs(ctx, &pb.ListJobsRequest{}); err != nil || len(l.GetJobs()) != 0 {
		t.Fatalf("no jobs: got %v, %v", l, err)
	}
	w := register(t, s)
	var outs []string
	for i := range 4 {
		outs = append(outs, t.TempDir())
		job := submitJob(t, s, outs[i], 1, nil)
		switch i {
		case 0, 2: // job-3 succeeds
			succeed(t, s, w, next(t, s, w), outputs(0, 1))
			succeed(t, s, w, next(t, s, w), nil)
		case 1:
			if _, err := s.CancelJob(ctx, &pb.CancelJobRequest{JobId: job}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for restarted := range 2 { // the compacted log holds the same jobs
		l, err := s.ListJobs(ctx, &pb.ListJobsRequest{})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, j := range l.GetJobs() {
			got = append(got, fmt.Sprintf("%s %v %s %v", j.GetStatus().GetJobId(), j.GetStatus().GetState(), j.GetProgram(), slices.Index(outs, j.GetOutput())))
			if j.GetStatus().GetCounters() != nil {
				t.Errorf("%s is listed with counters", j.GetStatus().GetJobId())
			}
		}
		want := []string{
			"job-2 JOB_STATE_CANCELLED wordcount 1", "job-3 JOB_STATE_SUCCEEDED wordcount 2", "job-4 JOB_STATE_PENDING wordcount 3",
		}
		if !slices.Equal(got, want) {
			t.Fatalf("restarted %d times: listed %q, want %q", restarted, got, want)
		}
		s = recoverServer(t, Config{KeepJobs: 2}, path)
	}
}

// A job ends with its last reduce task even if a worker's map output was
// lost while it ran, and its status says that every map task was done.
func TestJobEndsWithoutRedoingMaps(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coordinator.log")
	cfg := Config{WorkerTimeout: time.Minute}
	s := recoverServer(t, cfg, path)
	w1, w2 := register(t, s), register(t, s)
	job := submitJob(t, s, t.TempDir(), 1, nil)
	succeed(t, s, w1, next(t, s, w1), outputs(0, 1))
	reduce := next(t, s, w2)
	s.mu.Lock()
	s.workers.workers[w1].LastSeen = time.Now().Add(-time.Hour)
	s.mu.Unlock()
	if dead := s.Expire(time.Now()); !slices.Equal(dead, []string{w1}) {
		t.Fatalf("expired %v, want %s", dead, w1)
	}
	if st := jobStatus(t, s, job); st.GetState() != pb.JobState_JOB_STATE_MAPPING || st.GetMapTasksCompleted() != 0 {
		t.Fatalf("status %v; want the lost map to run again while a reduce may need it", st)
	}
	succeed(t, s, w2, reduce, nil)
	want := jobStatus(t, s, job)
	if want.GetState() != pb.JobState_JOB_STATE_SUCCEEDED || want.GetMapTasksCompleted() != 1 || want.GetCounters().GetValues()["n"] != 2 {
		t.Fatalf("status %v; want succeeded, 1/1 maps", want)
	}
	if got := jobStatus(t, recoverServer(t, cfg, path), job); !proto.Equal(got, want) {
		t.Fatalf("after a restart the status is %v, want %v", got, want)
	}
}

// legacyLog returns a log of one job with the records a coordinator wrote
// before the rules changed: it ran lost map tasks again even when their
// output was in shared storage or every reduce task was done.
func legacyLog(rules uint32) []*pb.LogRecord {
	id := func(kind pb.TaskKind, attempt uint32) *pb.TaskAttemptId {
		return &pb.TaskAttemptId{Task: &pb.TaskId{JobId: "job-1", Kind: kind}, Attempt: attempt}
	}
	assigned := func(a *pb.TaskAttemptId, w string) *pb.LogRecord {
		return &pb.LogRecord{Record: &pb.LogRecord_TaskAssigned{TaskAssigned: &pb.TaskAssigned{Attempt: a, WorkerId: w}}}
	}
	done := func(a *pb.TaskAttemptId, w string, outs []*pb.PartitionLocation) *pb.LogRecord {
		return &pb.LogRecord{Record: &pb.LogRecord_TaskReported{TaskReported: &pb.ReportTaskRequest{
			WorkerId: w, Attempt: a, Outcome: &pb.ReportTaskRequest_Success{Success: &pb.TaskSuccess{Outputs: outs}},
		}}}
	}
	lost := &pb.LogRecord{Record: &pb.LogRecord_WorkerLost{WorkerLost: &pb.WorkerLost{WorkerId: "w1"}}}
	return []*pb.LogRecord{
		{Record: &pb.LogRecord_JobSubmitted{JobSubmitted: &pb.JobSubmitted{
			JobId: "job-1", Job: &pb.JobSpec{NumReduceTasks: 1}, Splits: []*pb.InputSplit{{}}, Rules: rules,
		}}},
		assigned(id(mapKind, 0), "w1"), done(id(mapKind, 0), "w1", sharedOutputs(0, 1, 0)),
		assigned(id(reduceKind, 0), "w2"), lost, done(id(reduceKind, 0), "w2", nil),
		assigned(id(mapKind, 1), "w2"), done(id(mapKind, 1), "w2", sharedOutputs(0, 1, 1)),
	}
}

// A log written before the rules changed replays by the rules it was written
// by, so upgrading a coordinator neither refuses its log nor changes a job.
// One with rules this coordinator does not know is refused.
func TestReplayLegacyRules(t *testing.T) {
	s := NewServer(Config{})
	for i, rec := range legacyLog(0) {
		if st := pb.JobState_JOB_STATE_SUCCEEDED; i > 0 && jobStatus(t, s, "job-1").GetState() == st {
			t.Fatalf("the job succeeded before record %d", i)
		}
		if err := s.replay(rec); err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
	}
	if st := jobStatus(t, s, "job-1"); st.GetState() != pb.JobState_JOB_STATE_SUCCEEDED {
		t.Fatalf("replayed job %v", st)
	}

	s = NewServer(Config{})
	if err := s.replay(legacyLog(99)[0]); err == nil || !strings.Contains(err.Error(), "newer") {
		t.Fatalf("a log with unknown rules: %v", err)
	}
	if err := s.replay(&pb.LogRecord{Record: &pb.LogRecord_JobCancelled{JobCancelled: &pb.JobCancelled{JobId: "job-9"}}}); err == nil {
		t.Fatal("replayed the cancel of a job that is not running")
	}
}

// Shared storage that keeps losing a map task's output fails the job once
// the losses reach MaxTaskFailures, rather than running the map for ever.
func TestLostSharedOutputFailsTheJob(t *testing.T) {
	s, w, job := newJobWith(t, Config{MaxTaskFailures: 3}, 1)
	for n := range 3 {
		if st := jobStatus(t, s, job).GetState(); st == pb.JobState_JOB_STATE_FAILED {
			t.Fatalf("failed after %d losses, want 3", n)
		}
		m := next(t, s, w)
		succeed(t, s, w, m, sharedOutputs(0, 1, m.GetAttempt()))
		if _, err := s.ReportTask(ctx, &pb.ReportTaskRequest{WorkerId: w, Attempt: next(t, s, w), Outcome: &pb.ReportTaskRequest_Failure{
			Failure: &pb.TaskFailure{Message: "no such file", LostOutput: sharedOutputs(0, 1, m.GetAttempt())[0]},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	st := jobStatus(t, s, job)
	if st.GetState() != pb.JobState_JOB_STATE_FAILED || !strings.Contains(st.GetError(), "MAP 0") || !strings.Contains(st.GetError(), "3 times") ||
		!strings.Contains(st.GetError(), "no such file") {
		t.Fatalf("status %v; want it failed for map 0's lost output", st)
	}
}

// The coordinator gives a worker only tasks of jobs it says it can run; a
// worker that says nothing runs everything but Python job files, which are
// newer than it is (ADR 0027, ADR 0029).
func TestWorkerCapabilities(t *testing.T) {
	all := &pb.WorkerCapabilities{Programs: []string{"wordcount"}, JobFileLanguages: []string{"go"}, Codecs: []string{"zstd"}, StorageSchemes: []string{"s3"}}
	for _, tc := range []struct {
		name string
		caps *pb.WorkerCapabilities
		job  *pb.JobSpec
		want string // what is missing
	}{
		{"unset", nil, &pb.JobSpec{Program: "grep", IntermediateCodec: "zstd", Output: "s3://b/o"}, ""},
		{"unset, go job file", nil, &pb.JobSpec{Program: "x.go", ProgramSource: "package job", ProgramLanguage: wire.LanguageGo}, ""},
		{"unset, other job file", nil, &pb.JobSpec{Program: "x.py", ProgramSource: "x", ProgramLanguage: wire.LanguagePython}, wire.LanguagePython + " job files"},
		{"everything", all, &pb.JobSpec{Program: "wordcount", IntermediateCodec: "zstd", OutputCodec: "none", Inputs: []string{"s3://b/i", "/in"}, Output: "s3://b/o"}, ""},
		{"program", all, &pb.JobSpec{Program: "grep"}, `program "grep"`},
		{"job file", all, &pb.JobSpec{Program: "x.go", ProgramSource: "package job"}, ""},
		{"no job files", &pb.WorkerCapabilities{Programs: []string{"x.go"}}, &pb.JobSpec{Program: "x.go", ProgramSource: "package job"}, "go job files"},
		{"go job file by name", all, &pb.JobSpec{Program: "x", ProgramSource: "package job", ProgramLanguage: "go"}, ""},
		{"other job file", all, &pb.JobSpec{Program: "x.py", ProgramSource: "x", ProgramLanguage: wire.LanguagePython}, wire.LanguagePython + " job files"},
		{"both job files", &pb.WorkerCapabilities{JobFileLanguages: []string{wire.LanguageGo, wire.LanguagePython}}, &pb.JobSpec{Program: "x.py", ProgramSource: "x", ProgramLanguage: wire.LanguagePython}, ""},
		{"map codec", all, &pb.JobSpec{Program: "wordcount", IntermediateCodec: "snappy"}, `codec "snappy"`},
		{"output codec", all, &pb.JobSpec{Program: "wordcount", OutputCodec: "snappy"}, `codec "snappy"`},
		{"input scheme", &pb.WorkerCapabilities{Programs: []string{"wordcount"}}, &pb.JobSpec{Program: "wordcount", Inputs: []string{"file:///a", "s3://b/i"}}, "s3:// storage"},
		{"output scheme", &pb.WorkerCapabilities{Programs: []string{"wordcount"}}, &pb.JobSpec{Program: "wordcount", Output: "s3://b/o"}, "s3:// storage"},
	} {
		if got := missing(tc.caps, tc.job); got != tc.want {
			t.Errorf("%s: missing %q, want %q", tc.name, got, tc.want)
		}
	}

	s := NewServer(Config{Backups: true})
	reg, err := s.RegisterWorker(ctx, &pb.RegisterWorkerRequest{Worker: &pb.WorkerInfo{Capabilities: &pb.WorkerCapabilities{Programs: []string{"grep"}}}})
	if err != nil {
		t.Fatal(err)
	}
	submitJob(t, s, t.TempDir(), 1, nil)
	if id := next(t, s, reg.GetWorkerId()); id != nil {
		t.Fatalf("a worker without word count got %v", id)
	}
	able := register(t, s)
	if next(t, s, able) == nil {
		t.Fatal("a worker that can run the job got no task")
	}
	if id := next(t, s, reg.GetWorkerId()); id != nil {
		t.Fatalf("a worker without word count got a backup, %v", id)
	}
}

// The job's shuffle mode is checked when it is submitted.
func TestSubmitJobShuffle(t *testing.T) {
	s := NewServer(Config{})
	for shuffle, ok := range map[string]bool{"": true, "worker": true, "storage": true, "disk": false} {
		sub, err := s.SubmitJob(ctx, &pb.SubmitJobRequest{Job: &pb.JobSpec{
			Program: "wordcount", Inputs: []string{oneLine(t)}, Output: t.TempDir(), NumReduceTasks: 1, Shuffle: shuffle,
		}})
		if !ok {
			assertCode(t, err, codes.InvalidArgument)
			continue
		}
		if err != nil {
			t.Fatalf("shuffle %q: %v", shuffle, err)
		}
		if _, err := s.CancelJob(ctx, &pb.CancelJobRequest{JobId: sub.GetJobId()}); err != nil {
			t.Fatal(err)
		}
	}
}
