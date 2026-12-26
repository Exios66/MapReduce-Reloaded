package coordinator

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
	"github.com/exios66/mapreduce-reloaded/go/internal/storage"
	"github.com/exios66/mapreduce-reloaded/go/internal/wire"
)

// CancelJob stops a running job (ADR 0028). The cancel is logged before
// anything changes, so one that returns Unavailable has not happened. The
// job's attempts stop with their workers' next heartbeats, whose reports it
// ignores, and its temporary files are removed; part files that finished
// reduce tasks have committed stay, as they do when a job fails.
// Cancelling a job that was cancelled already succeeds. It returns NotFound
// for an unknown or forgotten job, FailedPrecondition for one that succeeded
// or failed, and Unavailable while the log refuses records.
func (s *Server) CancelJob(_ context.Context, req *pb.CancelJobRequest) (*pb.CancelJobResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.failed(); err != nil {
		return nil, err
	}
	j, ok := s.jobs[req.GetJobId()]
	switch {
	case !ok:
		return nil, status.Errorf(codes.NotFound, "unknown job %q", req.GetJobId())
	case j.stopped:
	case j.ended:
		return nil, status.Errorf(codes.FailedPrecondition, "job %s has already ended", j.id)
	default:
		now := s.now()
		if err := s.record(&pb.LogRecord{Record: &pb.LogRecord_JobCancelled{JobCancelled: &pb.JobCancelled{JobId: j.id}}}, now); err != nil {
			return nil, err
		}
		s.cancel(j, now)
		slog.Info("job cancelled", "job", j.id, "seconds", j.finished.Sub(j.submitted).Seconds())
		j.cleanup()
	}
	return &pb.CancelJobResponse{Status: j.status()}, nil
}

// cancel ends j, a running job, at at, as a client asked. The caller cleans
// up j's output.
func (s *Server) cancel(j *job, at time.Time) {
	j.stopped = true
	s.end(j, "", at)
}

// ListJobs returns the jobs the server keeps, in the order submitted, each
// with its status but not its counters. It returns Unavailable while the log
// refuses records.
func (s *Server) ListJobs(context.Context, *pb.ListJobsRequest) (*pb.ListJobsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.failed(); err != nil {
		return nil, err
	}
	resp := &pb.ListJobsResponse{}
	for _, j := range s.order {
		st := j.status()
		st.Counters = nil
		resp.Jobs = append(resp.Jobs, &pb.JobSummary{Status: st, Program: j.spec.GetProgram(), Output: j.spec.GetOutput(), Priority: j.spec.GetPriority()})
	}
	return resp, nil
}

// GetJobAttempts returns what became of a job's attempts, with their errors
// and the last lines their user code logged, as far as this process has seen
// them. It returns NotFound for an unknown or forgotten job, and Unavailable
// while the log refuses records.
func (s *Server) GetJobAttempts(_ context.Context, req *pb.GetJobAttemptsRequest) (*pb.GetJobAttemptsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.failed(); err != nil {
		return nil, err
	}
	j, ok := s.jobs[req.GetJobId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "unknown job %q", req.GetJobId())
	}
	resp := &pb.GetJobAttemptsResponse{}
	for _, a := range j.attempts {
		if a.Ended.IsZero() && j.ended { // its job ended without hearing from it
			a.Ended, a.Outcome = j.finished, "abandoned"
		}
		resp.Attempts = append(resp.Attempts, &pb.JobAttempt{
			Kind: a.Kind, Index: a.Index, Attempt: a.Attempt, WorkerId: a.Worker,
			StartedAt: timestamp(a.Started), EndedAt: timestamp(a.Ended), Backup: a.Backup,
			Outcome: a.Outcome, Error: a.Error, Log: a.Log,
		})
	}
	return resp, nil
}

// missing names the first thing job needs that a worker with capabilities c
// lacks, or returns "" if the worker can run it. A worker that sends no
// capabilities is older than they are. It can run every job (ADR 0027) but
// one with a Python job file, a program it does not know (ADR 0029).
func missing(c *pb.WorkerCapabilities, job *pb.JobSpec) string {
	language := "" // of the job file, if it has one
	switch {
	case job.GetPythonSource() != "":
		language = wire.LanguagePython
	case job.GetProgramSource() != "":
		language = wire.LanguageGo
	}
	if c == nil && language != wire.LanguagePython {
		return ""
	}
	if language != "" && !slices.Contains(c.GetJobFileLanguages(), language) {
		return language + " job files"
	}
	if language == "" && !slices.Contains(c.GetPrograms(), job.GetProgram()) {
		return fmt.Sprintf("program %q", job.GetProgram())
	}
	for _, codec := range []string{job.GetIntermediateCodec(), job.GetOutputCodec()} {
		if codec != "" && codec != "none" && !slices.Contains(c.GetCodecs(), codec) {
			return fmt.Sprintf("codec %q", codec)
		}
	}
	for _, uri := range append([]string{job.GetOutput()}, job.GetInputs()...) {
		if scheme := storage.Scheme(uri); scheme != "" && scheme != "file" && !slices.Contains(c.GetStorageSchemes(), scheme) {
			return scheme + ":// storage"
		}
	}
	return ""
}

// warnUnrunnable logs why job id will wait if there are workers but none of
// them can run it. Call it under the lock.
func (s *Server) warnUnrunnable(id string, job *pb.JobSpec) {
	why := ""
	for _, w := range s.workers.All() {
		if why = missing(w.Info.GetCapabilities(), job); why == "" {
			return
		}
	}
	if why != "" {
		slog.Warn("no worker can run the job; it waits for one that can", "job", id, "missing", why)
	}
}
