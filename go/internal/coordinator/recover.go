package coordinator

import (
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
	"github.com/exios66/mapreduce-reloaded/go/internal/wal"
)

// Recover returns a server that resumes from the write-ahead log at path,
// creating it if needed (§3.3, ADR 0007). It replays the decisions there,
// then logs a restart: the attempts that were running stop, and workers
// register again under IDs the old coordinator never gave out. The server
// logs to path from then on, and reopens it the same way if it ever fails;
// the caller closes the server, or the returned log if it never failed.
// cfg.IDPrefix is ignored; worker IDs use a restart count from the log,
// and job numbers continue from the recovered sequence.
// Logged submission and finish times are preserved; missing times stay unknown.
// It returns log I/O, decoding, or replay errors, or Unavailable if
// recording the restart fails, joined with any error closing the log.
func Recover(cfg Config, path string) (*Server, *wal.Log, error) {
	cfg.IDPrefix = ""
	s := NewServer(cfg)
	s.replaying = true
	restarts := 0
	log, err := wal.Open(path, func(b []byte) error {
		rec := &pb.LogRecord{}
		if err := proto.Unmarshal(b, rec); err != nil {
			return err
		}
		if rec.GetRestarted() != nil {
			restarts++
		}
		return s.replay(rec)
	})
	if err != nil {
		return nil, nil, err
	}
	// Clean up the ended jobs only now, when the log says which jobs run:
	// a later job may write to the same output, and needs its TempDir.
	for _, j := range s.replayEnded {
		if s.writer(j.output) == nil {
			j.cleanup()
		}
	}
	for _, j := range s.running {
		j.setup()
	}
	s.replayEnded, s.replaying = nil, false
	s.cfg.Log = log
	s.forget() // jobs beyond a lower KeepJobs than the last coordinator's
	rec := &pb.LogRecord{Record: &pb.LogRecord_Restarted{Restarted: &pb.Restarted{}}}
	if err := s.record(rec, s.now()); err != nil {
		return nil, nil, errors.Join(err, log.Close())
	}
	_ = s.replay(rec) // cannot fail
	s.workers = NewRegistry(fmt.Sprintf("r%d-w", restarts+1))
	s.logPath = path
	return s, log, nil
}

// replay applies a logged decision as the handler that logged it did, at
// the time it was made.
// A missing timestamp leaves submission or finish times unknown. It returns
// an error for unknown records, inconsistent assignments, or invalid reports.
func (s *Server) replay(rec *pb.LogRecord) error {
	var at time.Time // zero in logs written before records had times
	if rec.GetAt() != nil {
		at = rec.GetAt().AsTime()
	}
	switch r := rec.GetRecord().(type) {
	case *pb.LogRecord_JobSubmitted:
		if n := r.JobSubmitted.GetRules(); n > currentRules {
			return fmt.Errorf("coordinator log: %s follows rules %d, of a newer coordinator than this one, which knows up to %d", r.JobSubmitted.GetJobId(), n, currentRules)
		}
		s.submit(r.JobSubmitted, at)
	case *pb.LogRecord_TaskAssigned:
		id := r.TaskAssigned.GetAttempt()
		j := s.jobs[id.GetTask().GetJobId()]
		if j == nil || j.ended {
			return fmt.Errorf("coordinator log: %v assigned outside a running job", id)
		}
		t := Task{id.GetTask().GetKind(), id.GetTask().GetIndex()}
		attempt, err := j.tasks.Assign(t, r.TaskAssigned.GetWorkerId(), at)
		if err == nil && attempt != id.GetAttempt() {
			err = fmt.Errorf("replayed as attempt %d", attempt)
		}
		if err != nil {
			return fmt.Errorf("coordinator log: assigning %v: %w", id, err)
		}
		j.placed[t] = append(j.placed[t], r.TaskAssigned.GetLocality())
	case *pb.LogRecord_TaskReported:
		job := r.TaskReported.GetAttempt().GetTask().GetJobId()
		j, ok := s.jobs[job]
		if !ok {
			return fmt.Errorf("coordinator log: report for unknown job %q", job)
		}
		_, ended, err := s.report(j, r.TaskReported, at)
		if err != nil {
			return fmt.Errorf("coordinator log: %w", err)
		}
		if ended { // the coordinator may have died before cleaning up
			s.replayEnded = append(s.replayEnded, j)
		}
	case *pb.LogRecord_WorkerLost:
		for _, j := range s.running {
			j.tasks.ResetWorker(r.WorkerLost.GetWorkerId())
		}
	case *pb.LogRecord_JobCancelled:
		j := s.jobs[r.JobCancelled.GetJobId()]
		if j == nil || j.ended {
			return fmt.Errorf("coordinator log: cancel of %q, which is not a running job", r.JobCancelled.GetJobId())
		}
		s.replayEnded = append(s.replayEnded, j)
		s.cancel(j, at)
	case *pb.LogRecord_Restarted:
		for _, j := range s.running {
			j.tasks.StopAll()
		}
	default:
		return fmt.Errorf("coordinator log: unknown record %v", rec)
	}
	return nil
}
