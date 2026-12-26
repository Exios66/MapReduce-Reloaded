package coordinator

import (
	"time"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
)

// maxLost is how many lost workers Status remembers.
const maxLost = 100

// Status is what the coordinator's status page shows (§4.8).
type Status struct {
	At      time.Time                  // when it was taken
	Jobs    []*pb.GetJobStatusResponse // every job, in the order submitted
	Workers []WorkerStatus             // the live workers, in the order they registered
	Lost    []LostWorker               // the last maxLost workers lost since the process started, oldest first
	// Attempts is each job's try, up to maxAttempts. History comes from the
	// running server's memory: a coordinator restart loses what its write-ahead
	// log held for assignments, on which history would be rebuilt.
	Attempts map[string][]AttemptRange
}

// JobTask is one task of one job.
type JobTask struct {
	Job string // its ID
	Task
}

// String names the task after its job.
func (t JobTask) String() string { return t.Job + " " + t.Task.String() }

// WorkerStatus is a live worker and the tasks it is running, with the
// fraction of each one's input the worker last reported processed.
type WorkerStatus struct {
	Worker
	Running  []JobTask
	Progress map[JobTask]float32
}

// LostWorker is a worker declared dead (§3.3), and the tasks of the running
// jobs it was running or had completed, which had to run again.
type LostWorker struct {
	ID    string
	At    time.Time
	Tasks []JobTask
}

// Status returns a copy of the coordinator's state.
func (s *Server) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := Status{At: s.now(), Lost: append([]LostWorker(nil), s.lost...)}
	st.Attempts = map[string][]AttemptRange{}
	for _, j := range s.order {
		st.Jobs = append(st.Jobs, j.status())
		st.Attempts[j.id] = append([]AttemptRange(nil), j.attempts...)
	}
	at := map[string]int{} // each worker's place in st.Workers
	for i, w := range s.workers.All() {
		st.Workers = append(st.Workers, WorkerStatus{Worker: w})
		at[w.ID] = i
	}
	for _, j := range s.running {
		for id, tasks := range j.tasks.Running() {
			i, ok := at[id]
			if !ok {
				continue
			}
			w := &st.Workers[i]
			if w.Progress == nil {
				w.Progress = map[JobTask]float32{}
			}
			for _, t := range tasks {
				w.Running = append(w.Running, JobTask{j.id, t})
				w.Progress[JobTask{j.id, t}] = j.tasks.Fraction(t, id)
			}
		}
	}
	return st
}
