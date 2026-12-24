package statusweb

import (
	"strings"
	"time"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
	"github.com/exios66/mapreduce-reloaded/go/internal/coordinator"
)

// The shape of /status.json. The Python coordinator serves the same keys;
// the tests of both list them.
type jsonStatus struct {
	At      float64      `json:"at"`
	Jobs    []jsonJob    `json:"jobs"`
	Workers []jsonWorker `json:"workers"`
	Lost    []jsonLost   `json:"lost"`
}

type jsonJob struct {
	ID              string           `json:"id"`
	State           string           `json:"state"`
	Error           string           `json:"error"`
	MapCompleted    uint32           `json:"map_completed"`
	MapTotal        uint32           `json:"map_total"`
	ReduceCompleted uint32           `json:"reduce_completed"`
	ReduceTotal     uint32           `json:"reduce_total"`
	BackupAttempts  uint32           `json:"backup_attempts"`
	BackupWins      uint32           `json:"backup_wins"`
	MapHostLocal    uint32           `json:"map_host_local"`
	MapZoneLocal    uint32           `json:"map_zone_local"`
	Counters        map[string]int64 `json:"counters"`
	SubmittedAt     *float64         `json:"submitted_at"`
	FinishedAt      *float64         `json:"finished_at"`
	DurationSeconds *float64         `json:"duration_seconds"`
	Attempts        []jsonAttempt    `json:"attempts"`
}

// jsonAttempt is one ranged attempt for the timeline: its kind and index,
// what worker ran it, when it started and ended (both Unix seconds;
// started null if unknown, ended null while the attempt runs), whether the
// coordinator accepted its completion, and its outcome (null while it runs).
type jsonAttempt struct {
	Kind    string   `json:"kind"`
	Index   uint32   `json:"index"`
	Attempt uint32   `json:"attempt"`
	Worker  string   `json:"worker"`
	Started *float64 `json:"started"`
	Ended   *float64 `json:"ended"`
	Backup  bool     `json:"backup"`
	Ok      bool     `json:"ok"`
	Outcome *string  `json:"outcome"`
}

// kindName is a task kind without its enum prefix: "map".
func kindName(k pb.TaskKind) string {
	return strings.ToLower(strings.TrimPrefix(k.String(), "TASK_KIND_"))
}

type jsonWorker struct {
	ID       string        `json:"id"`
	Host     string        `json:"host"`
	Zone     string        `json:"zone"`
	Slots    uint32        `json:"slots"`
	LastSeen *float64      `json:"last_seen"`
	Running  []jsonRunning `json:"running"`
}

type jsonRunning struct {
	Job      string  `json:"job"`
	Task     string  `json:"task"`
	Progress float32 `json:"progress"`
}

type jsonLost struct {
	ID    string   `json:"id"`
	At    float64  `json:"at"`
	Tasks []string `json:"tasks"` // each after its job
}

// outcome is an attempt's outcome, or nil while it runs.
func outcome(o string) *string {
	if o == "" {
		return nil
	}
	return &o
}

// unix is t as Unix seconds, or nil if t was never set.
func unix(t time.Time) *float64 {
	if t.IsZero() {
		return nil
	}
	s := float64(t.UnixNano()) / 1e9
	return &s
}

// toJSON is st in the shape of /status.json.
func toJSON(st coordinator.Status) jsonStatus {
	out := jsonStatus{At: *unix(st.At), Jobs: []jsonJob{}, Workers: []jsonWorker{}, Lost: []jsonLost{}}
	for _, j := range st.Jobs {
		jj := jsonJob{
			ID: j.GetJobId(), State: stateName(j.GetState()), Error: j.GetError(),
			MapCompleted: j.GetMapTasksCompleted(), MapTotal: j.GetMapTasksTotal(),
			ReduceCompleted: j.GetReduceTasksCompleted(), ReduceTotal: j.GetReduceTasksTotal(),
			BackupAttempts: j.GetBackupAttempts(), BackupWins: j.GetBackupWins(),
			MapHostLocal: j.GetMapTasksHostLocal(), MapZoneLocal: j.GetMapTasksZoneLocal(),
			Counters: map[string]int64{}, Attempts: []jsonAttempt{},
		}
		for k, v := range j.GetCounters().GetValues() {
			jj.Counters[k] = v
		}
		if j.GetSubmittedAt() != nil {
			jj.SubmittedAt = unix(j.GetSubmittedAt().AsTime())
		}
		if j.GetFinishedAt() != nil {
			jj.FinishedAt = unix(j.GetFinishedAt().AsTime())
		}
		if d, ok := duration(j, st.At); ok {
			s := d.Seconds()
			jj.DurationSeconds = &s
		}
		for _, a := range st.Attempts[j.GetJobId()] {
			jj.Attempts = append(jj.Attempts, jsonAttempt{
				Kind: kindName(a.Kind), Index: a.Index, Attempt: a.Attempt,
				Worker: a.Worker, Started: unix(a.Started), Ended: unix(a.Ended),
				Backup: a.Backup, Ok: a.Ok, Outcome: outcome(a.Outcome),
			})
		}
		out.Jobs = append(out.Jobs, jj)
	}
	for _, w := range st.Workers {
		jw := jsonWorker{
			ID: w.ID, Host: w.Info.GetHost(), Zone: w.Info.GetZone(), Slots: w.Info.GetSlots(),
			LastSeen: unix(w.LastSeen), Running: []jsonRunning{},
		}
		for _, t := range w.Running {
			jw.Running = append(jw.Running, jsonRunning{Job: t.Job, Task: t.Task.String(), Progress: w.Progress[t]})
		}
		out.Workers = append(out.Workers, jw)
	}
	for _, l := range st.Lost {
		jl := jsonLost{ID: l.ID, At: *unix(l.At), Tasks: []string{}}
		for _, t := range l.Tasks {
			jl.Tasks = append(jl.Tasks, t.String())
		}
		out.Lost = append(out.Lost, jl)
	}
	return out
}
