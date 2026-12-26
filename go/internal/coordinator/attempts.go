package coordinator

import (
	"slices"
	"strings"
	"time"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
)

// maxAttempts is the most attempts Status keeps for one job. A job with more
// attempts shows only its most recent ones, as the page says, so a status
// stays small for jobs of any size.
const maxAttempts = 512

// AttemptRange is one attempt of one task of one job, for the status page's
// task timeline: when the coordinator started it on its worker, and when it
// heard that it ended. The times come from the coordinator's clock, as
// Status's. Costs start when the coordinator accepts the assignment, not
// when the worker starts running it (§3.3).
type AttemptRange struct {
	Kind    pb.TaskKind
	Index   uint32
	Attempt uint32
	Worker  string
	Started time.Time
	Ended   time.Time // zero while the attempt is running
	Backup  bool      // started while another attempt of the task was running (§3.6)
	Ok      bool      // the coordinator accepted its completion report
	// Outcome is empty while the attempt runs, then one of the Outcome
	// constants: how the coordinator stopped counting on it.
	Outcome string
	Error   string // why it failed, if it reported that it did
	Log     string // the last lines its user code logged, if it has reported
}

// maxLog is how much of an attempt's log the coordinator keeps, in bytes,
// and of its error, and maxJobLogs how much log for a whole job: the oldest
// go first. So every attempt it keeps fits in one gRPC reply.
const (
	maxLog     = 4 << 10
	maxJobLogs = 256 << 10
)

// An attempt's Outcome once it ends.
const (
	OutcomeCompleted  = "completed"  // its completion report was accepted
	OutcomeFailed     = "failed"     // it reported a failure
	OutcomeSuperseded = "superseded" // another attempt of its task completed first
	OutcomeLost       = "lost"       // its worker was declared lost
)

// attempt records that the coordinator assigned an attempt at t now. Once a
// job reaches maxAttempts attempts, history drops its oldest attempt: the
// page's timeline loses its left edge instead of wrongly shifting.
func (j *job) attempt(t Task, attempt uint32, worker string, now time.Time, backup bool) {
	if len(j.attempts) == maxAttempts {
		j.logBytes -= len(j.attempts[0].Log)
		copy(j.attempts, j.attempts[1:])
		j.attempts = j.attempts[:maxAttempts-1]
	}
	j.attempts = append(j.attempts, AttemptRange{
		Kind: t.Kind, Index: t.Index, Attempt: attempt, Worker: worker,
		Started: now, Backup: backup,
	})
}

// attemptEnded records the outcome of the job's open attempt at
// (t, attempt), which reports arrive in order (§4.9). A stale or invalid
// report has already been rejected by the time this is called.
func (j *job) attemptEnded(t Task, attempt uint32, at time.Time, outcome string) {
	for i := len(j.attempts) - 1; i >= 0; i-- {
		a := &j.attempts[i]
		if a.Kind == t.Kind && a.Index == t.Index && a.Attempt == attempt && a.Ended.IsZero() {
			a.Ended, a.Ok, a.Outcome = at, outcome == OutcomeCompleted, outcome
			return
		}
	}
}

// attemptReported keeps what worker reported of the attempt at (t, attempt),
// also if the coordinator had stopped counting on it: its error, if it
// failed, and the end of its log.
func (j *job) attemptReported(t Task, attempt uint32, worker, err, log string) {
	i := slices.IndexFunc(j.attempts, func(a AttemptRange) bool {
		return a.Kind == t.Kind && a.Index == t.Index && a.Attempt == attempt && a.Worker == worker
	})
	if i < 0 {
		return
	}
	a := &j.attempts[i]
	// Either cut may split a character. The clones let go of the rest.
	err = strings.Clone(strings.ToValidUTF8(err[:min(len(err), maxLog)], ""))
	log = strings.Clone(strings.ToValidUTF8(log[max(0, len(log)-maxLog):], ""))
	j.logBytes += len(log) - len(a.Log)
	a.Error, a.Log = err, log
	for k := 0; j.logBytes > maxJobLogs; k++ {
		j.logBytes -= len(j.attempts[k].Log)
		j.attempts[k].Log = ""
	}
}

// attemptsStopped ends, at at with outcome, every open attempt for which
// stopped is true: the coordinator no longer waits for their reports, so
// they would otherwise stay open on the timeline for good.
func (j *job) attemptsStopped(stopped func(AttemptRange) bool, at time.Time, outcome string) {
	for i := range j.attempts {
		if a := &j.attempts[i]; a.Ended.IsZero() && stopped(*a) {
			a.Ended, a.Outcome = at, outcome
		}
	}
}
