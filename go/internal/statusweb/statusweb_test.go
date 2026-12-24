package statusweb

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
	"github.com/exios66/mapreduce-reloaded/go/internal/coordinator"
)

type source coordinator.Status

func (s source) Status() coordinator.Status { return coordinator.Status(s) }

var m0 = coordinator.JobTask{Job: "job-1", Task: coordinator.Task{Kind: pb.TaskKind_TASK_KIND_MAP, Index: 0}}

// at is when the status was taken: job-1 has run for 2.5 s, and job-2 ran
// for 90 s. job-3 was replayed from a log with no times.
var at = time.Date(2026, 10, 24, 12, 0, 0, 0, time.UTC)

var status = source{
	At: at,
	Jobs: []*pb.GetJobStatusResponse{{
		JobId: "job-1", State: pb.JobState_JOB_STATE_MAPPING, MapTasksTotal: 7, MapTasksCompleted: 3, ReduceTasksTotal: 4,
		Counters:    &pb.Counters{Values: map[string]int64{"map.input_records": 12, "map.input.records": 20, "map.output.records": 8, `odd"name`: 1}},
		Error:       "<script>",
		SubmittedAt: timestamppb.New(at.Add(-2500 * time.Millisecond)),
	}, {
		JobId: "job-2", State: pb.JobState_JOB_STATE_SUCCEEDED, BackupAttempts: 3, BackupWins: 1, MapTasksHostLocal: 5, MapTasksZoneLocal: 2,
		SubmittedAt: timestamppb.New(at.Add(-time.Hour)),
		FinishedAt:  timestamppb.New(at.Add(-time.Hour + 90*time.Second)),
	}, {
		JobId: "job-3", State: pb.JobState_JOB_STATE_SUCCEEDED,
	}},
	Workers: []coordinator.WorkerStatus{
		{Worker: coordinator.Worker{ID: "w2", LastSeen: at.Add(-3 * time.Second), Info: &pb.WorkerInfo{Host: "host-b", Zone: "zone-x", Slots: 4}}, Running: []coordinator.JobTask{m0}, Progress: map[coordinator.JobTask]float32{m0: 0.426}},
		{Worker: coordinator.Worker{ID: "w3"}},
	},
	Lost: []coordinator.LostWorker{{ID: "w1", At: time.Now(), Tasks: []coordinator.JobTask{m0}}},
}

func get(t *testing.T, path string) (*http.Response, string) {
	t.Helper()
	srv := httptest.NewServer(Handler(status))
	t.Cleanup(srv.Close)
	resp, err := http.Get(srv.URL + path)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	if err = errors.Join(err, resp.Body.Close()); err != nil {
		t.Fatal(err)
	}
	return resp, string(body)
}

func TestPage(t *testing.T) {
	resp, body := get(t, "/")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %s", resp.Status)
	}
	for _, want := range []string{"job-1", "badge state-mapping", ">mapping<", ">2.5s<", ">1m30s<", "3 started, 1 won", "3/7 &middot; 43%", `max="7" value="3"`, "map in <b>20</b>", "map.input_records: 12", "host-b", "w3", "w1", m0.String(), m0.String() + "</span> 43%<br>", "&lt;script&gt;", "prefers-color-scheme: dark", `id="job-job-1"`, `href="#job-job-1"`, "local maps: host <b>5</b>, zone <b>2</b>", "zone-x", "1/4", "3s ago"} {
		if !strings.Contains(body, want) {
			t.Errorf("page lacks %q", want)
		}
	}
	if strings.Count(body, "<script") != 1 {
		t.Error("page has a script besides its own: the job's error was not escaped")
	}
	if !strings.Contains(body, "<body>") {
		t.Error("page is dark by default")
	}
	if _, dark := get(t, "/?theme=dark"); !strings.Contains(dark, `<body class="dark">`) {
		t.Error("?theme=dark did not set the dark class")
	}
	if resp, _ := get(t, "/nope"); resp.StatusCode != http.StatusNotFound {
		t.Errorf("/nope: status %s, want 404", resp.Status)
	}
}

func TestMetrics(t *testing.T) {
	resp, body := get(t, "/metrics")
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Errorf("content type %q", ct)
	}
	for _, want := range []string{
		"# TYPE mr_workers gauge\nmr_workers 2\n",
		`mr_job_tasks{job="job-1",kind="map",state="completed"} 3` + "\n",
		`mr_job_tasks{job="job-1",kind="reduce",state="total"} 4` + "\n",
		`mr_job_counter{job="job-1",name="map.input_records"} 12` + "\n",
		`mr_job_counter{job="job-1",name="odd\"name"} 1` + "\n",
		`mr_job_duration_seconds{job="job-1"} 2.5` + "\n",
		`mr_job_duration_seconds{job="job-2"} 90` + "\n",
		`mr_job_backups{job="job-2",state="started"} 3` + "\n",
		`mr_job_backups{job="job-2",state="won"} 1` + "\n",
		`mr_job_map_tasks_local{job="job-2",level="host"} 5` + "\n",
		`mr_job_map_tasks_local{job="job-2",level="zone"} 2` + "\n",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics lack %q:\n%s", want, body)
		}
	}
	if strings.Contains(body, `mr_job_duration_seconds{job="job-3"}`) {
		t.Errorf("metrics give a duration for a job with no submit time:\n%s", body)
	}
}

// A job submitted before the clock was set back has run for 0 s, not less.
func TestDurationClockSetBack(t *testing.T) {
	at := time.Unix(1_800_000_000, 0)
	j := &pb.GetJobStatusResponse{SubmittedAt: timestamppb.New(at)}
	if d, ok := duration(j, at.Add(-time.Second)); d != 0 || !ok {
		t.Errorf("running: duration = %v, %v; want 0, true", d, ok)
	}
	j.FinishedAt = timestamppb.New(at.Add(-time.Second))
	if d, ok := duration(j, at); d != 0 || !ok {
		t.Errorf("finished: duration = %v, %v; want 0, true", d, ok)
	}
}

// The page works offline: its one script is inline, and it loads nothing.
func TestPageIsSelfContained(t *testing.T) {
	_, body := get(t, "/")
	body = strings.ReplaceAll(body, "&lt;script&gt;", "")
	for _, bad := range []string{"http://", "https://", "@import", "<link", "<img", "src="} {
		if strings.Contains(body, bad) {
			t.Errorf("page contains %q", bad)
		}
	}
	if strings.Count(body, "<script>") != 1 || strings.Count(body, "<script") != 1 {
		t.Error("page does not have exactly one inline script")
	}
	if !strings.Contains(body, `<noscript><meta http-equiv="refresh"`) {
		t.Error("page does not refresh without its script")
	}
}

// Timeline is a job's attempts as bars from the submission time to now or
// the finish time, in the job's window proportions.
func TestTimeline(t *testing.T) {
	defer func() { status.Attempts = nil }()
	status.Attempts = map[string][]coordinator.AttemptRange{"job-1": {
		{Kind: pb.TaskKind_TASK_KIND_MAP, Index: 0, Attempt: 0, Worker: "w1",
			Started: at.Add(-2500 * time.Millisecond), Ended: at.Add(-1000 * time.Millisecond), Ok: true},
		{Kind: pb.TaskKind_TASK_KIND_MAP, Index: 1, Attempt: 0, Worker: "w2",
			Started: at.Add(-2000 * time.Millisecond)},
		{Kind: pb.TaskKind_TASK_KIND_REDUCE, Index: 0, Attempt: 0, Worker: "w1",
			Started: at.Add(-1500 * time.Millisecond), Ended: at.Add(-1200 * time.Millisecond)},
	}}
	_, body := get(t, "/")
	for _, want := range []string{
		"task timeline",
		"map 0 #0 w1", "map 1 #0 w2", "reduce 0 #0 w1",
		"trace map", "trace map open", "trace reduce failed",
		`style="left:0.00%;width:60.00%"`,
		`style="left:20.00%;width:80.00%"`,
		`style="left:40.00%;width:12.00%"`,
		">1.5 s<", ">2.0 s<", ">0.3 s<",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("timeline lacks %q", want)
		}
	}
}

// A job's attempts are in /status.json: an attempt still running has no end
// and no outcome, and one with an unknown start has a null start.
func TestStatusJSONAttempts(t *testing.T) {
	defer func() { status.Attempts = nil }()
	status.Attempts = map[string][]coordinator.AttemptRange{"job-1": {
		{Kind: pb.TaskKind_TASK_KIND_MAP, Index: 2, Attempt: 1, Worker: "w1",
			Started: at.Add(-2 * time.Second), Ended: at.Add(-time.Second), Backup: true, Ok: true,
			Outcome: coordinator.OutcomeCompleted},
		{Kind: pb.TaskKind_TASK_KIND_REDUCE, Index: 0, Attempt: 0, Worker: "w2",
			Started: at.Add(-time.Second)},
		{Kind: pb.TaskKind_TASK_KIND_REDUCE, Index: 1, Attempt: 0, Worker: "w3"},
	}}
	_, body := get(t, "/status.json")
	var doc struct {
		Jobs []struct {
			ID       string
			Attempts []struct {
				Kind    string
				Index   uint32
				Attempt uint32
				Worker  string
				Started *float64
				Ended   *float64
				Backup  bool
				Ok      bool
				Outcome *string
			}
		}
	}
	if err := json.Unmarshal([]byte(body), &doc); err != nil {
		t.Fatal(err)
	}
	got := doc.Jobs[0].Attempts
	if len(got) != 3 {
		t.Fatalf("job-1 has %d attempts, want 3", len(got))
	}
	a, b, c := got[0], got[1], got[2]
	start := float64(at.Add(-2*time.Second).UnixNano()) / 1e9
	if a.Kind != "map" || a.Index != 2 || a.Attempt != 1 || a.Worker != "w1" || a.Started == nil || *a.Started != start ||
		a.Ended == nil || *a.Ended != start+1 || !a.Backup || !a.Ok || a.Outcome == nil || *a.Outcome != "completed" {
		t.Errorf("first attempt = %+v", a)
	}
	if b.Kind != "reduce" || b.Worker != "w2" || b.Started == nil || b.Ended != nil || b.Backup || b.Ok || b.Outcome != nil {
		t.Errorf("second attempt = %+v", b)
	}
	if c.Worker != "w3" || c.Started != nil || c.Ended != nil {
		t.Errorf("unknown-start attempt = %+v", c)
	}
	if n := len(doc.Jobs[1].Attempts); n != 0 {
		t.Errorf("job-2 has %d attempts, want none", n)
	}
}

// An attempt with no known start time is served with started null, as the
// Python server does, and does not take the status handler down.
func TestStatusJSONUnknownStart(t *testing.T) {
	defer func() { status.Attempts = nil }()
	status.Attempts = map[string][]coordinator.AttemptRange{"job-1": {
		{Kind: pb.TaskKind_TASK_KIND_MAP, Index: 0, Worker: "w1", Ended: at, Ok: true},
	}}
	resp, body := get(t, "/status.json")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200: %s", resp.StatusCode, body)
	}
	var doc struct {
		Jobs []struct {
			Attempts []map[string]any
		}
	}
	if err := json.Unmarshal([]byte(body), &doc); err != nil {
		t.Fatal(err)
	}
	got := doc.Jobs[0].Attempts
	if len(got) != 1 {
		t.Fatalf("job-1 has %d attempts, want 1", len(got))
	}
	if v, ok := got[0]["started"]; !ok || v != nil {
		t.Errorf("started = %v (present %v), want null", v, ok)
	}
	if got[0]["ended"] == nil {
		t.Error("ended = null, want its time")
	}
}

// The timeline has no bars for a job without attempts, starts at the first
// attempt when it began before the submission, and has a window even when
// the job's times give none.
func TestTimelineWindow(t *testing.T) {
	job := &pb.GetJobStatusResponse{JobId: "j", SubmittedAt: timestamppb.New(at)}
	if bars := timeline(job, at, nil); bars != nil {
		t.Errorf("no attempts: %v, want no bars", bars)
	}
	early := map[string][]coordinator.AttemptRange{"j": {
		{Kind: pb.TaskKind_TASK_KIND_MAP, Worker: "w", Started: at.Add(-time.Second), Ended: at.Add(time.Second), Ok: true},
	}}
	job.FinishedAt = timestamppb.New(at.Add(time.Second))
	bars := timeline(job, at, early)
	if len(bars) != 1 || bars[0].Left != 0 || bars[0].Width != 100 {
		t.Errorf("attempt before the submission: %+v, want one bar over the whole window", bars)
	}
	// No finish time and a status taken before the attempt: one second.
	job.FinishedAt = nil
	open := map[string][]coordinator.AttemptRange{"j": {
		{Kind: pb.TaskKind_TASK_KIND_MAP, Worker: "w", Started: at},
	}}
	bars = timeline(job, at.Add(-time.Hour), open)
	if len(bars) != 1 || bars[0].Trace != "map open" || bars[0].Width != 100 {
		t.Errorf("job with no window: %+v, want one open bar over one second", bars)
	}
}

func TestStatusJSON(t *testing.T) {
	resp, body := get(t, "/status.json")
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("content type %q", ct)
	}
	var doc struct {
		At      float64
		Jobs    []map[string]any
		Workers []map[string]any
		Lost    []map[string]any
	}
	if err := json.Unmarshal([]byte(body), &doc); err != nil {
		t.Fatal(err)
	}
	keys := func(m map[string]any) string {
		var ks []string
		for k := range m {
			ks = append(ks, k)
		}
		slices.Sort(ks)
		return strings.Join(ks, " ")
	}
	// The Python server's test lists the same keys.
	if got, want := keys(doc.Jobs[0]), "attempts backup_attempts backup_wins counters duration_seconds error finished_at id map_completed map_host_local map_total map_zone_local reduce_completed reduce_total state submitted_at"; got != want {
		t.Errorf("job keys\n got %s\nwant %s", got, want)
	}
	if got, want := keys(doc.Workers[0]), "host id last_seen running slots zone"; got != want {
		t.Errorf("worker keys %s, want %s", got, want)
	}
	if got, want := keys(doc.Lost[0]), "at id tasks"; got != want {
		t.Errorf("lost keys %s, want %s", got, want)
	}
	j1, j2, j3 := doc.Jobs[0], doc.Jobs[1], doc.Jobs[2]
	if j1["id"] != "job-1" || j1["state"] != "mapping" || j1["map_completed"] != 3.0 || j1["duration_seconds"] != 2.5 {
		t.Errorf("job-1 = %v", j1)
	}
	if j2["duration_seconds"] != 90.0 || j2["backup_wins"] != 1.0 || j2["map_zone_local"] != 2.0 {
		t.Errorf("job-2 = %v", j2)
	}
	if j3["duration_seconds"] != nil || j3["submitted_at"] != nil {
		t.Errorf("job-3 = %v", j3)
	}
	run := doc.Workers[0]["running"].([]any)[0].(map[string]any)
	if run["job"] != "job-1" || run["task"] != "TASK_KIND_MAP 0" || len(run) != 3 {
		t.Errorf("running %v, want %v", run, m0)
	}
	if got := doc.Lost[0]["tasks"].([]any)[0]; got != "job-1 TASK_KIND_MAP 0" {
		t.Errorf("lost %v, want %v", got, m0)
	}
	if doc.Workers[1]["last_seen"] != nil {
		t.Errorf("a worker never seen has last_seen %v", doc.Workers[1]["last_seen"])
	}
}

// Every state a job can be in has its own badge style (WCAG: a mark as well
// as a color), so a new state cannot go unstyled.
func TestEveryStateHasABadge(t *testing.T) {
	css, err := os.ReadFile("status.html")
	if err != nil {
		t.Fatal(err)
	}
	for n := range pb.JobState_name {
		name := ".state-" + stateName(pb.JobState(n))
		if !regexp.MustCompile(regexp.QuoteMeta(name) + `\b[^{]*\{ color:`).Match(css) {
			t.Errorf("status.html has no color for %s", name)
		}
	}
}
