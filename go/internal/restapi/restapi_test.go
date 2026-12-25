package restapi_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	_ "github.com/exios66/mapreduce-reloaded/go/examples/wordcount"
	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
	"github.com/exios66/mapreduce-reloaded/go/internal/coordinator"
	"github.com/exios66/mapreduce-reloaded/go/internal/restapi"
)

// reply is what a request got: its status, headers and JSON body.
type reply struct {
	code   int
	header http.Header
	body   map[string]any
	raw    string
}

// field returns the value at a dotted path in the body, as text.
func (r reply) field(path string) string {
	var v any = r.body
	for _, name := range strings.Split(path, ".") {
		switch t := v.(type) {
		case map[string]any:
			v = t[name]
		case []any:
			v = t[int(name[0]-'0')]
		}
	}
	return fmt.Sprint(v)
}

// call sends a request to h, by default with a JSON content type and a Host
// that is an address; the header Host changes that.
func call(t *testing.T, h http.Handler, method, path, body string, header ...string) reply {
	t.Helper()
	req := httptest.NewRequest(method, "http://127.0.0.1:18780"+path, strings.NewReader(body))
	if method != http.MethodGet {
		req.Header.Set("Content-Type", "application/json")
	}
	for i := 0; i < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
		if header[i] == "Host" {
			req.Host = header[i+1]
		}
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	r := reply{code: w.Code, header: w.Header(), raw: w.Body.String()}
	if ct := w.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("%s %s: content type %q", method, path, ct)
	}
	if err := json.Unmarshal(w.Body.Bytes(), &r.body); err != nil {
		t.Fatalf("%s %s: %v in %q", method, path, err, r.raw)
	}
	return r
}

// spec is a job over a small input, as JSON.
func spec(t *testing.T, output string) string {
	t.Helper()
	in := filepath.Join(t.TempDir(), "in.txt")
	if err := os.WriteFile(in, []byte("a b\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf(`{"program": "wordcount", "inputs": [%q], "output": %q, "num_reduce_tasks": 1, "priority": 3, "split_size_bytes": "64"}`, in, output)
}

func TestJobs(t *testing.T) {
	srv := coordinator.NewServer(coordinator.Config{})
	h := restapi.Handler(srv)
	if r := call(t, h, "GET", "/api/v1/jobs", ""); r.code != 200 || r.field("jobs") != "[]" {
		t.Errorf("no jobs: %d %s", r.code, r.raw)
	}
	out := t.TempDir()
	job := spec(t, out)
	r := call(t, h, "POST", "/api/v1/jobs", job)
	if r.code != 201 || r.field("job_id") != "job-1" || r.header.Get("Location") != "/api/v1/jobs/job-1" {
		t.Fatalf("submit: %d %v %s", r.code, r.header, r.raw)
	}
	r = call(t, h, "GET", "/api/v1/jobs/job-1", "")
	if r.code != 200 || r.field("state") != "JOB_STATE_PENDING" || r.field("map_tasks_total") != "1" || r.field("map_tasks_completed") != "0" || r.field("finished_at") != "<nil>" {
		t.Errorf("status: %d %s", r.code, r.raw)
	}
	if r = call(t, h, "GET", "/api/v1/jobs", ""); r.field("jobs.0.priority") != "3" || r.field("jobs.0.status.job_id") != "job-1" {
		t.Errorf("list: %d %s", r.code, r.raw)
	}

	ctx := context.Background()
	reg, _ := srv.RegisterWorker(ctx, &pb.RegisterWorkerRequest{Worker: &pb.WorkerInfo{}})
	task, _ := srv.RequestTask(ctx, &pb.RequestTaskRequest{WorkerId: reg.GetWorkerId()})
	if _, err := srv.ReportTask(ctx, &pb.ReportTaskRequest{
		WorkerId: reg.GetWorkerId(), Attempt: task.GetMapTask().GetAttempt(), Log: "said\n",
		Outcome: &pb.ReportTaskRequest_Failure{Failure: &pb.TaskFailure{Message: "boom"}},
	}); err != nil {
		t.Fatal(err)
	}
	r = call(t, h, "GET", "/api/v1/jobs/job-1/attempts", "")
	if r.code != 200 || r.field("attempts.0.kind") != "TASK_KIND_MAP" || r.field("attempts.0.log") != "said\n" || r.field("attempts.0.error") != "boom" || r.field("attempts.0.backup") != "false" {
		t.Errorf("attempts: %d %s", r.code, r.raw)
	}

	if r = call(t, h, "POST", "/api/v1/jobs", job); r.code != 409 || r.field("error.code") != "ALREADY_EXISTS" {
		t.Errorf("same output: %d %s", r.code, r.raw)
	}
	for range 2 {
		if r = call(t, h, "POST", "/api/v1/jobs/job-1/cancel", ""); r.code != 200 || r.field("status.state") != "JOB_STATE_CANCELLED" {
			t.Errorf("cancel: %d %s", r.code, r.raw)
		}
	}
}

func TestErrors(t *testing.T) {
	h := restapi.Handler(coordinator.NewServer(coordinator.Config{}))
	for _, tc := range []struct {
		method, path, body string
		header             []string
		code               int
		name, message      string
	}{
		{"GET", "/api/v1/jobs/job-9", "", nil, 404, "NOT_FOUND", `unknown job "job-9"`},
		{"GET", "/api/v1/jobs/a%2Fb/attempts", "", nil, 404, "NOT_FOUND", `unknown job "a/b"`},
		{"POST", "/api/v1/jobs/job-9/cancel", "", nil, 404, "NOT_FOUND", `unknown job "job-9"`},
		{"GET", "/api/v1/nope", "", nil, 404, "NOT_FOUND", "no such path"},
		{"GET", "/api/v1/jobs/", "", nil, 404, "NOT_FOUND", "no such path"},
		{"GET", "/api/v1/jobs/job-9/logs", "", nil, 404, "NOT_FOUND", "no such path"},
		{"DELETE", "/api/v1/jobs/job-9", "", nil, 405, "UNIMPLEMENTED", "use GET"},
		{"PUT", "/api/v1/jobs", "", nil, 405, "UNIMPLEMENTED", "use GET or POST"},
		{"OPTIONS", "/api/v1/jobs", "", nil, 405, "UNIMPLEMENTED", "use GET or POST"},
		{"GET", "/api/v1/jobs/job-9/cancel", "", nil, 405, "UNIMPLEMENTED", "use POST"},
		{"POST", "/api/v1/jobs", "{", nil, 400, "INVALID_ARGUMENT", ""},
		{"POST", "/api/v1/jobs", "", nil, 400, "INVALID_ARGUMENT", ""},
		{"POST", "/api/v1/jobs", `{"progam": "x"}`, nil, 400, "INVALID_ARGUMENT", "progam"},
		{"POST", "/api/v1/jobs", `{"program": "nope"}`, nil, 400, "INVALID_ARGUMENT", `unknown program "nope"`},
		{"POST", "/api/v1/jobs", "{}", []string{"Content-Type", "text/plain"}, 415, "INVALID_ARGUMENT", "application/json"},
		{"POST", "/api/v1/jobs/job-9/cancel", "", []string{"Content-Type", ""}, 415, "INVALID_ARGUMENT", "application/json"},
		{"POST", "/api/v1/jobs", "{}", []string{"Content-Type", "application/json; charset=utf-8"}, 400, "INVALID_ARGUMENT", ""},
		{"POST", "/api/v1/jobs", `{"program": "` + strings.Repeat("x", 8<<20) + `"}`, nil, 413, "RESOURCE_EXHAUSTED", "8 MiB"},
		{"GET", "/api/v1/jobs", "", []string{"Host", "evil.example"}, 403, "PERMISSION_DENIED", "evil.example"},
		{"POST", "/api/v1/jobs", "{}", []string{"Host", "evil.example:18780"}, 403, "PERMISSION_DENIED", "evil.example"},
	} {
		r := call(t, h, tc.method, tc.path, tc.body, tc.header...)
		if r.code != tc.code || r.field("error.code") != tc.name || !strings.Contains(r.field("error.message"), tc.message) {
			t.Errorf("%s %s %.40s %v: %d %.200s; want %d %s with %q", tc.method, tc.path, tc.body, tc.header, r.code, r.raw, tc.code, tc.name, tc.message)
		}
		if tc.code == 405 && !strings.Contains(tc.message, r.header.Get("Allow")[:3]) {
			t.Errorf("%s %s: Allow %q", tc.method, tc.path, r.header.Get("Allow"))
		}
	}
	name, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	for _, host := range []string{"localhost:18780", "coordinator:8080", "[::1]:18780", "10.0.0.7", name} {
		if r := call(t, h, "GET", "/api/v1/jobs", "", "Host", host); r.code != 200 {
			t.Errorf("Host %s: %d %s", host, r.code, r.raw)
		}
	}
}

// broken is a coordinator whose log refuses records, and that panics or
// fails in other ways when asked for them.
type broken struct {
	pb.UnimplementedCoordinatorServiceServer
}

func (broken) ListJobs(context.Context, *pb.ListJobsRequest) (*pb.ListJobsResponse, error) {
	return nil, status.Error(codes.Unavailable, "disk full")
}

func (broken) GetJobStatus(context.Context, *pb.GetJobStatusRequest) (*pb.GetJobStatusResponse, error) {
	return nil, io.ErrUnexpectedEOF
}

func TestCoordinatorErrors(t *testing.T) {
	h := restapi.Handler(broken{})
	if r := call(t, h, "GET", "/api/v1/jobs", ""); r.code != 503 || r.field("error.code") != "UNAVAILABLE" || r.field("error.message") != "disk full" {
		t.Errorf("unavailable: %d %s", r.code, r.raw)
	}
	if r := call(t, h, "GET", "/api/v1/jobs/x", ""); r.code != 500 || r.field("error.code") != "INTERNAL" {
		t.Errorf("another error: %d %s", r.code, r.raw)
	}
}

// Every path and method proto/openapi.json documents is served, with the
// status it documents, and no other method is. The Python coordinator's test
// checks the same, and that the schemas are the messages'.
func TestOpenAPI(t *testing.T) {
	b, err := os.ReadFile("../../../proto/openapi.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Paths map[string]map[string]json.RawMessage
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	srv := coordinator.NewServer(coordinator.Config{})
	h := restapi.Handler(srv)
	if _, err := srv.SubmitJob(context.Background(), &pb.SubmitJobRequest{Job: &pb.JobSpec{
		Program: "wordcount", Inputs: []string{"restapi.go"}, Output: t.TempDir(), NumReduceTasks: 1,
	}}); err != nil {
		t.Fatal(err)
	}
	for path, ops := range doc.Paths {
		url := regexp.MustCompile(`\{\w+\}`).ReplaceAllString(path, "job-1")
		for _, method := range []string{"GET", "POST", "PUT", "PATCH", "DELETE"} {
			var op struct{ Responses map[string]any }
			if raw, ok := ops[strings.ToLower(method)]; ok {
				if err := json.Unmarshal(raw, &op); err != nil {
					t.Fatal(err)
				}
			}
			body := "{}"
			if method == "POST" {
				body = spec(t, t.TempDir())
			}
			r := call(t, h, method, url, body)
			if op.Responses == nil && r.code != 405 {
				t.Errorf("%s %s is served but not documented", method, path)
			}
			if op.Responses != nil && (r.code >= 300 || op.Responses[fmt.Sprint(r.code)] == nil) {
				t.Errorf("%s %s: %d %s; documented are %v", method, path, r.code, r.raw, op.Responses)
			}
		}
	}
	if len(doc.Paths) != 4 {
		t.Errorf("%d paths documented", len(doc.Paths))
	}
}
