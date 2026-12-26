// Package restapi serves the coordinator's job API over HTTP with JSON (ADR
// 0030): what proto/openapi.json describes, and the Python coordinator's
// restapi module serves too. A body is the JSON form of the RPC's message,
// and a failure is that of the RPC.
package restapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
)

// Jobs is the part of a coordinator that the API gives access to.
type Jobs interface {
	SubmitJob(context.Context, *pb.SubmitJobRequest) (*pb.SubmitJobResponse, error)
	ListJobs(context.Context, *pb.ListJobsRequest) (*pb.ListJobsResponse, error)
	GetJobStatus(context.Context, *pb.GetJobStatusRequest) (*pb.GetJobStatusResponse, error)
	CancelJob(context.Context, *pb.CancelJobRequest) (*pb.CancelJobResponse, error)
	GetJobAttempts(context.Context, *pb.GetJobAttemptsRequest) (*pb.GetJobAttemptsResponse, error)
}

// maxBody is the largest request body, in bytes: a job file of 1 MiB fits
// however it is escaped.
const maxBody = 8 << 20

// prefix is where the API's paths start.
const prefix = "/api/v1/jobs"

// A failure is an error reply: an HTTP status, the name of a gRPC status
// code, and a message.
type failure struct {
	status        int
	code, message string
}

func (f *failure) Error() string { return f.message }

// Handler serves the API of jobs at /api/.
func Handler(jobs Jobs) http.Handler {
	name, _ := os.Hostname()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		reply, err := serve(jobs, name, w, r)
		if err != nil {
			f := failed(err)
			w.WriteHeader(f.status)
			err = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": f.code, "message": f.message}})
		} else {
			var b []byte
			if b, err = (protojson.MarshalOptions{UseProtoNames: true, EmitDefaultValues: true}).Marshal(reply); err == nil {
				if sub, ok := reply.(*pb.SubmitJobResponse); ok {
					w.Header().Set("Location", prefix+"/"+url.PathEscape(sub.GetJobId()))
					w.WriteHeader(http.StatusCreated)
				}
				_, err = w.Write(append(b, '\n'))
			}
		}
		if err != nil {
			slog.Debug("answering an API request", "err", err)
		}
	})
}

// serve answers a request with a message or an error. name is this host's.
func serve(jobs Jobs, name string, w http.ResponseWriter, r *http.Request) (proto.Message, error) {
	if !local(r.Host, name) {
		return nil, &failure{http.StatusForbidden, "PERMISSION_DENIED", fmt.Sprintf("the Host header names %q: use an address, localhost or this host's name", r.Host)}
	}
	job, action, ok := split(r.URL.EscapedPath())
	if !ok {
		return nil, &failure{http.StatusNotFound, "NOT_FOUND", "no such path; proto/openapi.json lists them"}
	}
	var methods []string
	switch {
	case job == "":
		methods = []string{http.MethodGet, http.MethodPost}
	case action == "cancel":
		methods = []string{http.MethodPost}
	default:
		methods = []string{http.MethodGet}
	}
	if !slices.Contains(methods, r.Method) {
		w.Header().Set("Allow", strings.Join(methods, ", "))
		return nil, &failure{http.StatusMethodNotAllowed, "UNIMPLEMENTED", "use " + strings.Join(methods, " or ")}
	}
	if r.Method == http.MethodPost {
		// A web page may send a form to any address its reader can reach, but
		// not JSON, unless the server allows it. This one never does.
		if t, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || t != "application/json" {
			return nil, &failure{http.StatusUnsupportedMediaType, "INVALID_ARGUMENT", "the Content-Type must be application/json"}
		}
	}
	ctx := r.Context()
	switch {
	case job == "" && r.Method == http.MethodPost:
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
		if tooLarge := new(http.MaxBytesError); errors.As(err, &tooLarge) {
			return nil, &failure{http.StatusRequestEntityTooLarge, "RESOURCE_EXHAUSTED", "the body is over 8 MiB"}
		}
		spec := &pb.JobSpec{}
		if err == nil {
			err = protojson.Unmarshal(body, spec)
		}
		if err != nil {
			return nil, &failure{http.StatusBadRequest, "INVALID_ARGUMENT", err.Error()}
		}
		return jobs.SubmitJob(ctx, &pb.SubmitJobRequest{Job: spec})
	case job == "":
		return jobs.ListJobs(ctx, &pb.ListJobsRequest{})
	case action == "cancel":
		return jobs.CancelJob(ctx, &pb.CancelJobRequest{JobId: job})
	case action == "attempts":
		return jobs.GetJobAttempts(ctx, &pb.GetJobAttemptsRequest{JobId: job})
	}
	return jobs.GetJobStatus(ctx, &pb.GetJobStatusRequest{JobId: job})
}

// split returns the job and the action that an escaped path names, both empty
// for the jobs themselves, and whether it is one of the API's.
func split(path string) (job, action string, ok bool) {
	if path == prefix {
		return "", "", true
	}
	rest, ok := strings.CutPrefix(path, prefix+"/")
	id, action, has := strings.Cut(rest, "/")
	job, err := url.PathUnescape(id)
	return job, action, ok && err == nil && job != "" && (!has || action == "cancel" || action == "attempts")
}

// local reports whether host, a Host header, can only name a server inside
// the cluster's network: an address, a name without a dot, or name, this
// host's own. A page on the web whose own name is made to resolve to the
// coordinator's address (DNS rebinding) sends that name.
func local(host, name string) bool {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.TrimSuffix(host, ".")
	return !strings.Contains(host, ".") || net.ParseIP(host) != nil || strings.EqualFold(host, name)
}

// failed returns the reply for an error of serve's.
func failed(err error) *failure {
	if f := new(failure); errors.As(err, &f) {
		return f
	}
	s := status.Convert(err)
	switch s.Code() {
	case codes.InvalidArgument:
		return &failure{http.StatusBadRequest, "INVALID_ARGUMENT", s.Message()}
	case codes.NotFound:
		return &failure{http.StatusNotFound, "NOT_FOUND", s.Message()}
	case codes.AlreadyExists:
		return &failure{http.StatusConflict, "ALREADY_EXISTS", s.Message()}
	case codes.FailedPrecondition:
		return &failure{http.StatusConflict, "FAILED_PRECONDITION", s.Message()}
	case codes.Unavailable:
		return &failure{http.StatusServiceUnavailable, "UNAVAILABLE", s.Message()}
	}
	return &failure{http.StatusInternalServerError, "INTERNAL", s.Message()}
}
