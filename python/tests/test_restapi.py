"""Tests for the coordinator's HTTP job API (ADR 0030), ported from
go/internal/restapi/restapi_test.go, and for the client that calls it."""

import http.client
import json
import socket
import threading
import time
from pathlib import Path

import grpc
import pytest
from google.protobuf.descriptor import FieldDescriptor
from test_coordinator_server import CTX, MAP, Coordinator, outputs

from mapreduce_reloaded import client as api_client
from mapreduce_reloaded.client import ApiError, Client, JobError
from mapreduce_reloaded.coordinator import restapi, statusweb
from mapreduce_reloaded.coordinator.server import Config, RpcError, Server
from mapreduce_reloaded.gen.mapreduce.v1 import coordinator_pb2, types_pb2

SPEC = json.loads((Path(__file__).parents[2] / "proto/openapi.json").read_text())
JOBS = "/api/v1/jobs"


class Http:
    """Calls the API of coordinator over HTTP."""

    def __init__(self, coordinator):
        self.srv = statusweb.serve(
            ("127.0.0.1", 0), getattr(coordinator, "status", None), restapi.Api(coordinator)
        )
        self.port = self.srv.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}"

    def __call__(self, method, path, body=None, **headers):
        """Returns the reply's status, its JSON body and its headers. An
        underscore in a header's name stands for a dash."""
        if method != "GET":
            headers = {"Content_Type": "application/json"} | headers
        headers = {k.replace("_", "-"): v for k, v in headers.items() if v is not None}
        c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            c.request(method, path, body, headers)
            r = c.getresponse()
            assert r.headers["Content-Type"] == "application/json"
            return r.status, json.loads(r.read()), r.headers
        finally:
            c.close()

    def close(self):
        self.srv.shutdown()
        self.srv.server_close()


@pytest.fixture
def serve():
    """Returns a function that serves a coordinator's API."""
    started = []

    def start(coordinator=None):
        started.append(Http(coordinator or Server()))
        return started[-1]

    yield start
    for h in started:
        h.close()


@pytest.fixture
def spec(tmp_path):
    """Returns a function that makes a job over a small input."""
    n = 0
    (tmp_path / "in.txt").write_bytes(b"a b\n")

    def make(**change):
        nonlocal n
        n += 1
        job = {
            "program": "wordcount",
            "inputs": [str(tmp_path / "in.txt")],
            "output": str(tmp_path / f"out-{n}"),
            "num_reduce_tasks": 1,
            "priority": 3,
            "split_size_bytes": "64",
        }
        return json.dumps(job | change)

    return make


def test_jobs(serve, spec):
    s = Server()
    call = serve(s)
    assert call("GET", JOBS)[:2] == (200, {"jobs": []})
    job = spec()
    code, body, headers = call("POST", JOBS, job)
    assert (code, body, headers["Location"]) == (201, {"job_id": "job-1"}, f"{JOBS}/job-1")
    code, st, _ = call("GET", f"{JOBS}/job-1")
    assert (code, st["state"], st["map_tasks_total"]) == (200, "JOB_STATE_PENDING", 1)
    assert st["map_tasks_completed"] == 0 and "finished_at" not in st
    (one,) = call("GET", JOBS)[1]["jobs"]
    assert (one["priority"], one["status"]["job_id"]) == (3, "job-1")

    c = Coordinator(s)
    w = c.register()
    req = coordinator_pb2.ReportTaskRequest(
        worker_id=w,
        attempt=c.next(w),
        log="said\n",
        failure=coordinator_pb2.TaskFailure(message="boom"),
    )
    s.ReportTask(req, CTX)
    code, body, _ = call("GET", f"{JOBS}/job-1/attempts")
    (a,) = body["attempts"]
    assert (code, a["kind"], a["log"], a["error"]) == (200, "TASK_KIND_MAP", "said\n", "boom")
    assert a["backup"] is False

    code, body, _ = call("POST", JOBS, job)
    assert (code, body["error"]["code"]) == (409, "ALREADY_EXISTS")
    for _ in range(2):
        code, body, _ = call("POST", f"{JOBS}/job-1/cancel")
        assert (code, body["status"]["state"]) == (200, "JOB_STATE_CANCELLED")


BAD = "INVALID_ARGUMENT"


@pytest.mark.parametrize(
    "method, path, body, headers, code, name, message",
    [
        ("GET", f"{JOBS}/job-9", None, {}, 404, "NOT_FOUND", 'unknown job "job-9"'),
        ("GET", f"{JOBS}/a%2Fb/attempts", None, {}, 404, "NOT_FOUND", 'unknown job "a/b"'),
        ("POST", f"{JOBS}/job-9/cancel", None, {}, 404, "NOT_FOUND", 'unknown job "job-9"'),
        ("GET", "/api/v1/nope", None, {}, 404, "NOT_FOUND", "no such path"),
        ("GET", f"{JOBS}/", None, {}, 404, "NOT_FOUND", "no such path"),
        ("GET", f"{JOBS}/job-9/logs", None, {}, 404, "NOT_FOUND", "no such path"),
        ("DELETE", f"{JOBS}/job-9", None, {}, 405, "UNIMPLEMENTED", "use GET"),
        ("PUT", JOBS, None, {}, 405, "UNIMPLEMENTED", "use GET or POST"),
        ("OPTIONS", JOBS, None, {}, 405, "UNIMPLEMENTED", "use GET or POST"),
        ("GET", f"{JOBS}/job-9/cancel", None, {}, 405, "UNIMPLEMENTED", "use POST"),
        ("POST", JOBS, "{", {}, 400, BAD, ""),
        ("POST", JOBS, None, {}, 400, BAD, ""),
        ("POST", JOBS, b"\xff", {}, 400, BAD, ""),
        ("POST", JOBS, "[" * 100_000, {}, 400, BAD, ""),
        ("POST", JOBS, '{"progam": "x"}', {}, 400, BAD, "progam"),
        ("POST", JOBS, '{"program": "nope"}', {}, 400, BAD, 'unknown program "nope"'),
        ("POST", JOBS, "{}", {"Content_Type": "text/plain"}, 415, BAD, "application/json"),
        ("POST", f"{JOBS}/x/cancel", None, {"Content_Type": None}, 415, BAD, "application/json"),
        ("POST", JOBS, "{}", {"Content_Type": "application/json; charset=utf-8"}, 400, BAD, ""),
        ("POST", JOBS, iter([b"{}"]), {}, 400, BAD, "Content-Length"),
        ("POST", JOBS, None, {"Content_Length": "x"}, 400, BAD, "Content-Length"),
        ("POST", JOBS, None, {"Content_Length": "9000000"}, 413, "RESOURCE_EXHAUSTED", "8 MiB"),
        ("GET", JOBS, None, {"Host": "evil.example"}, 403, "PERMISSION_DENIED", "evil.example"),
        ("POST", JOBS, "{}", {"Host": "evil.example:1"}, 403, "PERMISSION_DENIED", "evil.example"),
    ],
)
def test_errors(serve, method, path, body, headers, code, name, message):
    got, reply, replied = serve()(method, path, body, **headers)
    assert (got, reply["error"]["code"]) == (code, name)
    assert message in reply["error"]["message"]
    if code == 405:
        assert replied["Allow"].replace(", ", " or ") in message


def test_head(serve):
    """A reply to HEAD is refused like the others, but has no body."""
    with socket.create_connection(("127.0.0.1", serve().port), 10) as s:
        s.sendall(f"HEAD {JOBS} HTTP/1.0\r\nHost: localhost\r\n\r\n".encode())
        head, _, body = s.makefile("rb").read().partition(b"\r\n\r\n")
    assert b" 405 " in head.splitlines()[0] and b"Allow: GET, POST" in head
    assert body == b""


@pytest.mark.parametrize(
    "host", ["localhost:1", "coordinator:8080", "[::1]:1", "10.0.0.7", "", socket.gethostname()]
)
def test_local_hosts(serve, host):
    assert serve()("GET", JOBS, Host=host)[0] == 200


class Broken:
    """A coordinator whose log refuses records, and that fails in other ways."""

    def ListJobs(self, request, context):
        context.abort(grpc.StatusCode.UNAVAILABLE, "disk full")

    def GetJobStatus(self, request, context):
        raise KeyError("oops")


def test_coordinator_errors(serve):
    call = serve(Broken())
    unavailable = {"code": "UNAVAILABLE", "message": "disk full"}
    assert call("GET", JOBS)[:2] == (503, {"error": unavailable})
    code, body, _ = call("GET", f"{JOBS}/x")
    assert (code, body["error"]["code"]) == (500, "INTERNAL")


def test_api_is_off_by_default():
    srv = statusweb.serve(("127.0.0.1", 0), Server().status)
    try:
        for method, code in [("GET", 404), ("POST", 501)]:
            c = http.client.HTTPConnection("127.0.0.1", srv.server_address[1], timeout=10)
            c.request(method, JOBS)
            assert c.getresponse().status == code
            c.close()
    finally:
        srv.shutdown()
        srv.server_close()


def test_openapi_paths(serve, spec):
    """Every path and method proto/openapi.json documents is served, with the
    status it documents, and no other method is. The Go coordinator's test
    checks the same."""
    call = serve()
    call("POST", JOBS, spec())
    assert len(SPEC["paths"]) == 4
    for path, ops in SPEC["paths"].items():
        for method in ("GET", "POST", "PUT", "PATCH", "DELETE"):
            code = call(method, path.replace("{job_id}", "job-1"), spec())[0]
            op = ops.get(method.lower())
            if op is None:
                assert code == 405, (method, path)
            else:
                assert code < 300 and str(code) in op["responses"], (method, path)


T = FieldDescriptor
SCALARS = {
    T.TYPE_STRING: "string",
    T.TYPE_BOOL: "boolean",
    T.TYPE_UINT32: "integer",
    T.TYPE_INT32: "integer",
    T.TYPE_INT64: "string",
    T.TYPE_UINT64: "string",
}


def test_openapi_schemas():
    """The schemas have the messages' fields, with the types of their JSON."""
    schemas = dict(SPEC["components"]["schemas"])
    error = schemas.pop("Error")["properties"]["error"]["properties"]["code"]["enum"]
    assert set(error) == {name for _, name in restapi.STATUS.values()}
    seen = set()

    def kind(schema, field):
        """Checks that schema is that of one value of field."""
        if field.type == T.TYPE_MESSAGE and field.message_type.name == "Timestamp":
            assert schema == {"type": "string", "format": "date-time"}
        elif field.type in (T.TYPE_MESSAGE, T.TYPE_ENUM):
            t = field.message_type or field.enum_type
            assert schema["$ref"] == f"#/components/schemas/{t.name}"
            check(t)
        else:
            assert schema["type"] == SCALARS[field.type]

    def check(t):
        if t.name in seen:
            return
        seen.add(t.name)
        if hasattr(t, "values_by_number"):
            assert schemas[t.name]["enum"] == [v.name for v in t.values]
            return
        props = schemas[t.name]["properties"]
        assert list(props) == [f.name for f in t.fields], t.name
        for f in t.fields:
            p = {k: v for k, v in props[f.name].items() if k != "description"}
            p = p["allOf"][0] if "allOf" in p else p
            if f.message_type and f.message_type.GetOptions().map_entry:
                assert p["type"] == "object"
                kind(p["additionalProperties"], f.message_type.fields_by_name["value"])
            elif f.is_repeated:
                assert p["type"] == "array"
                kind(p["items"], f)
            else:
                kind(p, f)

    for m in (
        types_pb2.JobSpec,
        coordinator_pb2.SubmitJobResponse,
        coordinator_pb2.ListJobsResponse,
        coordinator_pb2.GetJobStatusResponse,
        coordinator_pb2.CancelJobResponse,
        coordinator_pb2.GetJobAttemptsResponse,
    ):
        check(m.DESCRIPTOR)
    assert seen == set(schemas)


def test_client(serve, tmp_path):
    """The client submits a program or a job file, follows the job, and
    cancels it."""
    s = Server(Config())
    c = Client(serve(s).url + "/")
    assert c.jobs() == []
    (tmp_path / "in.txt").write_bytes(b"a b\n")
    source = "from mapreduce_reloaded.examples.wordcount import program\n"
    (tmp_path / "count.py").write_text(source)
    first = c.submit(
        "wordcount",
        [tmp_path / "in.txt"],
        tmp_path / "out",
        num_reduce_tasks=1,
        params={"a": "b"},
        priority=2,
    )
    second = c.submit(tmp_path / "count.py", tmp_path / "in.txt", tmp_path / "out 2")
    one, two = (s._jobs[j].spec for j in (first, second))
    assert (one.program, dict(one.params), one.use_combiner) == ("wordcount", {"a": "b"}, True)
    assert list(one.inputs) == [f"file://{tmp_path}/in.txt"]
    assert (two.program, two.python_source, two.program_source) == ("count.py", source, "")
    assert two.output == f"file://{tmp_path}/out%202"
    assert [(j.status.job_id, j.priority) for j in c.jobs()] == [(first, 2), (second, 0)]
    assert c.status(second).state == coordinator_pb2.JOB_STATE_PENDING

    rpc = Coordinator(s)
    w = rpc.register()
    rpc.succeed(w, rpc.next(w), outputs(0, 1), {"n": 2**40})
    rpc.succeed(w, rpc.next(w))
    st = c.wait(first, poll=0.01)
    assert st.state == coordinator_pb2.JOB_STATE_SUCCEEDED and st.counters.values["n"] == 2**40 + 1
    assert [a.kind for a in c.attempts(first)][0] == MAP

    assert c.cancel(second).state == coordinator_pb2.JOB_STATE_CANCELLED
    with pytest.raises(JobError, match=f"{second} was cancelled") as e:
        c.wait(second)
    assert e.value.status.job_id == second
    with pytest.raises(ApiError, match="has already ended") as e:
        c.cancel(first)
    assert (e.value.code, e.value.status) == ("FAILED_PRECONDITION", 409)
    s3 = "s3://bucket/x"
    with pytest.raises(ApiError):
        c.submit("nope", [s3], s3)


def test_client_submits_go_job_files(serve, tmp_path, monkeypatch):
    sent = []
    monkeypatch.setattr(
        Server,
        "SubmitJob",
        lambda self, req, ctx: (
            sent.append(req.job) or coordinator_pb2.SubmitJobResponse(job_id="job-1")
        ),
    )
    (tmp_path / "a.go").write_text("package job\n")
    c = Client(serve().url)
    c.submit(str(tmp_path / "a.go"), ["s3://in/*"], "s3://out/x", max_skipped_records=0)
    (job,) = sent
    assert (job.program, job.program_source, job.python_source) == ("a.go", "package job\n", "")
    assert (list(job.inputs), job.output) == (["s3://in/*"], "s3://out/x")
    assert job.HasField("max_skipped_records")


def test_client_waits_for_the_coordinator(serve, monkeypatch):
    """wait goes on while the coordinator is away, until its timeout; other
    calls and other errors do not."""
    c = Client("http://127.0.0.1:1")
    with pytest.raises(OSError):
        c.status("job-1")
    began = time.monotonic()
    with pytest.raises(TimeoutError, match="job-1"):
        c.wait("job-1", timeout=0.05, poll=5)
    assert time.monotonic() - began < 2

    replies = [
        ApiError(503, "UNAVAILABLE", "disk full"),
        ConnectionResetError(),
        coordinator_pb2.GetJobStatusResponse(job_id="job-1", state="JOB_STATE_REDUCING"),
        coordinator_pb2.GetJobStatusResponse(job_id="job-1", state="JOB_STATE_FAILED", error="no"),
    ]

    def status(self, job):
        r = replies.pop(0)
        if isinstance(r, Exception):
            raise r
        return r

    monkeypatch.setattr(api_client.Client, "status", status)
    with pytest.raises(JobError, match="job-1 failed: no"):
        c.wait("job-1", poll=0.001)
    replies.append(ApiError(404, "NOT_FOUND", "unknown job"))
    with pytest.raises(ApiError, match="unknown job"):
        c.wait("job-1", poll=0.001)


def test_client_with_another_server(serve):
    """A reply that is not the API's is an ApiError too."""
    srv = statusweb.serve(("127.0.0.1", 0), Server().status)  # without the API
    try:
        with pytest.raises(ApiError, match="404") as e:
            Client(f"http://127.0.0.1:{srv.server_address[1]}").jobs()
        assert (e.value.code, e.value.status) == ("UNKNOWN", 404)
    finally:
        srv.shutdown()
        srv.server_close()


@pytest.fixture
def answer():
    """Returns a function that serves one reply, given as bytes, and returns
    its server's URL."""
    socks, threads = [], []

    def start(reply):
        def run():
            conn, _ = sock.accept()
            with conn:
                conn.recv(1 << 16)
                conn.sendall(reply)

        sock = socket.create_server(("127.0.0.1", 0))
        socks.append(sock)
        threads.append(threading.Thread(target=run))
        threads[-1].start()
        return f"http://127.0.0.1:{sock.getsockname()[1]}"

    yield start
    for t in threads:
        t.join(10)
    for s in socks:
        s.close()


@pytest.mark.parametrize("body", [b"<html>", b"\xff", b'{"no": "job_id"'])
def test_client_with_a_reply_that_is_not_json(answer, body):
    """Neither is a page that some other server sends with status 200."""
    url = answer(b"HTTP/1.0 200 OK\r\n\r\n" + body)
    with pytest.raises(ApiError, match="is this a coordinator's API") as e:
        Client(url).status("job-1")
    assert (e.value.code, e.value.status) == ("UNKNOWN", 200)


@pytest.mark.parametrize(
    "reply",
    [
        b"HTTP/1.0 200 OK\r\nContent-Length: 9\r\n\r\n{}",
        b"HTTP/1.0 503 Unavailable\r\nContent-Length: 50\r\n\r\n{",
        b"nonsense\r\n\r\n",
    ],
)
def test_client_with_a_reply_cut_short(answer, reply):
    """A coordinator that dies as it replies is one that cannot be reached, so
    that wait goes on."""
    with pytest.raises(OSError):
        Client(answer(reply)).status("job-1")


def test_rpc_errors_have_a_status():
    """Every error the coordinator's RPCs raise has its own HTTP status."""
    for code in ("INVALID_ARGUMENT", "NOT_FOUND", "ALREADY_EXISTS", "FAILED_PRECONDITION"):
        assert restapi.STATUS[RpcError(grpc.StatusCode[code], "").code][1] == code
