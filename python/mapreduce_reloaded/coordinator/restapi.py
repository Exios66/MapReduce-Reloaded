"""Serves the coordinator's job API over HTTP with JSON (ADR 0030), as
proto/openapi.json describes, mirroring go/internal/restapi. A body is the
JSON form of the RPC's message, and a failure is that of the RPC."""

import ipaddress
import json
import logging
import socket
from collections.abc import Mapping
from email.message import Message as Headers
from typing import BinaryIO, NamedTuple
from urllib.parse import quote, unquote

import grpc
from google.protobuf import json_format
from google.protobuf.message import Message

from mapreduce_reloaded.coordinator.server import RpcError
from mapreduce_reloaded.gen.mapreduce.v1 import coordinator_pb2, types_pb2

log = logging.getLogger(__name__)

# The largest request body, in bytes, as Go's maxBody: a job file of 1 MiB
# fits however it is escaped.
MAX_BODY = 8 << 20

# Where the API's paths start.
PREFIX = "/api/v1/jobs"

# The HTTP status and the name in the reply of each code an RPC fails with;
# the last three are also the API's own.
STATUS: Mapping[grpc.StatusCode, tuple[int, str]] = {
    code: (status, code.name)
    for code, status in {
        grpc.StatusCode.INVALID_ARGUMENT: 400,
        grpc.StatusCode.NOT_FOUND: 404,
        grpc.StatusCode.ALREADY_EXISTS: 409,
        grpc.StatusCode.FAILED_PRECONDITION: 409,
        grpc.StatusCode.UNAVAILABLE: 503,
        grpc.StatusCode.INTERNAL: 500,
        grpc.StatusCode.PERMISSION_DENIED: 403,
        grpc.StatusCode.UNIMPLEMENTED: 405,
        grpc.StatusCode.RESOURCE_EXHAUSTED: 413,
    }.items()
}


class Reply(NamedTuple):
    """An HTTP reply with a JSON body."""

    status: int
    headers: dict[str, str]
    body: bytes


class _Failure(Exception):
    """An error reply: its code's status, unless it says another."""

    def __init__(self, code: grpc.StatusCode, message: str, status: int = 0, **headers: str):
        super().__init__(message)
        self.status, self.name = STATUS.get(code, STATUS[grpc.StatusCode.INTERNAL])
        self.status = status or self.status
        self.headers = headers


class _Context:
    """Stands in for the RPCs' grpc.ServicerContext."""

    def abort(self, code: grpc.StatusCode, details: str):
        raise RpcError(code, details)


class Api:
    """Answers the API's requests from coordinator, a server.Server."""

    def __init__(self, coordinator):
        self._jobs, self._name = coordinator, socket.gethostname()

    def handle(self, method: str, path: str, headers: Headers, body: BinaryIO) -> Reply:
        """Answers a request for path, which starts with /api/ and has no
        query. body is read only as far as headers' Content-Length says."""
        extra = {}
        try:
            try:
                status, reply = self._serve(method, path, headers, body)
            except RpcError as e:
                raise _Failure(e.code, str(e)) from e
            except _Failure:
                raise
            except Exception as e:
                log.exception("answering an API request")
                raise _Failure(grpc.StatusCode.INTERNAL, str(e) or type(e).__name__) from e
        except _Failure as e:
            status, extra = e.status, e.headers
            text = json.dumps({"error": {"code": e.name, "message": str(e)}})
        else:
            text = json_format.MessageToJson(
                reply,
                preserving_proto_field_name=True,
                always_print_fields_with_no_presence=True,
                indent=None,
            )
            if status == 201:
                extra = {"Location": f"{PREFIX}/{quote(reply.job_id, safe='')}"}
        extra |= {"Content-Type": "application/json", "Cache-Control": "no-store"}
        return Reply(status, extra, f"{text}\n".encode())

    def _serve(
        self, method: str, path: str, headers: Headers, body: BinaryIO
    ) -> tuple[int, Message]:
        host = headers.get("Host", "")
        if not _local(host, self._name):
            raise _Failure(
                grpc.StatusCode.PERMISSION_DENIED,
                f'the Host header names "{host}": use an address, localhost or this host\'s name',
            )
        job, action = _split(path)
        if not job:
            methods = ["GET", "POST"]
        else:
            methods = ["POST"] if action == "cancel" else ["GET"]
        if method not in methods:
            why = "use " + " or ".join(methods)
            raise _Failure(grpc.StatusCode.UNIMPLEMENTED, why, Allow=", ".join(methods))
        # A web page may send a form to any address its reader can reach, but
        # not JSON, unless the server allows it. This one never does.
        if method == "POST" and (
            "Content-Type" not in headers or headers.get_content_type() != "application/json"
        ):
            why = "the Content-Type must be application/json"
            raise _Failure(grpc.StatusCode.INVALID_ARGUMENT, why, 415)
        c, ctx = coordinator_pb2, _Context()
        if not job and method == "POST":
            req = c.SubmitJobRequest(job=_job(headers, body))
            return 201, self._jobs.SubmitJob(req, ctx)
        if not job:
            return 200, self._jobs.ListJobs(c.ListJobsRequest(), ctx)
        if action == "cancel":
            return 200, self._jobs.CancelJob(c.CancelJobRequest(job_id=job), ctx)
        if action == "attempts":
            return 200, self._jobs.GetJobAttempts(c.GetJobAttemptsRequest(job_id=job), ctx)
        return 200, self._jobs.GetJobStatus(c.GetJobStatusRequest(job_id=job), ctx)


def _split(path: str) -> tuple[str, str]:
    """Returns the job and the action that path names, both empty for the jobs
    themselves. Raises _Failure if it is not one of the API's."""
    if path == PREFIX:
        return "", ""
    id, slash, action = path.removeprefix(PREFIX + "/").partition("/")
    known = action in ("cancel", "attempts") if slash else True
    if not path.startswith(PREFIX + "/") or not id or not known:
        why = "no such path; proto/openapi.json lists them"
        raise _Failure(grpc.StatusCode.NOT_FOUND, why)
    return unquote(id), action


def _job(headers: Headers, body: BinaryIO) -> types_pb2.JobSpec:
    """Reads a job from a request's body."""
    bad = grpc.StatusCode.INVALID_ARGUMENT
    length = headers.get("Content-Length", "")
    if not (length.isascii() and length.isdigit()):
        raise _Failure(bad, "the request needs a Content-Length, and a body")
    if int(length) > MAX_BODY:
        raise _Failure(grpc.StatusCode.RESOURCE_EXHAUSTED, "the body is over 8 MiB")
    try:
        return json_format.Parse(body.read(int(length)), types_pb2.JobSpec())
    except (json_format.Error, ValueError, RecursionError) as e:
        raise _Failure(bad, str(e)) from e


def _local(host: str, name: str) -> bool:
    """Reports whether host, a Host header, can only name a server inside the
    cluster's network: an address, a name without a dot, or name, this host's
    own. A page on the web whose own name is made to resolve to the
    coordinator's address (DNS rebinding) sends that name."""
    if not host.endswith("]"):
        host = host.rpartition(":")[0] or host
    host = host.removesuffix(".")
    if "." not in host or host.lower() == name.lower():
        return True
    try:
        ipaddress.ip_address(host.strip("[]"))
        return True
    except ValueError:
        return False
