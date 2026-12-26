"""A client of the cluster's job API (ADR 0030), of either coordinator, that
needs no gRPC:

    from mapreduce_reloaded.client import Client

    jobs = Client("http://127.0.0.1:18780")
    job = jobs.submit("count.py", ["/data/books/*.txt"], "/data/out", priority=1)
    print(jobs.wait(job).counters.values)

Results are the messages of proto/mapreduce/v1. The coordinator serves the
API when it is started with -api.
"""

import http.client
import json
import os
import time
import urllib.error
import urllib.request
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import TypeVar
from urllib.parse import quote

from google.protobuf import json_format
from google.protobuf.message import Message

from mapreduce_reloaded.gen.mapreduce.v1 import coordinator_pb2, types_pb2
from mapreduce_reloaded.wire import uri

_M = TypeVar("_M", bound=Message)
_StrPath = str | os.PathLike[str]

# The field of JobSpec that takes a job file, by the end of its name.
_SOURCES = {".go": "program_source", ".py": "python_source"}

_NOT_THE_API = "{}: is this a coordinator's API?"


class ApiError(Exception):
    """The coordinator refused a request. code is the name of a gRPC status
    code, such as NOT_FOUND, or UNKNOWN if the reply was not the API's, and
    status is the HTTP status."""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status, self.code = status, code


class JobError(Exception):
    """A job failed or was cancelled. status is its last status."""

    def __init__(self, status: coordinator_pb2.GetJobStatusResponse):
        cancelled = status.state == coordinator_pb2.JOB_STATE_CANCELLED
        end = "was cancelled" if cancelled else f"failed: {status.error}"
        super().__init__(f"job {status.job_id} {end}")
        self.status = status


class Client:
    """Calls the API at url. Each call waits at most timeout seconds for the
    network, and raises ApiError if the coordinator refuses it, or OSError if
    it cannot be reached."""

    def __init__(self, url: str = "http://127.0.0.1:18780", timeout: float = 30.0):
        self._url, self._timeout = url.rstrip("/") + "/api/v1/jobs", timeout

    def submit(
        self,
        program: _StrPath,
        inputs: _StrPath | Iterable[_StrPath],
        output: _StrPath,
        *,
        params: Mapping[str, str] | None = None,
        use_combiner: bool = True,
        **options,
    ) -> str:
        """Submits a job and returns its ID. program is the name of a built-in
        program, or a path ending in .go or .py to a job file, which this
        reads. The inputs, files or patterns, and the output are paths or URIs
        as the cluster's machines see them. options are other fields of
        JobSpec, such as num_reduce_tasks and priority. Raises OSError if it
        cannot read the job file, and ValueError for an unknown field."""
        name = os.fspath(program)
        spec = types_pb2.JobSpec(
            program=name,
            inputs=[_uri(p) for p in _several(inputs)],
            output=_uri(output),
            params=params,
            use_combiner=use_combiner,
            **options,
        )
        if source := _SOURCES.get(os.path.splitext(name)[1]):
            spec.program = os.path.basename(name)
            setattr(spec, source, Path(name).read_text(encoding="utf-8"))
        body = json_format.MessageToJson(spec, preserving_proto_field_name=True).encode()
        return self._call("", coordinator_pb2.SubmitJobResponse(), body).job_id

    def jobs(self) -> list[coordinator_pb2.JobSummary]:
        """Returns the jobs the coordinator knows, oldest first."""
        return list(self._call("", coordinator_pb2.ListJobsResponse()).jobs)

    def status(self, job: str) -> coordinator_pb2.GetJobStatusResponse:
        """Returns a job's state, progress and counters."""
        return self._call(_path(job), coordinator_pb2.GetJobStatusResponse())

    def attempts(self, job: str) -> list[coordinator_pb2.JobAttempt]:
        """Returns a job's task attempts, in the order they started, with the
        errors and the last lines that the user code of each logged."""
        path = _path(job) + "/attempts"
        return list(self._call(path, coordinator_pb2.GetJobAttemptsResponse()).attempts)

    def cancel(self, job: str) -> coordinator_pb2.GetJobStatusResponse:
        """Stops a job, and returns its status. Cancelling it again changes
        nothing; a job that succeeded or failed cannot be cancelled."""
        return self._call(_path(job) + "/cancel", coordinator_pb2.CancelJobResponse(), b"{}").status

    def wait(
        self, job: str, timeout: float | None = None, poll: float = 0.5
    ) -> coordinator_pb2.GetJobStatusResponse:
        """Waits until a job has succeeded, asking every poll seconds, and
        returns its status. It waits too while the coordinator cannot be
        reached: one with a log resumes its jobs when it restarts (ADR 0007).
        Raises JobError if the job fails or is cancelled, and TimeoutError
        after timeout seconds, once a call then in progress has ended."""
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            try:
                st = self.status(job)
            except ApiError as e:
                if e.code != "UNAVAILABLE":
                    raise
            except OSError:
                pass
            else:
                if st.state == coordinator_pb2.JOB_STATE_SUCCEEDED:
                    return st
                if st.state in (
                    coordinator_pb2.JOB_STATE_FAILED,
                    coordinator_pb2.JOB_STATE_CANCELLED,
                ):
                    raise JobError(st)
            if deadline is None:
                time.sleep(poll)
            elif (left := deadline - time.monotonic()) > 0:
                time.sleep(min(poll, left))
            else:
                raise TimeoutError(f"job {job} has not ended after {timeout} s")

    def _call(self, path: str, reply: _M, body: bytes | None = None) -> _M:
        """Sends a GET, or a POST of body, and parses the reply into reply."""
        headers = {} if body is None else {"Content-Type": "application/json"}
        req = urllib.request.Request(self._url + path, body, headers)
        try:
            try:
                with urllib.request.urlopen(req, timeout=self._timeout) as r:
                    text = r.read()
            except urllib.error.HTTPError as e:
                with e:
                    raise _error(e) from None
        except http.client.HTTPException as e:  # the coordinator died as it replied
            raise ConnectionError(f"reading the coordinator's reply: {e!r}") from e
        try:  # a field of a newer coordinator is not an error
            return json_format.Parse(text, reply, ignore_unknown_fields=True)
        except (json_format.ParseError, ValueError) as e:
            raise ApiError(200, "UNKNOWN", _NOT_THE_API.format("HTTP 200")) from e


def _error(e: urllib.error.HTTPError) -> ApiError:
    """Returns the error in the reply e. Raises what reading it raises."""
    text = e.read()
    try:
        error = json.loads(text)["error"]
        return ApiError(e.code, error["code"], error["message"])
    except (ValueError, KeyError, TypeError):
        return ApiError(e.code, "UNKNOWN", _NOT_THE_API.format(f"HTTP {e.code} {e.reason}"))


def _path(job: str) -> str:
    return "/" + quote(job, safe="")


def _several(inputs: _StrPath | Iterable[_StrPath]) -> list[_StrPath]:
    return [inputs] if isinstance(inputs, (str, os.PathLike)) else list(inputs)


def _uri(p: _StrPath) -> str:
    """Returns p as a URI; one that is a URI already stays as it is."""
    p = os.fspath(p)
    return p if "://" in p else uri(p)
