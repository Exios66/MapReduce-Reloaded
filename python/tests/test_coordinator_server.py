"""Tests for the coordinator's gRPC service, ported from
go/internal/coordinator/server_test.go and failure_test.go."""

import dataclasses
import errno
import os
import shutil
import threading
import time

import grpc
import pytest

from mapreduce_reloaded.coordinator import SKIP_AFTER, Task, server
from mapreduce_reloaded.coordinator.server import (
    MAX_LOST,
    TEMP_DIR,
    Config,
    Server,
    _base36,
    serve,
)
from mapreduce_reloaded.coordinator.tasktable import LateParams
from mapreduce_reloaded.coordinator.wire import MAX_REDUCE_TASKS, input_split, path, uri, validate
from mapreduce_reloaded.formats import Split
from mapreduce_reloaded.gen.mapreduce.v1 import (
    coordinator_pb2,
    coordinator_pb2_grpc,
    log_pb2,
    types_pb2,
)
from mapreduce_reloaded.split import MAX_SPLITS

MAP, REDUCE = types_pb2.TASK_KIND_MAP, types_pb2.TASK_KIND_REDUCE
MAPPING = coordinator_pb2.JOB_STATE_MAPPING
REDUCING = coordinator_pb2.JOB_STATE_REDUCING
SUCCEEDED = coordinator_pb2.JOB_STATE_SUCCEEDED
FAILED = coordinator_pb2.JOB_STATE_FAILED


class Aborted(Exception):
    def __init__(self, code, details):
        super().__init__(f"{code}: {details}")
        self.code, self.details = code, details


class Context:
    """Stands in for a grpc.ServicerContext: abort raises."""

    def abort(self, code, details):
        raise Aborted(code, details)


CTX = Context()


def code(fn, *args):
    """Calls fn and returns the status code it aborted with."""
    with pytest.raises(Aborted) as e:
        fn(*args, CTX)
    return e.value.code


class Coordinator:
    """Calls a Server's RPCs as a client would, with keyword arguments."""

    def __init__(self, s: Server):
        self.s = s

    def register(self, host="", zone=""):
        req = coordinator_pb2.RegisterWorkerRequest(
            worker=types_pb2.WorkerInfo(host=host, zone=zone)
        )
        return self.s.RegisterWorker(req, CTX).worker_id

    def submit(self, **job):
        req = coordinator_pb2.SubmitJobRequest(job=types_pb2.JobSpec(**job))
        return self.s.SubmitJob(req, CTX).job_id

    def request(self, worker, paused=False):
        req = coordinator_pb2.RequestTaskRequest(worker_id=worker, paused=paused)
        return self.s.RequestTask(req, CTX)

    def next(self, worker):
        resp = self.request(worker)
        return resp.map_task.attempt if resp.HasField("map_task") else resp.reduce_task.attempt

    def report(self, worker, attempt, **outcome):
        req = coordinator_pb2.ReportTaskRequest(worker_id=worker, attempt=attempt, **outcome)
        return self.s.ReportTask(req, CTX).accepted

    def succeed(self, worker, attempt, outs=(), counters=None):
        counters = types_pb2.Counters(values={"n": 1} if counters is None else counters)
        success = coordinator_pb2.TaskSuccess(outputs=outs, counters=counters)
        return self.report(worker, attempt, success=success)

    def fail(self, worker, attempt, **failure):
        return self.report(worker, attempt, failure=coordinator_pb2.TaskFailure(**failure))

    def status(self, job):
        return self.s.GetJobStatus(coordinator_pb2.GetJobStatusRequest(job_id=job), CTX)

    def heartbeat(self, worker, *running):
        progress = [coordinator_pb2.TaskProgress(attempt=a) for a in running]
        req = coordinator_pb2.HeartbeatRequest(worker_id=worker, running=progress)
        return self.s.Heartbeat(req, CTX)

    def report_progress(self, worker, attempt, fraction):
        """Sends a heartbeat in which worker says attempt has processed fraction."""
        progress = coordinator_pb2.TaskProgress(attempt=attempt, fraction_done=fraction)
        req = coordinator_pb2.HeartbeatRequest(worker_id=worker, running=[progress])
        return self.s.Heartbeat(req, CTX)


def outputs(i, r):
    return [
        types_pb2.PartitionLocation(map_index=i, partition=p, worker_address="worker:7070")
        for p in range(r)
    ]


def write(p, data=b"a b\n"):
    p.write_bytes(data)
    return str(p)


@pytest.fixture
def new_job(tmp_path_factory):
    """Returns a server with one worker and one submitted job over a small
    input in one split, with r reduce tasks (0 for the default)."""

    def make(r=1, cfg=None):
        c = Coordinator(Server(cfg))
        w = c.register()
        tmp = tmp_path_factory.mktemp("job")
        job = c.submit(
            program="wordcount",
            inputs=[write(tmp / "in.txt")],
            output=str(tmp / "out"),
            num_reduce_tasks=r,
        )
        return c, w, job

    return make


def end_active(s: Server, err=""):
    with s._mu:
        s._end(s._active, err, s.now())


def test_submit_job(new_job, tmp_path):
    c, _, job = new_job(r=0)
    st = c.status(job)
    assert (st.reduce_tasks_total, st.map_tasks_total, st.state) == (2, 1, MAPPING)
    assert st.submitted_at.seconds > 0 and not st.HasField("finished_at")
    s = c.s
    invalid = grpc.StatusCode.INVALID_ARGUMENT

    def submit(**job):
        return code(s.SubmitJob, coordinator_pb2.SubmitJobRequest(job=types_pb2.JobSpec(**job)))

    out = str(tmp_path / "o")
    wc = {"program": "wordcount", "output": out, "num_reduce_tasks": 1}
    assert submit(inputs=[str(tmp_path / "x")], **wc) == invalid  # no input matches
    assert submit(inputs=[write(tmp_path / "empty.txt", b"")], **wc) == invalid
    assert submit(program="nope") == invalid
    assert code(s.SubmitJob, coordinator_pb2.SubmitJobRequest()) == invalid

    used = tmp_path / "used"  # an earlier job's output
    used.mkdir()
    done = write(used / "part-r-00000", b"x\n")
    req = coordinator_pb2.SubmitJobRequest(
        job=types_pb2.JobSpec(
            program="wordcount", inputs=[done], output=str(used), num_reduce_tasks=1
        )
    )
    assert code(Server().SubmitJob, req) == grpc.StatusCode.ALREADY_EXISTS


def test_submit_job_messages(tmp_path):
    s = Server()

    def details(**job):
        with pytest.raises(Aborted) as e:
            s.SubmitJob(coordinator_pb2.SubmitJobRequest(job=types_pb2.JobSpec(**job)), CTX)
        return e.value.details

    assert details() == "\n".join(
        ['wire: unknown program ""', "no Inputs", "no Output"]
    )  # R defaults to 1 with no workers
    out = str(tmp_path / "o")
    assert details(program="wordcount", inputs=[str(tmp_path / "x")], output=out).startswith(
        "split: "
    )
    empty = write(tmp_path / "e", b"")
    assert details(program="wordcount", inputs=[empty], output=out) == "the input is empty"
    assert not (tmp_path / "o").exists()  # nothing set up for a rejected job


def test_submit_job_sets_up_output_and_splits(tmp_path):
    seen = []
    c = Coordinator(Server(Config(locate=lambda s: seen.append(s.uri) or ["h"])))
    inputs = [write(tmp_path / f"{i}.txt", b"a\n" * (i + 1)) for i in range(2)]
    out = tmp_path / "out"
    job = c.submit(program="wordcount", inputs=inputs, output=uri(str(out)), num_reduce_tasks=1)
    assert (out / TEMP_DIR).is_dir()
    j = c.s._jobs[job]
    assert [(s.uri, s.offset, s.length) for s in j.splits] == [
        (uri(inputs[0]), 0, 2),
        (uri(inputs[1]), 0, 4),
    ]
    assert seen == [uri(p) for p in inputs] and all(s.locations == ["h"] for s in j.splits)
    # The submitted spec is a copy, with R filled in.
    assert j.spec.num_reduce_tasks == 1


def test_submit_job_num_map_tasks(tmp_path):
    c = Coordinator(Server())
    big = write(tmp_path / "in.txt", b"x\n" * 50)
    job = c.submit(
        program="wordcount",
        inputs=[big],
        output=str(tmp_path / "o"),
        num_reduce_tasks=1,
        num_map_tasks=4,
    )
    assert c.status(job).map_tasks_total == 4


def test_submit_job_default_r_counts_workers(tmp_path):
    c = Coordinator(Server())
    for _ in range(3):
        c.register()
    job = c.submit(program="wordcount", inputs=[write(tmp_path / "in")], output=str(tmp_path / "o"))
    assert c.status(job).reduce_tasks_total == 3 * 2


def test_submit_job_output_setup_fails(tmp_path):
    blocker = write(tmp_path / "file", b"")  # a file where the output dir goes
    req = coordinator_pb2.SubmitJobRequest(
        job=types_pb2.JobSpec(
            program="wordcount",
            inputs=[write(tmp_path / "in")],
            output=blocker,
            num_reduce_tasks=1,
        )
    )
    s = Server()
    assert code(s.SubmitJob, req) == grpc.StatusCode.FAILED_PRECONDITION
    assert s._jobs == {} and s._active is None


def test_one_job_at_a_time(new_job, tmp_path):
    c, _, job = new_job()
    req = coordinator_pb2.SubmitJobRequest(
        job=types_pb2.JobSpec(
            program="wordcount",
            inputs=[write(tmp_path / "in")],
            output=str(tmp_path / "o"),
            num_reduce_tasks=1,
        )
    )
    with pytest.raises(Aborted) as e:
        c.s.SubmitJob(req, CTX)
    assert e.value.code == grpc.StatusCode.FAILED_PRECONDITION
    assert e.value.details == f"job {job} is still running"


def test_request_task(new_job):
    c, w, job = new_job()
    with pytest.raises(Aborted) as e:
        c.request("nope")
    assert e.value.code == grpc.StatusCode.NOT_FOUND
    assert e.value.details == 'unknown worker "nope": register again'

    resp = c.request(w)
    m = resp.map_task
    assert resp.HasField("map_task")
    assert (m.attempt.task.job_id, m.attempt.task.kind, m.attempt.task.index) == (job, MAP, 0)
    assert m.job.program == "wordcount" and m.split.length == 4
    resp = c.request(w)  # no backup of its own attempt
    assert resp.HasField("wait") and resp.wait.retry_after.ToNanoseconds() == 1_000_000_000
    c.s.shutdown()
    assert c.request(w).HasField("shutdown")


def test_request_task_backups(new_job):
    c, w, _ = new_job(cfg=Config(backups=False))
    c.next(w)
    other = c.register()
    for worker in (w, other):
        assert c.request(worker).HasField("wait")
    c, w, _ = new_job(cfg=Config())
    first = c.next(w)
    backup = c.request(c.register()).map_task.attempt
    assert (backup.task, backup.attempt) == (first.task, 1)


def test_locality(tmp_path):
    where = {"0": ["host-a"], "1": ["host-b"], "2": ["zone-b"]}
    inputs = [write(tmp_path / str(i)) for i in range(3)]
    c = Coordinator(Server(Config(locate=lambda s: where[s.uri.rsplit("/", 1)[1]])))
    a, b = c.register("host-a", "zone-a"), c.register("host-b", "zone-b")
    job = c.submit(
        program="wordcount", inputs=inputs, output=str(tmp_path / "o"), num_reduce_tasks=1
    )
    for worker, want in [(b, 1), (b, 2), (a, 0)]:
        attempt = c.next(worker)
        assert attempt.task.index == want
        c.succeed(worker, attempt, outputs(want, 1))
    st = c.status(job)
    assert (st.map_tasks_host_local, st.map_tasks_zone_local) == (2, 1)


def test_locality_counts_only_accepted_attempts(tmp_path):
    c = Coordinator(Server(Config(locate=lambda s: ["host-a"])))
    far, near = c.register("host-b"), c.register("host-a")
    job = c.submit(
        program="wordcount",
        inputs=[write(tmp_path / "in")],
        output=str(tmp_path / "o"),
        num_reduce_tasks=1,
    )
    remote = c.next(far)  # remote attempt 0
    local = c.next(near)  # a backup, attempt 1, host-local
    assert c.succeed(near, local, outputs(0, 1))
    assert not c.succeed(far, remote, outputs(0, 1))
    assert c.status(job).map_tasks_host_local == 1


@pytest.mark.parametrize("start", [1000.0, 0.0])
def test_locality_wait(new_job, start):
    wait = 0.5  # exact in binary, so the clock lands on it
    clock = [start]
    cfg = Config(locality_wait=wait, locate=lambda s: ["host-a"], clock=lambda: clock[0])
    c, _, _ = new_job(cfg=cfg)
    b = c.register("host-b")
    assert c.request(b).HasField("wait")
    clock[0] += wait / 2
    assert c.request(b).HasField("wait")
    clock[0] += wait / 2
    assert c.request(b).HasField("map_task")


def test_locality_wait_resets_on_a_local_start(tmp_path):
    clock = [1000.0]
    cfg = Config(locality_wait=10, locate=lambda s: ["host-a"], clock=lambda: clock[0])
    c = Coordinator(Server(cfg))
    a, b = c.register("host-a"), c.register("host-b")
    c.submit(
        program="wordcount",
        inputs=[write(tmp_path / "x", b"a\n" * 3)],
        output=str(tmp_path / "o"),
        num_reduce_tasks=1,
        num_map_tasks=3,
    )
    assert c.request(b).HasField("wait")  # the wait starts
    clock[0] += 9
    assert c.request(a).HasField("map_task")  # a local start ends it
    clock[0] += 2
    assert c.request(b).HasField("wait")  # so a new one starts
    clock[0] += 10
    assert c.request(b).HasField("map_task")


def test_report_task(new_job):
    c, w, job = new_job()
    attempt = c.request(w).map_task.attempt
    out = outputs(0, 1)
    bad = coordinator_pb2.ReportTaskRequest(
        attempt=types_pb2.TaskAttemptId(task=types_pb2.TaskId(job_id="nope"))
    )
    assert code(c.s.ReportTask, bad) == grpc.StatusCode.NOT_FOUND
    with pytest.raises(Aborted) as e:
        c.report(w, attempt, success=coordinator_pb2.TaskSuccess())
    assert e.value.code == grpc.StatusCode.INVALID_ARGUMENT  # no outputs
    assert e.value.details == "coordinator: map 0 reported 0 outputs, want 1"
    assert not c.succeed("other", attempt, out)  # from another worker: ignored

    for want in (True, False):  # the second report is a duplicate
        assert c.succeed(w, attempt, out) is want
    st = c.status(job)
    assert st.state == REDUCING and st.counters.values["n"] == 1

    reduce = c.request(w).reduce_task
    assert len(reduce.sources) == 1
    with pytest.raises(Aborted) as e:
        c.report(w, reduce.attempt)
    assert (e.value.code, e.value.details) == (
        grpc.StatusCode.INVALID_ARGUMENT,
        "report has neither success nor failure",
    )
    assert not c.fail(w, reduce.attempt, message="boom")
    assert c.request(w).HasField("reduce_task")  # the failed reduce task again
    assert code(c.s.GetJobStatus, coordinator_pb2.GetJobStatusRequest(job_id="nope")) == (
        grpc.StatusCode.NOT_FOUND
    )


def test_job_succeeds(new_job):
    c, w, job = new_job(cfg=Config(now=lambda: 1234.5))
    c.succeed(w, c.next(w), outputs(0, 1), {"maps": 2})
    c.succeed(w, c.next(w), (), {"reduces": 3})
    st = c.status(job)
    assert st.state == SUCCEEDED and (st.map_tasks_completed, st.reduce_tasks_completed) == (1, 1)
    assert dict(st.counters.values) == {"maps": 2, "reduces": 3}
    assert st.finished_at.ToNanoseconds() == 1234_500_000_000
    assert c.s._active is None and c.heartbeat(w).active_jobs.job_ids == []
    assert c.request(w).HasField("wait")


def test_job_end_cleans_up_output(new_job):
    c, w, job = new_job()
    tmp = path(c.s._jobs[job].spec.output) + "/" + TEMP_DIR
    c.succeed(w, c.next(w), outputs(0, 1))
    assert os.path.isdir(tmp)
    c.succeed(w, c.next(w))
    assert not os.path.exists(tmp)


def test_counters_wrap_as_go_does(new_job):
    c, w, job = new_job()
    c.succeed(w, c.next(w), outputs(0, 1), {"n": 2**63 - 1})
    c.succeed(w, c.next(w), counters={"n": 2})
    assert c.status(job).counters.values["n"] == -(2**63) + 1


def test_rerun_map_replaces_its_counts(new_job):
    c, w, job = new_job(cfg=Config(worker_timeout=60))
    c.succeed(w, c.next(w), outputs(0, 1), {"n": 5})
    c.s.expire(time.monotonic() + 3600)
    w2 = c.register()
    c.succeed(w2, c.next(w2), outputs(0, 1), {"n": 7})
    assert c.status(job).counters.values["n"] == 7


def test_skip_records(new_job):
    c, w, _ = new_job()
    for _ in range(SKIP_AFTER):
        m = c.request(w).map_task
        assert list(m.skip_records) == []
        c.fail(w, m.attempt, failed_record=0)
    assert list(c.request(w).map_task.skip_records) == [0]


def test_skip_limit(new_job):
    c, w, job = new_job()
    c.s._jobs[job].spec.max_skipped_records = 1

    def crash(n):
        m = c.request(w).map_task
        c.fail(w, m.attempt, failed_record=n)
        return m

    crash(0)
    crash(0)
    crash(3)
    assert list(crash(3).skip_records) == [0]
    st = c.status(job)
    assert st.state == FAILED and st.error == "more than 1 bad records to skip"
    assert c.request(w).HasField("wait")


def test_skip_limit_zero(new_job):
    c, w, job = new_job()
    c.s._jobs[job].spec.max_skipped_records = 0
    for _ in range(SKIP_AFTER):
        c.fail(w, c.next(w), failed_record=4)
    assert c.status(job).error == "more than 0 bad records to skip"


class MemLog:
    """Keeps the records appended to it, and fails once err is set."""

    def __init__(self):
        self.records, self.err = [], None

    def append(self, b):
        if self.err:
            raise self.err
        self.records.append(log_pb2.LogRecord.FromString(b))

    def kinds(self):
        return [r.WhichOneof("record") for r in self.records]


def test_log(new_job):
    log = MemLog()
    c, w, job = new_job(cfg=Config(log=log, worker_timeout=60))
    c.succeed(w, c.next(w), outputs(0, 1))
    c.heartbeat(w)
    c.succeed(w, c.next(w))
    c.status(job)
    want = ["job_submitted", "task_assigned", "task_reported", "task_assigned", "task_reported"]
    assert log.kinds() == want
    ats = [r.at.ToNanoseconds() for r in log.records]
    assert all(ats) and ats == sorted(ats)
    sub = log.records[0].job_submitted
    assert sub.job_id == job and len(sub.splits) == 1 and sub.job.num_reduce_tasks == 1
    assert log.records[1].task_assigned.worker_id == w

    c, _, _ = new_job(cfg=Config(log=log, worker_timeout=60))
    assert log.kinds()[len(want) :] == want[:1]
    start = time.time()
    c.s.expire(time.monotonic() + 3600)
    assert log.kinds()[len(want) + 1 :] == ["worker_lost"]
    at = log.records[-1].at.ToNanoseconds() / 1e9
    assert start <= at <= time.time()  # the current time, not the expiry cutoff


def test_log_fails(new_job, tmp_path):
    log = MemLog()
    c, w, _ = new_job(cfg=Config(log=log))
    log.err = OSError("disk full")
    with pytest.raises(Aborted) as e:
        c.request(w)
    assert (e.value.code, e.value.details) == (
        grpc.StatusCode.UNAVAILABLE,
        "coordinator log: disk full",
    )
    attempt = types_pb2.TaskAttemptId(task=types_pb2.TaskId(job_id="job-1", kind=MAP))
    with pytest.raises(Aborted) as e:
        c.fail(w, attempt)
    assert e.value.code == grpc.StatusCode.UNAVAILABLE

    s = Server(Config(log=log))
    req = coordinator_pb2.SubmitJobRequest(
        job=types_pb2.JobSpec(
            program="wordcount",
            inputs=[write(tmp_path / "in", b"a\n")],
            output=str(tmp_path / "o"),
            num_reduce_tasks=1,
        )
    )
    assert code(s.SubmitJob, req) == grpc.StatusCode.UNAVAILABLE
    assert s._jobs == {}, "a job whose submission was not logged was kept"
    # A worker still expires, and its tasks still reset, when the log fails.
    c.s._cfg.worker_timeout = 60
    assert c.s.expire(time.monotonic() + 3600) == [w]


def test_heartbeat(new_job):
    c, w, _ = new_job()
    assert not c.heartbeat(w).reregister
    assert c.heartbeat("nope").reregister


def test_heartbeat_active_jobs(new_job):
    c, w, job = new_job()
    assert list(c.heartbeat(w).active_jobs.job_ids) == [job]
    end_active(c.s)
    resp = c.heartbeat(w)
    assert resp.HasField("active_jobs") and list(resp.active_jobs.job_ids) == []
    assert not c.heartbeat("nope").HasField("active_jobs")


def test_keep_jobs(new_job, tmp_path):
    c, _, first = new_job(cfg=Config(keep_jobs=2))
    s = c.s
    inp = write(tmp_path / "in")
    ids = [first]
    for i in range(3):
        end_active(s)
        ids.append(
            c.submit(
                program="wordcount",
                inputs=[inp],
                output=str(tmp_path / f"o{i}"),
                num_reduce_tasks=1,
            )
        )
    assert ids == ["job-1", "job-2", "job-3", "job-4"]

    def kept():
        out = []
        for id in ids:
            try:
                c.status(id)
                out.append(id)
            except Aborted as e:
                assert e.code == grpc.StatusCode.NOT_FOUND
        return out

    assert kept() == ids[1:]
    end_active(s)
    assert len(s._jobs) == 2 and len(s._order) == 2
    assert kept() == ids[2:]


def test_keep_jobs_zero_keeps_all(new_job, tmp_path):
    c, _, _ = new_job()
    for i in range(3):
        end_active(c.s)
        c.submit(
            program="wordcount",
            inputs=[write(tmp_path / "in")],
            output=str(tmp_path / f"o{i}"),
            num_reduce_tasks=1,
        )
    assert len(c.s._jobs) == 4


def test_paused_task_request(new_job):
    c, w, _ = new_job()
    assert c.request(w, paused=True).HasField("wait")
    resp = c.request(w)
    assert resp.HasField("map_task") and resp.map_task.attempt.attempt == 0
    c.s.shutdown()
    assert c.request(w, paused=True).HasField("shutdown")


@pytest.mark.parametrize("keep", [1, 2])
def test_keep_jobs_after_completion(new_job, tmp_path, keep):
    c, w, first = new_job(cfg=Config(keep_jobs=keep))
    inp = write(tmp_path / "in", b"a\n")
    for n in range(1, keep + 2):
        assert c.succeed(w, c.next(w), outputs(0, 1)) and c.succeed(w, c.next(w))
        if n <= keep:
            c.submit(
                program="wordcount",
                inputs=[inp],
                output=str(tmp_path / f"o{n}"),
                num_reduce_tasks=1,
            )
    for n in range(2, keep + 2):
        assert c.status(f"job-{n}").state == SUCCEEDED
    with pytest.raises(Aborted):
        c.status(first)


def test_heartbeat_cancels(new_job):
    c, w, _ = new_job()
    other = c.register()
    attempt = c.request(w).map_task.attempt
    stale = types_pb2.TaskAttemptId()
    stale.CopyFrom(attempt)
    stale.task.job_id = "job-0"
    assert len(c.heartbeat(w, attempt).cancel) == 0
    assert list(c.heartbeat(other, attempt, stale).cancel) == [attempt, stale]
    c.succeed(w, attempt, outputs(0, 1))
    assert len(c.heartbeat(w, attempt).cancel) == 1


def test_heartbeat_records_progress(new_job):
    # A heartbeat records the progress of the attempts that run on the worker,
    # and only those, at the coordinator's clock; it changes no scheduling.
    c, w, _ = new_job(cfg=Config(now=lambda: 1234.5))
    other = c.register()
    attempt = c.request(w).map_task.attempt
    tasks = c.s._active.tasks
    c.report_progress(w, attempt, 0.25)
    assert tasks.fraction(Task(MAP, 0), w) == 0.25
    c.report_progress(w, attempt, 0.1)  # arrived out of order
    assert tasks.fraction(Task(MAP, 0), w) == 0.25
    assert tasks._maps[0].running[attempt.attempt].reported == 1234.5
    assert list(c.report_progress(other, attempt, 0.75).cancel) == [attempt]
    assert tasks.fraction(Task(MAP, 0), w) == 0.25
    st = c.s.status()
    assert st.workers[0].progress == {Task(MAP, 0): 0.25}
    assert st.workers[1].progress == {}


@pytest.mark.parametrize(
    "cfg, silent, reported",
    [
        (Config(backups=True), "backup 1", "backup 1"),
        (Config(backups=False, speculation="paper"), "backup 1", "backup 1"),
        (Config(backups=True, speculation="paper"), "backup 1", "backup 1"),
        (Config(backups=False), "wait", "wait"),
        (Config(speculation="off"), "wait", "wait"),
        (Config(backups=True, speculation="off"), "wait", "wait"),
        (Config(backups=False, speculation="late"), "wait", "backup 1"),
        (Config(backups=True, speculation="late"), "wait", "backup 1"),
    ],
    ids=["legacy on", "paper", "paper, backups set", "legacy off", "off", "off, backups set"]
    + ["late", "late, backups set"],
)
def test_speculation_modes(new_job, cfg, silent, reported):
    # Speculation picks how an idle worker gets a backup of the one running
    # task. "paper" is exactly what backups did: a backup at once, whatever
    # the task has reported. "late" waits for it to report progress, and
    # "off" never starts one. Empty means backups decides.
    def ask(report):
        """What a second worker is told 10 s after the first started its
        task, which has reported 0.1 done if report is set."""
        now = [1000.0]
        c, w, _ = new_job(cfg=dataclasses.replace(cfg, heartbeat_interval=1.0, now=lambda: now[0]))
        other = c.register()
        attempt = c.request(w).map_task.attempt
        now[0] += 10
        if report:
            c.report_progress(w, attempt, 0.1)
        resp = c.request(other)
        return f"backup {resp.map_task.attempt.attempt}" if resp.HasField("map_task") else "wait"

    assert (ask(False), ask(True)) == (silent, reported)


def test_config_positional_arguments():
    # New fields go last, so that positional arguments keep their meaning.
    def locate(s):
        return ["h"]

    cfg = Config(3.0, 10.0, 1.0, True, locate)
    assert (cfg.backups, cfg.locate, cfg.speculation) == (True, locate, "")


def test_late_defaults():
    # LATE's settings default to those of Zaharia et al. (OSDI 2008).
    assert Config(heartbeat_interval=3.0).late_params() == LateParams(0.1, 25.0, 25.0, 6.0)
    assert Config(
        speculative_cap=0.5, slow_task_percentile=10, slow_node_percentile=30, min_runtime=1
    ).late_params() == LateParams(0.5, 10, 30, 1)
    for s, ok in {
        "": True,
        "paper": True,
        "late": True,
        "off": True,
        "Late": False,
        "on": False,
    }.items():
        assert server.valid_speculation(s) is ok, s


def test_heartbeat_cancels_an_ended_jobs_attempts(new_job):
    c, w, _ = new_job()
    attempt = c.next(w)
    end_active(c.s, "stopped")
    assert list(c.heartbeat(w, attempt).cancel) == [attempt]


def test_expire(new_job):
    c, w, job = new_job()
    c.s._cfg.worker_timeout = 0
    assert c.s.expire(time.monotonic() + 3600) == []
    c.s._cfg.worker_timeout = 60
    c.succeed(w, c.request(w).map_task.attempt, outputs(0, 1))
    assert c.s.expire(time.monotonic()) == []
    assert c.s.expire(time.monotonic() + 120) == [w]
    assert c.status(job).map_tasks_completed == 0  # the lost map output is redone
    lost = c.s._lost[-1]
    assert lost.id == w and [str(t) for t in lost.tasks] == ["TASK_KIND_MAP 0"]
    assert code(c.s.RequestTask, coordinator_pb2.RequestTaskRequest(worker_id=w)) == (
        grpc.StatusCode.NOT_FOUND
    )
    assert c.heartbeat(w).reregister
    assert c.request(c.register()).map_task.attempt.attempt == 1


def test_expire_ends_the_lost_workers_attempts(new_job):
    """A lost worker's running attempt ends with it, not running for good."""
    c, w, job = new_job()
    c.next(w)
    assert c.s.expire(time.monotonic() + 120) == [w]
    (a,) = c.s.status().attempts[job]
    assert (a.worker, a.outcome, a.ok) == (w, "lost", False) and a.ended is not None


def test_expire_while_idle_remembers_the_loss(new_job):
    c, w, _ = new_job(cfg=Config(worker_timeout=1))
    end_active(c.s)
    assert c.s.expire(time.monotonic() + 10) == [w]
    assert c.s._lost[-1].tasks == []


def test_lost_workers_are_bounded():
    c = Coordinator(Server(Config(worker_timeout=1)))
    for _ in range(MAX_LOST + 5):
        c.register()
    dead = c.s.expire(time.monotonic() + 10)
    assert len(dead) == MAX_LOST + 5
    assert [lw.id for lw in c.s._lost] == dead[5:]


def test_monitor(new_job):
    c, w, _ = new_job(cfg=Config(heartbeat_interval=0.001, worker_timeout=0.001))
    stop = threading.Event()
    t = threading.Thread(target=c.s.monitor, args=(stop,))
    t.start()
    deadline = time.time() + 10
    while not c.heartbeat(w).reregister:
        assert time.time() < deadline, "the monitor never expired the worker"
        time.sleep(0.005)
    stop.set()
    t.join(5)
    assert not t.is_alive()


def test_monitor_returns_with_no_timeout():
    Server(Config(worker_timeout=0)).monitor(threading.Event())  # returns at once
    Server(Config(heartbeat_interval=0)).monitor(threading.Event())
    Server(Config(worker_timeout=-1)).monitor(threading.Event())
    Server(Config(heartbeat_interval=-1)).monitor(threading.Event())  # no busy loop


def test_epoch_times_are_reported(new_job):
    c, w, job = new_job(cfg=Config(now=lambda: 0.0))
    c.succeed(w, c.next(w), outputs(0, 1))
    c.succeed(w, c.next(w))
    st = c.status(job)
    assert st.HasField("submitted_at") and st.HasField("finished_at")


@pytest.mark.parametrize(
    ("job", "want"),
    [
        ({"num_reduce_tasks": MAX_REDUCE_TASKS + 1}, "reduce tasks R"),
        ({"num_reduce_tasks": 1, "num_map_tasks": MAX_SPLITS + 1}, "map tasks M"),
    ],
)
def test_submit_job_task_count_limits(tmp_path, job, want):
    req = coordinator_pb2.SubmitJobRequest(
        job=types_pb2.JobSpec(
            program="wordcount", inputs=[write(tmp_path / "in")], output=str(tmp_path / "o"), **job
        )
    )
    with pytest.raises(Aborted) as e:
        Server().SubmitJob(req, CTX)
    assert e.value.code == grpc.StatusCode.INVALID_ARGUMENT and want in e.value.details


def test_submit_job_rejects_too_many_splits(tmp_path):
    big = tmp_path / "big.txt"
    with open(big, "wb") as f:
        f.truncate(MAX_SPLITS + 1)
    req = coordinator_pb2.SubmitJobRequest(
        job=types_pb2.JobSpec(
            program="wordcount",
            inputs=[str(big)],
            output=str(tmp_path / "o"),
            num_reduce_tasks=1,
            split_size_bytes=1,
        )
    )
    with pytest.raises(Aborted) as e:
        Server().SubmitJob(req, CTX)
    assert e.value.code == grpc.StatusCode.INVALID_ARGUMENT
    assert "raise the split size" in e.value.details


def test_job_file_is_accepted(tmp_path):
    """The Python coordinator cannot load a job file; it passes it to the
    workers, and one that does not load fails there (#198)."""
    c = Coordinator(Server())
    w = c.register()
    job = c.submit(
        program="bad.go",
        program_source="package job\nfunc Map(",
        inputs=[write(tmp_path / "in")],
        output=str(tmp_path / "o"),
        num_reduce_tasks=1,
    )
    m = c.request(w).map_task
    assert m.job.program_source.startswith("package job")
    c.fail(w, m.attempt, message="job file: undefined: Map", fatal=True)
    st = c.status(job)
    assert st.state == FAILED and st.error == "TASK_KIND_MAP 0 cannot run: job file: undefined: Map"


# failure_test.go


def test_fatal_failure_fails_job(new_job):
    c, w, job = new_job()
    c.fail(w, c.next(w), message="job file: undefined: Map", fatal=True)
    st = c.status(job)
    assert st.state == FAILED and "cannot run: job file: undefined: Map" in st.error


def test_stale_fatal_failure_changes_nothing(new_job):
    c, w, job = new_job()
    attempt = c.next(w)
    c.fail("other", attempt, message="x", fatal=True)
    assert c.status(job).state == MAPPING


def test_max_task_failures(new_job):
    c, w, job = new_job(cfg=Config(max_task_failures=3))
    for msg in ("boom a", "boom b"):
        c.fail(w, c.next(w), message=msg)
    assert c.status(job).state != FAILED
    c.fail(w, c.next(w), message="boom c")
    st = c.status(job)
    assert st.state == FAILED
    assert st.error == "TASK_KIND_MAP 0 failed 3 times; the last error: boom c"

    c, w, job = new_job(cfg=Config(max_task_failures=3))
    outs = outputs(0, 1)
    outs[0].worker_address = "gone:1"
    c.succeed(w, c.next(w), outs)
    for _ in range(5):  # the map output is lost each time; the map task runs again
        c.fail(w, c.next(w), message="fetch", lost_output=outs[0])
        assert c.status(job).state != FAILED
        c.succeed(w, c.next(w), outs)

    c, w, job = new_job()  # no limit
    for _ in range(20):
        c.fail(w, c.next(w), message="boom")
    assert c.status(job).state != FAILED


def test_max_task_failures_keeps_skipping(new_job):
    c, w, job = new_job(cfg=Config(max_task_failures=SKIP_AFTER + 1))
    for _ in range(SKIP_AFTER):
        c.fail(w, c.next(w), message="panic", failed_record=7)
    m = c.request(w).map_task
    assert list(m.skip_records) == [7]
    c.succeed(w, m.attempt, outputs(0, 1))
    c.succeed(w, c.next(w))
    assert c.status(job).state == SUCCEEDED


def test_backup_status(new_job):
    c, w, job = new_job()
    first = c.next(w)
    other = c.register()
    backup = c.next(other)
    assert backup.attempt == 1
    assert c.succeed(other, backup, outputs(0, 1)) and not c.succeed(w, first, outputs(0, 1))
    st = c.status(job)
    assert (st.backup_attempts, st.backup_wins) == (1, 1)
    # The original stops counting when its backup wins, so it ends then.
    a, b = c.s.status().attempts[job]
    assert (a.outcome, a.ok, b.outcome, b.ok) == ("superseded", False, "completed", True)
    assert a.ended == b.ended is not None


# wire.py


def test_path():
    assert path("/a/b") == "/a/b"
    assert path("rel/x") == "rel/x"
    assert path("file:///a/b%20c") == "/a/b c"
    assert path("file://localhost/a") == "/a"
    with pytest.raises(ValueError, match=r'^wire: "file://host/a" names a remote host$'):
        path("file://host/a")
    with pytest.raises(ValueError, match="stores only local files$"):
        path("s3://bucket/a")


def test_uri(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert uri("a b") == "file://" + str(tmp_path).replace(" ", "%20") + "/a%20b"
    assert path(uri("a b")) == str(tmp_path / "a b")
    s = input_split(Split("x", 3, 10))
    assert (s.uri, s.offset, s.length) == (uri("x"), 3, 7)


def test_validate():
    ok = types_pb2.JobSpec(program="grep", inputs=["/i"], output="/o", num_reduce_tasks=1)
    assert validate(ok) == []
    assert (
        validate(
            types_pb2.JobSpec(program_source="x", inputs=["i"], output="o", num_reduce_tasks=1)
        )
        == []
    )

    def errs(**changes):
        m = types_pb2.JobSpec()
        m.CopyFrom(ok)
        for k, v in changes.items():
            if isinstance(v, list):
                del getattr(m, k)[:]
                getattr(m, k).extend(v)
            else:
                setattr(m, k, v)
        return validate(m)

    assert errs(program="nope") == ['wire: unknown program "nope"']
    assert validate(ok, frozenset(["wc"])) == ['wire: unknown program "grep"']
    assert errs(partitioner="range") == ['wire: unknown partitioner "range"']
    assert errs(partitioner="hash") == []
    assert errs(inputs=["s3://b/x"]) == [
        'wire: "s3://b/x": the Python coordinator stores only local files'
    ]
    assert errs(output="file://h/o") == ['wire: "file://h/o" names a remote host']
    assert errs(inputs=[]) == ["no Inputs"]
    assert errs(output="") == ["no Output"]
    assert errs(num_reduce_tasks=0) == ["number of reduce tasks R must be at least 1"]
    assert errs(num_reduce_tasks=MAX_REDUCE_TASKS) == []
    assert errs(num_reduce_tasks=MAX_REDUCE_TASKS + 1) == [
        f"number of reduce tasks R is {MAX_REDUCE_TASKS + 1}; the most is {MAX_REDUCE_TASKS}"
    ]
    assert errs(num_map_tasks=MAX_SPLITS) == []
    assert errs(num_map_tasks=MAX_SPLITS + 1) == [
        f"number of map tasks M is {MAX_SPLITS + 1}; the most is {MAX_SPLITS}"
    ]
    for f in ("text", "kv"):
        assert errs(input_format=f) == errs(output_format=f) == []
    assert errs(input_format="csv") == ['formats: unknown format "csv"']
    for codec in ("none", "zstd", "snappy"):
        assert errs(intermediate_codec=codec) == []
    assert errs(intermediate_codec="lz4") == ['intermediate codec: mrkv: unsupported_codec: "lz4"']
    assert errs(output_codec="lz4", output_format="csv") == [
        'output codec: mrkv: unsupported_codec: "lz4"'
    ]
    assert errs(output_format="csv") == ['formats: unknown format "csv"']
    assert errs(output_codec="zstd") == [
        'formats: output format "text" takes no codec; only kv does'
    ]
    assert errs(output_codec="zstd", output_format="text") == [
        'formats: output format "text" takes no codec; only kv does'
    ]
    assert errs(output_codec="none") == errs(output_codec="zstd", output_format="kv") == []
    assert errs(program='a"b\\') == ['wire: unknown program "a\\"b\\\\"']
    assert len(validate(types_pb2.JobSpec())) == 4


# A real gRPC server.


def test_serve(tmp_path):
    server, coordinator, port, stop = serve("127.0.0.1:0", Config(heartbeat_interval=0.5))
    try:
        with grpc.insecure_channel(f"127.0.0.1:{port}") as ch:
            stub = coordinator_pb2_grpc.CoordinatorServiceStub(ch)
            reg = stub.RegisterWorker(
                coordinator_pb2.RegisterWorkerRequest(worker=types_pb2.WorkerInfo())
            )
            assert reg.heartbeat_interval.ToMilliseconds() == 500
            job = stub.SubmitJob(
                coordinator_pb2.SubmitJobRequest(
                    job=types_pb2.JobSpec(
                        program="wordcount",
                        inputs=[write(tmp_path / "in")],
                        output=str(tmp_path / "o"),
                        num_reduce_tasks=1,
                    )
                )
            ).job_id
            m = stub.RequestTask(coordinator_pb2.RequestTaskRequest(worker_id=reg.worker_id))
            rep = stub.ReportTask(
                coordinator_pb2.ReportTaskRequest(
                    worker_id=reg.worker_id,
                    attempt=m.map_task.attempt,
                    success=coordinator_pb2.TaskSuccess(outputs=outputs(0, 1)),
                )
            )
            assert rep.accepted
            st = stub.GetJobStatus(coordinator_pb2.GetJobStatusRequest(job_id=job))
            assert st.state == REDUCING
            with pytest.raises(grpc.RpcError) as e:
                stub.GetJobStatus(coordinator_pb2.GetJobStatusRequest(job_id="nope"))
            assert e.value.code() == grpc.StatusCode.NOT_FOUND
            assert e.value.details() == 'unknown job "nope"'
    finally:
        stop.set()
        server.stop(None)


def test_cleanup_tolerates_missing_or_broken_temp(new_job, caplog):
    c, _, job = new_job()
    j = c.s._jobs[job]
    temp = os.path.join(path(j.spec.output), TEMP_DIR)
    os.rmdir(temp)
    j.cleanup()  # already gone
    with open(temp, "w"):
        pass  # a file, which rmtree refuses
    j.cleanup()
    assert "cleaning up job output: job job-1" in caplog.text
    assert os.path.isfile(temp)


def test_cleanup_survives_late_attempts(new_job, monkeypatch, caplog):
    """A losing attempt that renames its file out of _temporary, or creates
    one in it, while cleanup runs does not leave the directory behind, as
    it did when a vanished entry ended the cleanup (Go's os.RemoveAll
    starts over)."""
    c, _, job = new_job()
    temp = os.path.join(path(c.s._jobs[job].spec.output), TEMP_DIR)
    real = shutil.rmtree
    races = [
        FileNotFoundError(errno.ENOENT, "renamed away", os.path.join(temp, "part.attempt-1")),
        OSError(errno.ENOTEMPTY, "Directory not empty", temp),
    ]

    def racing(d):
        if races:
            raise races.pop(0)
        real(d)

    monkeypatch.setattr(shutil, "rmtree", racing)
    c.s._jobs[job].cleanup()
    assert not os.path.exists(temp) and not races and caplog.text == ""


def test_remove_all_outlasts_busy_writers(tmp_path, monkeypatch):
    """remove_all goes on for as long as writers may take to stop, as Go's
    DeleteAll does since a fixed count of tries proved too few (#345)."""
    d = tmp_path / "d"
    d.mkdir()
    tries, real = [], shutil.rmtree

    def busy(p):
        tries.append(p)
        if len(tries) < 200:
            raise OSError(errno.ENOTEMPTY, "Directory not empty", p)
        real(p)

    monkeypatch.setattr(shutil, "rmtree", busy)
    server.remove_all(str(d))
    assert len(tries) == 200 and not d.exists()


def test_remove_all_gives_up(tmp_path, monkeypatch):
    """remove_all stops after REMOVE_FOR seconds, raising the last error;
    a directory gone on the last try is not one."""
    monkeypatch.setattr(server, "REMOVE_FOR", 0.05)
    d = tmp_path / "d"
    d.mkdir()
    tries = []

    def busy(p):
        tries.append(p)
        raise OSError(errno.ENOTEMPTY, "Directory not empty", p)

    monkeypatch.setattr(shutil, "rmtree", busy)
    with pytest.raises(OSError, match="not empty"):
        server.remove_all(str(d))
    assert len(tries) > server.REMOVE_SPIN

    def vanishing(p):
        raise FileNotFoundError(errno.ENOENT, "gone", os.path.join(p, "f"))

    monkeypatch.setattr(shutil, "rmtree", vanishing)
    with pytest.raises(FileNotFoundError):
        server.remove_all(str(d))  # d is still there
    d.rmdir()
    server.remove_all(str(d))  # gone: not an error


def test_job_ids_continue_from_the_highest(new_job):
    c, _, _ = new_job()
    end_active(c.s)
    rec = log_pb2.JobSubmitted(job_id="job-9", job=types_pb2.JobSpec(num_reduce_tasks=1))
    rec.splits.add(uri="file:///x", length=1)
    with c.s._mu:
        c.s._submit(rec, 1.0)
        c.s._end(c.s._active, "", 2.0)
        rec.job_id = "odd"
        c.s._submit(rec, 3.0)
    assert c.s._seq == 10  # job-9, then one more for the odd ID


def test_assign_error_is_internal(new_job, monkeypatch):
    c, w, job = new_job()

    def broken(*_):
        raise ValueError("coordinator: no task")

    monkeypatch.setattr(c.s._jobs[job].tasks, "assign", broken)
    with pytest.raises(Aborted) as e:
        c.request(w)
    assert (e.value.code, e.value.details) == (grpc.StatusCode.INTERNAL, "coordinator: no task")


def test_end_ignores_an_ended_job(new_job):
    c, _, job = new_job()
    j = c.s._jobs[job]
    end_active(c.s, "first")
    with c.s._mu:
        c.s._end(j, "second", 5.0)
    assert c.status(job).error == "first"


# Gaps found by mutation testing.


def test_status_fields(new_job):
    c, w, job = new_job(cfg=Config(now=lambda: 1234.5))
    assert w == "w1"
    c.succeed(w, c.next(w), outputs(0, 1), {"n": 2})
    c.succeed(w, c.next(w), (), {"n": 3})
    st = c.status(job)
    assert st.job_id == job and dict(st.counters.values) == {"n": 5}
    assert st.submitted_at.ToNanoseconds() == st.finished_at.ToNanoseconds() == 1234_500_000_000


def test_expire_records_and_logs(new_job, caplog):
    log = MemLog()
    c, w, _ = new_job(cfg=Config(log=log, worker_timeout=60, now=lambda: 77.0))
    c.next(w)
    c.s.expire(time.monotonic() + 3600)
    assert log.records[-1].worker_lost.worker_id == w
    assert c.s._lost[-1].at == 77.0  # when, by the wall clock
    assert "worker lost: worker w1, 1 tasks reset" in [r.getMessage() for r in caplog.records]

    c, w, _ = new_job(cfg=Config(log=log, worker_timeout=60))
    log.err = OSError("disk full")
    c.s.expire(time.monotonic() + 3600)
    msgs = [r.getMessage() for r in caplog.records]
    assert "logging a lost worker: worker w1: coordinator log: disk full" in msgs


def test_cleanup_logs_the_error(new_job, caplog):
    c, _, job = new_job()
    j = c.s._jobs[job]
    temp = os.path.join(path(j.spec.output), TEMP_DIR)
    os.rmdir(temp)
    with open(temp, "w"):
        pass
    j.cleanup()
    (msg,) = [r.getMessage() for r in caplog.records]
    assert msg.startswith("cleaning up job output: job job-1: [Errno")


def test_backup_goes_to_the_oldest_attempt(tmp_path):
    clock = [100.0]
    c = Coordinator(Server(Config(now=lambda: clock[0])))
    a, b, d = c.register(), c.register(), c.register()
    c.submit(
        program="wordcount",
        inputs=[write(tmp_path / "x", b"a\n" * 4)],
        output=str(tmp_path / "o"),
        num_reduce_tasks=1,
        num_map_tasks=2,
    )
    clock[0] = 200.0
    assert c.next(b).task.index == 0  # task 0 starts later
    clock[0] = 150.0
    assert c.next(a).task.index == 1
    backup = c.next(d)
    assert (backup.task.index, backup.attempt) == (1, 1)


def test_logged_assignment_names_the_attempt(new_job):
    log = MemLog()
    c, w, _ = new_job(cfg=Config(log=log))
    attempt = c.next(w)
    assert log.records[-1].task_assigned.attempt == attempt


def test_reduce_task_carries_the_job_and_skips(new_job):
    c, w, _ = new_job()
    c.succeed(w, c.next(w), outputs(0, 1))
    for _ in range(SKIP_AFTER):
        c.fail(w, c.next(w), failed_record=6)
    r = c.request(w).reduce_task
    assert r.job.program == "wordcount" and list(r.skip_records) == [6]


def test_reduce_tasks_are_never_held_back(tmp_path):
    c = Coordinator(Server(Config(locality_wait=100, locate=lambda s: ["host-a"])))
    a, b = c.register("host-a"), c.register("host-b")
    c.submit(
        program="wordcount",
        inputs=[write(tmp_path / "in")],
        output=str(tmp_path / "o"),
        num_reduce_tasks=1,
    )
    c.succeed(a, c.next(a), outputs(0, 1))
    assert c.request(b).HasField("reduce_task")


@pytest.mark.parametrize(
    ("cfg", "failure", "skip_limit"),
    [
        (Config(), {"fatal": True}, None),
        (Config(max_task_failures=1), {}, None),
        (Config(), {"failed_record": 2}, 0),
    ],
)
def test_failed_job_ends_and_cleans_up(new_job, cfg, failure, skip_limit):
    c, w, job = new_job(cfg=cfg)
    if skip_limit is not None:
        c.s._jobs[job].spec.max_skipped_records = skip_limit
    temp = os.path.join(path(c.s._jobs[job].spec.output), TEMP_DIR)
    for _ in range(SKIP_AFTER if skip_limit is not None else 1):
        assert os.path.isdir(temp)
        c.fail(w, c.next(w), message="boom", **failure)
    st = c.status(job)
    assert st.state == FAILED and st.HasField("finished_at")
    assert not os.path.exists(temp)


def test_a_retried_failure_keeps_the_output(new_job):
    c, w, job = new_job(cfg=Config(max_task_failures=2))
    c.fail(w, c.next(w), message="boom")
    assert c.status(job).state == MAPPING
    assert os.path.isdir(os.path.join(path(c.s._jobs[job].spec.output), TEMP_DIR))


def test_serve_runs_the_monitor():
    server, _, port, stop = serve(
        "127.0.0.1:0", Config(heartbeat_interval=0.02, worker_timeout=0.02)
    )
    try:
        with grpc.insecure_channel(f"127.0.0.1:{port}") as ch:
            stub = coordinator_pb2_grpc.CoordinatorServiceStub(ch)
            w = stub.RegisterWorker(
                coordinator_pb2.RegisterWorkerRequest(worker=types_pb2.WorkerInfo())
            ).worker_id
            deadline = time.time() + 10
            while not stub.Heartbeat(coordinator_pb2.HeartbeatRequest(worker_id=w)).reregister:
                assert time.time() < deadline, "the monitor never expired the worker"
                time.sleep(0.05)
    finally:
        stop.set()
        server.stop(None)


# CodeAnt review findings.


def test_liveness_ignores_the_wall_clock(new_job):
    """Heartbeats are timed by the monotonic clock, so setting the system
    clock forward does not expire a live worker."""
    wall, tick = [1000.0], [5.0]
    c, w, _ = new_job(cfg=Config(worker_timeout=10, now=lambda: wall[0], clock=lambda: tick[0]))
    wall[0] += 3600
    assert c.s.expire(tick[0] + 1) == []
    tick[0] += 20
    assert c.s.expire(tick[0]) == [w]


def test_report_after_failure_changes_nothing(new_job):
    c, w, job = new_job()
    original = c.next(w)
    other = c.register()
    c.fail(other, c.next(other), message="no Map", fatal=True)
    assert not c.succeed(w, original, outputs(0, 1))
    st = c.status(job)
    assert st.state == FAILED and st.map_tasks_completed == 0 and not st.counters.values
    assert st.error == "TASK_KIND_MAP 0 cannot run: no Map"


def test_path_rejects_what_go_rejects():
    with pytest.raises(ValueError) as e:
        path("file:///tmp/input%ZZ")
    assert str(e.value) == 'wire: parse "file:///tmp/input%ZZ": invalid URL escape "%ZZ"'
    with pytest.raises(ValueError, match=r'invalid URL escape "%"$'):
        path("50%")
    with pytest.raises(ValueError) as e:
        path("in\nput")
    assert str(e.value) == 'wire: parse "in\\nput": net/url: invalid control character in URL'
    assert path("file:///a%2Fb") == "/a/b" and path("100%25") == "100%25"
    with pytest.raises(ValueError, match=r'^wire: parse "file://\[::1/x": '):
        path("file://[::1/x")


def test_source_over_the_limit_is_invalid():
    m = types_pb2.JobSpec(program="j", inputs=["/i"], output="/o", num_reduce_tasks=1)
    m.program_source = "é" * (1 << 19)
    assert validate(m) == []
    m.program_source += "x"
    assert validate(m) == [f"wire: j: job file is {(1 << 20) + 1} bytes; the limit is 1 MiB"]


def test_path_keeps_bytes_that_are_not_utf8(tmp_path):
    name = os.fsencode(tmp_path) + b"/\xff"
    try:
        f = open(name, "wb")  # closed by the with below
    except OSError as e:  # macOS's APFS refuses names that are not UTF-8 (#373)
        pytest.skip(f"this filesystem cannot store a file name that is not UTF-8: {e}")
    with f:
        f.write(b"x")
    u = uri(os.fsdecode(name))
    assert u.endswith("/%FF")
    with open(path(u), "rb") as f:
        assert f.read() == b"x"


def test_quoting_matches_go():
    m = types_pb2.JobSpec(inputs=["/i"], output="/o", num_reduce_tasks=1)
    for program, want in [
        ("a\nb", "a\\nb"),
        ('t\tq"\\', 't\\tq\\"\\\\'),
        ("\x01\x7f", "\\x01\\x7f"),
        ("\u00a0\u2028", "\\u00a0\\u2028"),
        ("\U000e0001", "\\U000e0001"),
        ("héllo ☃", "héllo ☃"),
    ]:
        m.program = program
        assert validate(m) == [f'wire: unknown program "{want}"']


def test_empty_and_nul_paths_are_invalid(tmp_path, monkeypatch):
    """file: names no path, and %00 a path no file system takes: both are
    invalid jobs, not a ./_temporary in the coordinator's directory or an
    UNKNOWN status."""
    with pytest.raises(ValueError, match='^wire: "file:///tmp/%00" names a path with a NUL byte$'):
        path("file:///tmp/%00")
    m = types_pb2.JobSpec(program="grep", inputs=["/i"], output="file:", num_reduce_tasks=1)
    assert validate(m) == ["no Output"]
    monkeypatch.chdir(tmp_path)
    inp = write(tmp_path / "in")
    for output in ("file:", "file:///tmp/%00", "file://localhost"):
        req = coordinator_pb2.SubmitJobRequest(
            job=types_pb2.JobSpec(
                program="wordcount", inputs=[inp], output=output, num_reduce_tasks=1
            )
        )
        assert code(Server().SubmitJob, req) == grpc.StatusCode.INVALID_ARGUMENT, output
    assert not (tmp_path / TEMP_DIR).exists()


def test_serve_without_a_log_gives_each_run_its_own_ids():
    """A coordinator without a log numbers from 1 again when restarted. It
    must not give out the last run's IDs: a worker still remembers them,
    and keeps files under a job's ID. A prefix given is kept."""
    ids = []
    for cfg in [None, Config(), Config(id_prefix="x-")]:
        server, coordinator, _, stop = serve("127.0.0.1:0", cfg)
        try:
            ids.append(Coordinator(coordinator).register())
        finally:
            stop.set()
            server.stop(None)
    assert ids[0] != ids[1] and "w1" not in ids[:2]
    assert ids[2] == "x-w1"


@pytest.mark.parametrize("n, want", [(0, "0"), (35, "z"), (36, "10"), (1296, "100")])
def test_base36(n, want):
    assert _base36(n) == want
