"""Tests for the Python worker, ported from go/internal/worker: workers in this
process, run by a Python coordinator over localhost sockets. Word count's
output on them must equal local mode's."""

import contextlib
import dataclasses
import errno
import glob
import os
import re
import threading
import time
from concurrent import futures

import grpc
import pytest

from mapreduce_reloaded import examples, local, task, udfhost, wire
from mapreduce_reloaded.api import JobSpec, Program, combiner, mapper, reducer
from mapreduce_reloaded.coordinator.server import Config, serve
from mapreduce_reloaded.examples.wordcount import wc_map, wc_sum
from mapreduce_reloaded.formats import kv
from mapreduce_reloaded.gen.mapreduce.v1 import (
    coordinator_pb2,
    coordinator_pb2_grpc,
    types_pb2,
    udf_pb2,
)
from mapreduce_reloaded.scope import Scope
from mapreduce_reloaded.worker import shuffle
from mapreduce_reloaded.worker import worker as worker_module
from mapreduce_reloaded.worker.worker import Worker, capabilities, failure

SUCCEEDED, FAILED = coordinator_pb2.JOB_STATE_SUCCEEDED, coordinator_pb2.JOB_STATE_FAILED
TEXT = b"".join(b"w%d w%d the\n" % (i % 97, i % 7) for i in range(3000))


class Gate:
    """User code on the first attempt of task 0 waits at a gate."""

    def __init__(self):
        self.reached, self.open = threading.Event(), threading.Event()

    def hold(self, ctx):
        if ctx.task.index == 0 and ctx.task.attempt == 0:
            self.reached.set()
            assert self.open.wait(30)


class Cluster:
    """A Python coordinator, and Python workers each with a work directory and
    a shuffle server of its own."""

    def __init__(self, tmp, programs, cfg):
        self.tmp, self.programs = tmp, examples.programs() | programs
        cfg = dataclasses.replace(cfg, programs=frozenset(self.programs))
        self.server, self.coordinator, port, self.stop_monitor = serve("127.0.0.1:0", cfg)
        self.address = f"127.0.0.1:{port}"
        self.workers = []
        (tmp / "in.txt").write_bytes(TEXT)

    def add(self, share=None, **options):
        """Starts a worker, which serves its map output, or shares the
        directory share if given."""
        i = len(self.workers)
        dir = share or str(self.tmp / f"work-{i}")
        os.makedirs(dir, exist_ok=True)
        info = types_pb2.WorkerInfo(host=f"h{i}", slots=1)
        info.capabilities.CopyFrom(capabilities(self.programs))
        srv = None if share else shuffle.Server(dir, "127.0.0.1:0")
        if srv:
            info.shuffle_address = f"127.0.0.1:{srv.port}"
        w = Running(self.address, dir, info, srv, programs=self.programs, **options)
        self.workers.append(w)
        return w

    def submit(self, program="wordcount", out="out", **change):
        fields = {
            "program": program,
            "inputs": [wire.uri(str(self.tmp / "in.txt"))],
            "output": wire.uri(str(self.tmp / out)),
            "num_reduce_tasks": 3,
            "num_map_tasks": 5,
            "use_combiner": True,
        }
        spec = types_pb2.JobSpec(**(fields | change))
        req = coordinator_pb2.SubmitJobRequest(job=spec)
        return self.workers[0].stub.SubmitJob(req).job_id

    def status(self, job):
        req = coordinator_pb2.GetJobStatusRequest(job_id=job)
        return self.workers[0].stub.GetJobStatus(req)

    def wait(self, job, state=SUCCEEDED):
        eventually(lambda: self.status(job).finished_at.seconds)
        st = self.status(job)
        assert st.state == state, st
        return st

    def attempts(self, job):
        """The attempts of job that ended, by kind."""
        got = [a for a in self.coordinator.status().attempts[job] if a.outcome]
        return {k: [a for a in got if a.kind == k] for k in (1, 2)}

    def close(self):
        self.coordinator.shutdown()
        for w in self.workers:
            w.join()
        self.stop_monitor.set()
        self.server.stop(None).wait()


class Running:
    """A worker running in a thread."""

    def __init__(self, address, dir, info, srv, **options):
        self.channel, self.dir, self.srv = grpc.insecure_channel(address), dir, srv
        self.stub = coordinator_pb2_grpc.CoordinatorServiceStub(self.channel)
        self.worker = Worker(self.stub, dir, info, **options)
        self.scope, self.err = Scope(), None
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self):
        try:
            self.worker.run(self.scope)
        except BaseException as e:
            self.err = e

    def kill(self):
        """Stops the worker as if its machine died."""
        self.scope.cancel()
        self.srv.close()
        self.srv = None

    def join(self):
        self.thread.join(20)
        stuck = self.thread.is_alive()
        self.scope.cancel()
        if self.srv:
            self.srv.close()
        self.channel.close()
        assert not stuck and self.err is None, self.err


def eventually(cond, timeout=30):
    deadline = time.monotonic() + timeout
    while not cond():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.005)


@pytest.fixture
def cluster(tmp_path):
    """Returns a function that starts a cluster with n workers that also have
    programs; the keywords change the coordinator's configuration."""
    clusters = []

    def start(n=1, programs=None, **cfg):
        defaults = {"heartbeat_interval": 0.02, "worker_timeout": 5.0, "retry_after": 0.01}
        c = Cluster(tmp_path, programs or {}, Config(**(defaults | {"backups": False} | cfg)))
        clusters.append(c)
        for _ in range(n):
            c.add()
        return c

    yield start
    for c in clusters:
        c.close()


def files(dir, pattern="part-r-*"):
    got = {}
    for path in glob.glob(os.path.join(dir, pattern)):
        with open(path, "rb") as f:
            got[os.path.basename(path)] = f.read()
    return got


@pytest.fixture
def expected(tmp_path):
    """Checks a job's output, and returns local mode's counters."""

    def check():
        (tmp_path / "local-work").mkdir(exist_ok=True)
        program = examples.programs()["wordcount"]
        spec = JobSpec(program, (str(tmp_path / "in.txt"),), str(tmp_path / "want"), 3, m=5)
        counts = local.run(spec, str(tmp_path / "local-work"))
        assert files(tmp_path / "out") == files(tmp_path / "want")
        assert not (tmp_path / "out" / task.TEMP_DIR).exists()
        return counts

    return check


@pytest.mark.parametrize("codec", ["", "zstd", "snappy"])
@pytest.mark.parametrize("where", ["worker", "storage"])
def test_word_count(cluster, expected, tmp_path, where, codec):
    """The output, the counters and the map output are local mode's, byte for
    byte, wherever the map output waits."""
    c = cluster(3)
    for w in c.workers:
        w.worker.keep_ended_jobs = True
    st = c.wait(c.submit(shuffle=where, intermediate_codec=codec))
    want = expected()
    if not codec:
        assert dict(st.counters.values) == want
        if where == "worker":
            got = {}
            for w in c.workers:
                got |= files(os.path.join(w.dir, st.job_id), "*")
            assert got == files(tmp_path / "local-work", "*.kv")
    assert st.map_tasks_completed == 5 and st.reduce_tasks_completed == 3


def test_every_example_program(cluster, tmp_path):
    """Every program a worker offers runs on it."""
    c = cluster(2)
    for name in examples.NAMES:
        params = {"pattern": "the", "splitters": "w3,w6"}
        job = c.submit(name, out=name, params=params, num_reduce_tasks=1)
        st = c.wait(job)
        assert st.reduce_tasks_completed == 1, name


def test_shared_work_dir(cluster, expected, tmp_path):
    """Workers with no shuffle address read map output from the directory
    they share."""
    c = cluster(0)
    for _ in range(2):
        c.add(share=str(tmp_path / "shared"))
    c.wait(c.submit())
    expected()


def test_failed_attempts_are_retried(cluster, expected):
    """An error that is the machine's, not the record's, only costs an attempt."""

    @mapper
    def flaky(ctx, key, value):
        if ctx.task.index == 1 and ctx.task.attempt < 2 and int(key) % 4 == 0:
            raise ConnectionError(f"boom {ctx.task.attempt}")
        return wc_map(ctx, key, value)

    @reducer
    def full(ctx, key, values):
        if ctx.task.attempt == 0:
            raise OSError(errno.ENOSPC, "disk full")
        return wc_sum(ctx, key, values)

    c = cluster(2, {"flaky": Program(flaky, full, wc_sum)})
    st = c.wait(c.submit("flaky"))
    assert dict(st.counters.values) == expected()


def test_logs_are_reported(cluster):
    """What an attempt's user code logs reaches the coordinator with its
    report, without the worker's own messages."""

    @mapper
    def talks(ctx, key, value):
        if ctx.task.index == 0 and ctx.task.attempt == 0:
            ctx.logger.warning("about to fail on %s", key.decode())
            raise ValueError("told you")
        return wc_map(ctx, key, value)

    c = cluster(1, {"talks": Program(talks, wc_sum)})
    job = c.submit("talks")
    c.wait(job)
    req = coordinator_pb2.GetJobAttemptsRequest(job_id=job)
    first, *rest = c.workers[0].stub.GetJobAttempts(req).attempts
    assert first.outcome == "failed" and "told you" in first.error
    assert first.log.endswith(" WARN about to fail on 0\n") and first.log.count("\n") == 1
    assert rest and all((a.outcome, a.error, a.log) == ("completed", "", "") for a in rest)


def test_bad_records_are_skipped(cluster, tmp_path):
    """A job whose mapper always fails on a record completes without it (§4.6)."""

    @mapper
    def bad(ctx, key, value):
        if key == b"0":
            raise ValueError("bad record")
        return wc_map(ctx, key, value)

    c = cluster(2, {"bad": Program(bad, wc_sum)})
    st = c.wait(c.submit("bad"))
    assert st.counters.values[task.SKIPPED_RECORDS] == 1
    assert st.counters.values[task.MAP_OUTPUT_RECORDS] == 3 * 2999


def test_failure_outside_a_record(cluster):
    """A combiner that raises, or a program that counts nonsense, fails the
    job with its error, and not the worker."""

    @combiner
    def bad(ctx, key, values):
        raise SystemExit("bad combiner \udcff" + "x" * 20_000)

    @mapper
    def miscounts(ctx, key, value):
        ctx.count("n", "many")

    c = cluster(
        1,
        {"bad": Program(wc_map, wc_sum, bad), "nan": Program(miscounts, wc_sum)},
        max_task_failures=1,
    )
    st = c.wait(c.submit("bad"), FAILED)
    assert "bad combiner" in st.error and len(st.error) < 12_000
    c.wait(c.submit("nan", out="out-2"), FAILED)
    c.wait(c.submit(out="out-3"))


def test_worker_loss(cluster, expected):
    """A worker that dies is detected, and its work is done again elsewhere
    (§3.3)."""
    gate = Gate()

    @reducer
    def hang(ctx, key, values):
        gate.hold(ctx)
        return wc_sum(ctx, key, values)

    c = cluster(1, {"hang": Program(wc_map, hang, wc_sum)}, worker_timeout=0.3)
    job = c.submit("hang")
    assert gate.reached.wait(20)
    c.workers[0].kill()
    c.add()
    c.wait(job)
    gate.open.set()
    expected()
    assert len(c.attempts(job)[1]) == 10, "the dead worker's map tasks run again"


def test_storage_shuffle_survives_worker_loss(cluster, expected):
    """With map output in shared storage, no map task runs again (ADR 0026)."""
    gate = Gate()

    @reducer
    def hang(ctx, key, values):
        gate.hold(ctx)
        return wc_sum(ctx, key, values)

    c = cluster(1, {"hang": Program(wc_map, hang, wc_sum)}, worker_timeout=0.3)
    job = c.submit("hang", shuffle="storage")
    assert gate.reached.wait(20)
    c.workers[0].kill()
    c.add()
    c.wait(job)
    gate.open.set()
    expected()
    assert len(c.attempts(job)[1]) == 5


@pytest.mark.parametrize("where", ["worker", "storage"])
@pytest.mark.parametrize("damage", ["remove", "corrupt"])
def test_lost_map_output(cluster, expected, tmp_path, where, damage):
    """A reduce that finds a map output gone or damaged reports it, and the
    map task runs again, though its worker still lives (§3.3)."""
    gate = Gate()

    @reducer
    def hold(ctx, key, values):
        gate.hold(ctx)
        return wc_sum(ctx, key, values)

    c = cluster(1, {"hold": Program(wc_map, hold, wc_sum)})
    job = c.submit("hold", shuffle=where)
    assert gate.reached.wait(20)
    dir = tmp_path / "out" / task.TEMP_DIR if where == "storage" else c.workers[0].dir
    pattern = "map-00002-r-00001*" if where == "storage" else f"{job}/map-00002-r-00001*"
    (path,) = glob.glob(os.path.join(dir, pattern))
    if damage == "remove":
        os.remove(path)
    else:
        with open(path, "r+b") as f:
            f.seek(-5, os.SEEK_END)
            f.write(b"xxxxx")
    gate.open.set()
    c.wait(job)
    expected()
    assert len(c.attempts(job)[1]) == 6


def test_losing_attempt_is_stopped(cluster, expected):
    """The slow attempt of a backed-up task is stopped once its twin
    finishes (§3.6), so its worker is free again."""
    started = threading.Event()

    @mapper
    def slow(ctx, key, value):
        if ctx.task.index == 0 and ctx.task.attempt == 0:
            started.set()
            time.sleep(0.1)  # a minute for the split, unless stopped
        return wc_map(ctx, key, value)

    c = cluster(2, {"slow": Program(slow, wc_sum, wc_sum)}, backups=True)
    began = time.monotonic()
    job = c.submit("slow")
    assert started.wait(20)
    st = c.wait(job)
    expected()
    assert st.backup_wins >= 1
    c.coordinator.shutdown()
    for w in c.workers:
        w.thread.join(20)
    assert time.monotonic() - began < 30


def test_progress(cluster):
    """A running task's progress travels in heartbeats."""
    gate = Gate()

    @mapper
    def m(ctx, key, value):
        if int(key) > 6000:
            gate.hold(ctx)
        return wc_map(ctx, key, value)

    c = cluster(1, {"m": Program(m, wc_sum, wc_sum)})
    job = c.submit("m", num_map_tasks=1)
    assert gate.reached.wait(20)

    def progress():
        return [p for w in c.coordinator.status().workers for p in w.progress.values()]

    eventually(lambda: progress() and progress()[0] > 0)
    assert 0 < progress()[0] < 1
    gate.open.set()
    c.wait(job)


def test_coordinator_forgets_worker(cluster, expected):
    """A worker that was declared dead while it ran a task hears so from its
    next heartbeat, and registers again."""
    c = cluster(1)
    w = c.workers[0]
    eventually(lambda: w.worker.stats.get("registrations") == 1)
    with c.coordinator._mu:
        c.coordinator._workers.expire(time.monotonic() + 60, 5)
    eventually(lambda: w.worker.stats.get("registrations") == 2)
    c.wait(c.submit())
    expected()


def test_ended_jobs_map_output_is_deleted(cluster, monkeypatch):
    monkeypatch.setattr(worker_module, "PRUNE_SLACK", 0.0)
    c = cluster(1)
    job = c.submit()
    c.wait(job)
    w = c.workers[0]
    eventually(lambda: w.worker.stats.get("pruned_jobs") == 1)
    assert os.listdir(w.dir) == [] and w.worker.stats.get("pruned_bytes") > 0


def test_waits_for_disk(cluster, expected):
    """A worker whose disk is nearly full takes no task but stays registered,
    and takes tasks again once there is space."""
    c, free = cluster(0), [5]
    w = c.add(min_free=10, free_bytes=lambda dir: free[0], disk_poll=0.01)
    job = c.submit()
    eventually(lambda: w.worker.stats.get("disk_waits") == 1)
    time.sleep(0.1)
    st = c.status(job)
    assert st.map_tasks_completed == 0 and len(c.coordinator.status().workers) == 1
    free[0] = 10
    c.wait(job)
    expected()


def test_shutdown_while_waiting_for_disk(cluster):
    c = cluster(0)
    w = c.add(min_free=10, free_bytes=lambda dir: 5, disk_poll=0.01)
    eventually(lambda: w.worker.stats.get("disk_waits") == 1)
    c.coordinator.shutdown()
    w.thread.join(10)
    assert not w.thread.is_alive() and w.err is None


def test_unreadable_free_space_does_not_stop_the_worker(cluster):
    def fails(dir):
        raise OSError("statvfs")

    c = cluster(0)
    c.add(min_free=10, free_bytes=fails)
    c.wait(c.submit())


def test_metrics(cluster, expected):
    c = cluster(1)
    c.wait(c.submit())
    want = expected()
    text = c.workers[0].worker.stats.metrics().decode()
    for line in (
        'mr_worker_tasks_total{kind="map",result="ok"} 5',
        'mr_worker_tasks_total{kind="reduce",result="ok"} 3',
        'mr_worker_tasks_total{kind="reduce",result="failed"} 0',
        'mr_worker_task_running{kind="map"} 0',
        f"mr_worker_map_input_bytes_total {want[task.MAP_INPUT_BYTES]}",
        f"mr_worker_map_output_bytes_total {want[task.MAP_OUTPUT_BYTES]}",
        f"mr_worker_shuffle_fetched_bytes_total {want[task.MAP_OUTPUT_BYTES]}",
        f"mr_worker_reduce_output_bytes_total {want[task.REDUCE_OUTPUT_BYTES]}",
        "mr_worker_registrations_total 1",
    ):
        assert line + "\n" in text
    assert "# TYPE mr_worker_tasks_total counter\n" in text


def test_capabilities():
    """A worker offers what it has: these programs, Python job files, those it
    has a host for, and no object storage."""
    got = capabilities(examples.programs())
    assert list(got.programs) == sorted(examples.NAMES)
    assert list(got.job_file_languages) == ["python"] and not got.storage_schemes
    assert list(capabilities({}, go=True).job_file_languages) == ["go", "python"]
    assert list(got.codecs) == kv.available_codecs() == ["none", "zstd", "snappy"]


class Scripted(coordinator_pb2_grpc.CoordinatorServiceServicer):
    """A coordinator that answers requests for tasks from a script, whose
    items are responses or status codes, then says to shut down. It keeps what
    it was sent."""

    def __init__(self, *script, reports=(), register=()):
        self.script, self.reports, self.register = list(script), list(reports), list(register)
        self.registered, self.reported = 0, []

    def RegisterWorker(self, req, ctx):
        self.registered += 1
        if self.register:
            ctx.abort(self.register.pop(0), "no")
        return coordinator_pb2.RegisterWorkerResponse(worker_id=f"w-{self.registered}")

    def RequestTask(self, req, ctx):
        if not self.script:
            return coordinator_pb2.RequestTaskResponse(
                shutdown=coordinator_pb2.ShutdownInstruction()
            )
        item = self.script.pop(0)
        if isinstance(item, grpc.StatusCode):
            ctx.abort(item, "no")
        return item

    def ReportTask(self, req, ctx):
        self.reported.append(req)
        if self.reports:
            ctx.abort(self.reports.pop(0), "no")
        return coordinator_pb2.ReportTaskResponse(accepted=True)


@pytest.fixture
def scripted(tmp_path, monkeypatch):
    """Runs a worker against a Scripted coordinator until it returns."""
    monkeypatch.setattr(worker_module, "DEFAULT_WAIT", 0.01)

    def run(coordinator):
        srv = grpc.server(futures.ThreadPoolExecutor())
        coordinator_pb2_grpc.add_CoordinatorServiceServicer_to_server(coordinator, srv)
        port = srv.add_insecure_port("127.0.0.1:0")
        srv.start()
        try:
            with contextlib.closing(grpc.insecure_channel(f"127.0.0.1:{port}")) as channel:
                stub = coordinator_pb2_grpc.CoordinatorServiceStub(channel)
                Worker(stub, str(tmp_path / "work"), types_pb2.WorkerInfo(host="h")).run(Scope())
        finally:
            srv.stop(None).wait()
        return coordinator

    return run


def map_task(**change):
    spec = {"program": "wordcount", "inputs": ["/in"], "output": "/nowhere", "num_reduce_tasks": 1}
    return coordinator_pb2.RequestTaskResponse(
        map_task={
            "attempt": {"task": {"job_id": "job-1", "index": 0, "kind": "TASK_KIND_MAP"}},
            "job": spec | change,
            "split": {"uri": "/in", "length": 1},
        }
    )


@pytest.mark.parametrize("code", ["UNAVAILABLE", "CANCELLED", "INTERNAL", "NOT_FOUND"])
def test_registers_again(scripted, code):
    """A worker whose coordinator restarts, panics or forgets it registers
    again instead of exiting. A Python coordinator that stops may cancel the
    calls in progress."""
    got = scripted(Scripted(coordinator_pb2.RequestTaskResponse(), grpc.StatusCode[code]))
    assert got.registered == 2


def test_registers_again_when_a_heartbeat_says_so(scripted):
    """The worker does not wait out the time it was told to wait for a task."""

    class Forgetful(Scripted):
        def RegisterWorker(self, req, ctx):
            resp = super().RegisterWorker(req, ctx)
            resp.heartbeat_interval.FromMilliseconds(10)
            return resp

        def Heartbeat(self, req, ctx):
            return coordinator_pb2.HeartbeatResponse(reregister=req.worker_id == "w-1")

    wait = coordinator_pb2.RequestTaskResponse(wait={"retry_after": {"seconds": 60}})
    began = time.monotonic()
    assert scripted(Forgetful(wait)).registered == 2
    assert time.monotonic() - began < 30


def test_other_errors_end_the_worker(scripted):
    with pytest.raises(grpc.RpcError):
        scripted(Scripted(grpc.StatusCode.PERMISSION_DENIED))
    with pytest.raises(grpc.RpcError):
        scripted(Scripted(map_task(), reports=[grpc.StatusCode.PERMISSION_DENIED]))
    with pytest.raises(grpc.RpcError):
        scripted(Scripted(register=[grpc.StatusCode.PERMISSION_DENIED]))


def test_too_many_counters_fail_the_task(scripted, tmp_path, monkeypatch):
    """User code may count each word it sees, and gRPC refuses a report over
    4 MiB: the job must fail with the reason, and not run for ever."""

    @mapper
    def counts(ctx, key, value):
        for i in range(400_000):
            ctx.count(f"word-{i}")
        yield value, b""

    monkeypatch.setattr(examples, "programs", lambda: {"counts": Program(counts, wc_sum)})
    path = tmp_path / "in"
    path.write_text("a")
    m = map_task(program="counts")
    m.map_task.split.uri = f"file://{path}"
    got = scripted(Scripted(m))
    assert got.registered == 1
    assert "counters" in got.reported[0].failure.message


def test_cancelled_job_cannot_touch_the_next(cluster, expected, tmp_path):
    """An attempt of a cancelled job that has not yet heard so commits nothing
    to the output that the next job writes to."""
    gate = Gate()

    @reducer
    def r(ctx, key, values):
        gate.hold(ctx)
        ctx.side_output("late").write(key)
        yield key, b"late"

    # No heartbeat tells the worker.
    c = cluster(programs={"late": Program(wc_map, r)}, heartbeat_interval=60, worker_timeout=3600)
    job = c.submit("late", use_combiner=False)
    assert gate.reached.wait(30)
    c.workers[0].stub.CancelJob(coordinator_pb2.CancelJobRequest(job_id=job))
    next = c.submit()
    gate.open.set()  # the worker takes the next job's tasks after this one
    c.wait(next)
    expected()
    assert not (tmp_path / "out" / "late").exists()


@pytest.mark.parametrize("kind", ["map", "reduce"])
@pytest.mark.parametrize(
    "names",
    # Far too many; and so few too many that only the whole report is too big.
    [[f"{i}-word" for i in range(400_000)], ["x" * (worker_module.MAX_REPORT - 40)]],
    ids=["many", "just too many"],
)
def test_too_many_counters_commit_nothing(scripted, monkeypatch, tmp_path, kind, names):
    """What a failed attempt left would keep the job from running again."""

    @mapper
    def counts(ctx, key, value):
        ctx.side_output("side").write(key)
        for name in names:
            ctx.count(name)
        yield value, b""

    @reducer
    def r(ctx, key, values):
        return counts(ctx, key, b"")

    monkeypatch.setattr(examples, "programs", lambda: {"counts": Program(counts, r)})
    path, out = tmp_path / "in", tmp_path / "out"
    path.write_text("a")
    task.setup(str(out), "job-1")
    # Where each partition is, is part of a map task's report.
    m = map_task(program="counts", output=f"file://{out}", num_reduce_tasks=50)
    if kind == "map":
        m.map_task.split.uri = f"file://{path}"
    else:
        with open(path, "wb") as f, kv.Writer(f) as w:
            w.write(b"a", b"")
        id = {"task": {"job_id": "job-1", "index": 0, "kind": "TASK_KIND_REDUCE"}}
        src = {"uri": f"file://{path}", "size_bytes": path.stat().st_size}
        reduce_task = {"attempt": id, "job": m.map_task.job, "sources": [src]}
        m = coordinator_pb2.RequestTaskResponse(reduce_task=reduce_task)
    (report,) = scripted(Scripted(m)).reported
    assert "the task's report is" in report.failure.message
    assert os.listdir(out) == [task.TEMP_DIR]
    # Neither where a map task's output goes nor where a stored one would.
    assert not [f for d in (tmp_path / "work", out) for f in d.rglob("*") if f.is_file()]


def test_a_report_has_room_for_the_log(scripted, monkeypatch, tmp_path):
    """The log joins the report after the check of its size."""
    length = [worker_module.MAX_REPORT]

    @mapper
    def counts(ctx, key, value):
        ctx.logger.warning("y" * 2 * worker_module.MAX_LOG)
        ctx.count("x" * length[0])
        yield value, b""

    monkeypatch.setattr(examples, "programs", lambda: {"counts": Program(counts, wc_sum)})
    path = tmp_path / "in"
    path.write_text("a")
    m = map_task(program="counts")
    m.map_task.split.uri = f"file://{path}"
    (report,) = scripted(Scripted(m)).reported
    over = int(re.search(r"is (\d+) bytes, over (\d+)", report.failure.message)[1])
    length[0] -= over - worker_module.MAX_REPORT  # the longest that passes
    (report,) = scripted(Scripted(m)).reported
    assert report.HasField("success") and len(report.log) == worker_module.MAX_LOG
    assert report.ByteSize() <= 4 << 20


def test_counter_names_that_are_not_text(scripted, monkeypatch, tmp_path):
    """They do not fail the task."""

    @mapper
    def counts(ctx, key, value):
        ctx.count("caf\udce9", 2)
        yield value, b""

    monkeypatch.setattr(examples, "programs", lambda: {"counts": Program(counts, wc_sum)})
    path = tmp_path / "in"
    path.write_text("a")
    m = map_task(program="counts")
    m.map_task.split.uri = f"file://{path}"
    (report,) = scripted(Scripted(m)).reported
    assert report.success.counters.values["caf\\udce9"] == 2


def test_report_for_an_unknown_job_is_dropped(scripted):
    got = scripted(Scripted(map_task(), map_task(), reports=[grpc.StatusCode.NOT_FOUND]))
    assert len(got.reported) == 2 and got.registered == 1


def test_registering_again_ends_on_cancel(tmp_path):
    """A worker told to stop does not register again."""
    scope = Scope()
    scope.cancel()
    Worker(None, str(tmp_path), types_pb2.WorkerInfo()).run(scope)


@pytest.mark.parametrize("code, lost", [("UNAVAILABLE", True), ("INTERNAL", False)])
def test_fetch_errors(code, lost):
    """Only a fetch that says the output's worker is gone loses the output."""

    class Err(grpc.RpcError):
        def code(self):
            return grpc.StatusCode[code]

        def details(self):
            return "why"

    class Broken:
        def read(self, n):
            raise Err

    src = types_pb2.PartitionLocation(map_index=4, worker_address="w:1")
    with pytest.raises(worker_module.LostOutput if lost else Err) as e:
        list(worker_module._checked(Broken(), src))
    report = worker_module.failure(e.value)
    assert report.HasField("lost_output") is lost
    if lost:
        assert report.message == "map 4 output at w:1: UNAVAILABLE: why"
        assert report.lost_output == src


@pytest.mark.parametrize("fatal", [True, False])
def test_a_failure_of_the_job_files_host_is_as_fatal_as_it_says(fatal):
    e = udfhost.UserError(udf_pb2.UdfFailure(message="why", fatal=fatal))
    assert failure(e).fatal is fatal


@pytest.mark.parametrize(
    "change, fatal, msg",
    [
        ({"program": "nope"}, True, "unknown program"),  # no attempt can run it (#176)
        ({"program_source": "package main"}, False, "job file"),  # a Go worker can
        ({}, False, "/in"),
    ],
)
def test_failure_report(scripted, change, fatal, msg):
    (report,) = scripted(Scripted(map_task(**change))).reported
    assert report.failure.fatal is fatal and msg in report.failure.message
    assert not report.failure.HasField("failed_record")
    assert not report.failure.HasField("lost_output")
