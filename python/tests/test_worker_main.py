"""Tests for python -m mapreduce_reloaded.worker, ported from
go/cmd/worker/main_test.go."""

import os
import runpy
import signal
import socket
import sys
import threading
import time
import urllib.error
import urllib.request

import grpc
import pytest

from mapreduce_reloaded import examples
from mapreduce_reloaded.api import Program, mapper
from mapreduce_reloaded.coordinator.server import Config, serve
from mapreduce_reloaded.gen.mapreduce.v1 import coordinator_pb2, coordinator_pb2_grpc
from mapreduce_reloaded.worker import __main__ as cmd
from mapreduce_reloaded.worker import shuffle

SUCCEEDED = coordinator_pb2.JOB_STATE_SUCCEEDED


def test_parse():
    assert cmd.parse([]) == cmd.Options(
        "localhost:7070", ":7071", "", "", "", "", 1024, "text", "info"
    )
    args = ["-coordinator", "c:1", "--listen=:2", "-advertise", "a:2", "-work-dir", "d"]
    args += [
        "-http",
        ":3",
        "-mr",
        "bin/mr",
        "-min-free-mib",
        "0",
        "-log-format",
        "json",
        "-log-level=warn",
    ]
    assert cmd.parse(args) == cmd.Options(
        "c:1", ":2", "a:2", "d", ":3", "bin/mr", 0, "json", "warn"
    )


@pytest.mark.parametrize(
    "args, code, msg",
    [
        (["-nope"], 2, "unrecognized arguments: -nope"),
        (["extra"], 2, "unrecognized arguments: extra"),
        (["-listen", ""], 2, '-listen "" needs a shared -work-dir'),
        (["-min-free-mib", "-1"], 2, "-min-free-mib is -1"),
        (["-log-format", "xml"], 2, "log format 'xml'"),
        (["-log-level", "loud"], 2, "log level 'loud'"),
        (["-h"], 0, ""),
    ],
)
def test_bad_flags(args, code, msg, capsys):
    with pytest.raises(SystemExit) as e:
        cmd.main(args)
    assert e.value.code == code
    assert msg in capsys.readouterr().err


@pytest.fixture
def coordinator():
    """Returns a function that starts a coordinator, on the given port if any,
    and returns it, its address and a function that stops it."""
    stops = []

    def start(port=0):
        cfg = Config(heartbeat_interval=0.01, worker_timeout=2, retry_after=0.01)
        server, c, port, monitor = serve(f"127.0.0.1:{port}", cfg)

        def stop():
            monitor.set()
            server.stop(None).wait()

        stops.append(stop)
        return c, f"127.0.0.1:{port}", stop

    yield start
    for stop in stops:
        stop()


class Running:
    """cmd.run in a thread; info and metrics are what it says it listens on."""

    def __init__(self, o, grace=10.0):
        self.stopping, ready, self.err = threading.Event(), threading.Event(), None

        def listening(info, metrics):
            self.info, self.metrics = info, metrics
            ready.set()

        def target():
            try:
                cmd.run(o, self.stopping, listening, grace)
            except BaseException as e:
                self.err = e
            ready.set()

        self.thread = threading.Thread(target=target, daemon=True)
        self.thread.start()
        assert ready.wait(10)

    def stop(self):
        self.stopping.set()
        self.thread.join(20)
        assert not self.thread.is_alive()
        if self.err:
            raise self.err


@pytest.fixture
def running():
    workers = []

    def start(*args, **kw):
        workers.append(w := Running(cmd.parse(list(args)), **kw))
        return w

    yield start
    for w in workers:
        w.stopping.set()
        w.thread.join(20)


def eventually(cond):
    deadline = time.monotonic() + 20
    while not (got := cond()):
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.01)
    return got


def submit(stub, tmp_path):
    """Submits word count, and returns the job's ID."""
    (tmp_path / "in.txt").write_bytes(b"a b a\n")
    spec = {"program": "wordcount", "inputs": [str(tmp_path / "in.txt")], "num_reduce_tasks": 1}
    spec["output"] = str(tmp_path / "out")
    return stub.SubmitJob(coordinator_pb2.SubmitJobRequest(job=spec)).job_id


def run_job(address, tmp_path):
    """Runs word count, and returns its output."""
    with grpc.insecure_channel(address) as channel:
        stub = coordinator_pb2_grpc.CoordinatorServiceStub(channel)
        req = coordinator_pb2.GetJobStatusRequest(job_id=submit(stub, tmp_path))
        eventually(lambda: stub.GetJobStatus(req).state == SUCCEEDED)
    return (tmp_path / "out" / "part-r-00000").read_bytes()


def test_shared_work_dir(coordinator, running, tmp_path):
    """With -listen "" a worker serves nothing, and runs jobs from the shared
    -work-dir."""
    _, address, _ = coordinator()
    w = running("-coordinator", address, "-listen", "", "-work-dir", str(tmp_path / "shared"))
    assert w.info.shuffle_address == "" and w.metrics is None
    assert run_job(address, tmp_path) == b"a\t2\nb\t1\n"
    assert (tmp_path / "shared").is_dir()
    w.stop()


def test_advertise_metrics_and_restart(coordinator, running):
    """-advertise is the address the coordinator hears; -http serves
    /metrics; and a worker registers again when its coordinator restarts."""
    c, address, stop = coordinator()
    w = running("-coordinator", address, "-listen", "127.0.0.1:0", "-advertise", "example:7071")
    (seen,) = eventually(lambda: c.status().workers)
    info = seen.worker.info
    assert info.shuffle_address == "example:7071" and info.slots == 1 and info.host
    assert list(info.capabilities.programs) == sorted(examples.NAMES)

    m = running("-coordinator", address, "-listen", "127.0.0.1:0", "-http", "127.0.0.1:0")
    assert m.info.shuffle_address.startswith(f"{info.host}:")
    url = f"http://127.0.0.1:{m.metrics}"

    def registered():
        with urllib.request.urlopen(f"{url}/metrics") as r:
            return b"mr_worker_registrations_total 1\n" in r.read()

    eventually(registered)
    with pytest.raises(urllib.error.HTTPError, match="404"):
        urllib.request.urlopen(f"{url}/")

    stop()
    c, _, _ = coordinator(int(address.rpartition(":")[2]))
    eventually(lambda: len(c.status().workers) == 2)
    w.stop()
    m.stop()


def test_shutdown_ends_the_worker(coordinator, running, tmp_path, monkeypatch):
    """The worker exits when its coordinator says so. Without -work-dir it
    removes its temporary directory then."""
    # gRPC would send what is for this host by name through a proxy, if set.
    monkeypatch.setenv("no_grpc_proxy", f"127.0.0.1,{socket.gethostname()}")
    monkeypatch.setattr(cmd.tempfile, "tempdir", str(tmp_path / "tmp"))
    (tmp_path / "tmp").mkdir()
    c, address, _ = coordinator()
    w = running("-coordinator", address, "-listen", "127.0.0.1:0")
    assert run_job(address, tmp_path) == b"a\t2\nb\t1\n"
    assert len(os.listdir(tmp_path / "tmp")) == 1
    c.shutdown()
    w.thread.join(20)
    assert not w.thread.is_alive() and w.err is None
    assert os.listdir(tmp_path / "tmp") == []


def test_stops_though_user_code_does_not(coordinator, running, tmp_path, monkeypatch):
    """User code that never returns does not keep a stopped worker alive."""
    reached, release = threading.Event(), threading.Event()

    @mapper
    def hang(ctx, key, value):
        reached.set()
        release.wait(60)

    program = Program(hang, examples.programs()["wordcount"].reducer)
    monkeypatch.setitem(examples.programs(), "wordcount", program)
    _, address, _ = coordinator()
    w = running("-coordinator", address, "-listen", "127.0.0.1:0", grace=0.05)
    with grpc.insecure_channel(address) as channel:
        submit(coordinator_pb2_grpc.CoordinatorServiceStub(channel), tmp_path)
    assert reached.wait(20)
    w.stop()
    release.set()


def test_run_errors(running, coordinator, tmp_path):
    """An address in use, or an RPC that fails for good, ends the worker with
    its error."""
    _, address, _ = coordinator()
    w = running("-coordinator", address, "-listen", address)
    with pytest.raises(RuntimeError):
        w.stop()
    # This server is no coordinator, so its answer to registering is final.
    with shuffle.Server(str(tmp_path), "127.0.0.1:0") as srv:
        w = running("-coordinator", f"127.0.0.1:{srv.port}", "-listen", "127.0.0.1:0")
        w.thread.join(20)
        with pytest.raises(grpc.RpcError) as e:
            w.stop()
        assert e.value.code() == grpc.StatusCode.UNIMPLEMENTED


def test_waits_for_a_coordinator(running):
    """A worker may start before its coordinator, and can be stopped then."""
    w = running("-coordinator", "127.0.0.1:1", "-listen", "127.0.0.1:0")
    w.stop()


def test_main(monkeypatch, capsys):
    """main returns 0 after a signal, and 1 with the error run raised."""
    got = []
    monkeypatch.setattr(cmd, "run", lambda o, stop: got.append((o, stop)))
    monkeypatch.setattr(sys, "argv", ["worker", "-listen", ":1"])
    before = {s: signal.getsignal(s) for s in (signal.SIGINT, signal.SIGTERM)}
    try:
        assert cmd.main() == 0
        ((o, stop),) = got
        assert o.listen == ":1" and not stop.is_set()
        signal.raise_signal(signal.SIGTERM)
        assert stop.is_set()

        def fails(o, stop):
            raise RuntimeError("no luck")

        monkeypatch.setattr(cmd, "run", fails)
        assert cmd.main([]) == 1
        assert capsys.readouterr().err.endswith("worker: no luck\n")
    finally:
        for s, h in before.items():
            signal.signal(s, h)


def test_run_as_module(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["worker", "-h"])
    monkeypatch.delitem(sys.modules, "mapreduce_reloaded.worker.__main__")
    with pytest.raises(SystemExit) as e:
        runpy.run_module("mapreduce_reloaded.worker", run_name="__main__")
    assert e.value.code == 0


def script(path, body):
    path.write_text(f"#!/bin/sh\n{body}\n")
    path.chmod(0o755)
    return str(path)


def test_the_mr_flag(coordinator, tmp_path):
    """With -mr the worker says that it runs Go job files, once it has seen
    that the command can (ADR 0029)."""
    _, addr, _ = coordinator()
    mr = script(tmp_path / "mr", 'test "$*" = "udf-host -check"')
    w = Running(cmd.Options(coordinator=addr, listen="127.0.0.1:0", mr=mr))
    assert list(w.info.capabilities.job_file_languages) == ["go", "python"]
    w.stop()
    old = script(tmp_path / "old", "echo mr: unknown command udf-host >&2; exit 1")
    with pytest.raises(ValueError, match="-mr cannot run job files: .*unknown command udf-host"):
        cmd.run(cmd.Options(coordinator=addr, mr=old), threading.Event())
