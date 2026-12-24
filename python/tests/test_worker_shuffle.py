"""Tests for the worker's shuffle server and client, ported from
go/internal/shuffle."""

import contextlib
import random
import threading
import time
from concurrent import futures
from types import SimpleNamespace

import grpc
import pytest

from mapreduce_reloaded import task
from mapreduce_reloaded.gen.mapreduce.v1 import shuffle_pb2, shuffle_pb2_grpc
from mapreduce_reloaded.scope import Cancelled, Scope
from mapreduce_reloaded.worker import shuffle
from mapreduce_reloaded.worker.shuffle import CHUNK_SIZE, MAX_RETRIES, Clients, Server

DATA = random.Random(1).randbytes(3 * CHUNK_SIZE + 17)


def request(m=0, partition=1, job="job-1", **kw):
    return shuffle_pb2.FetchPartitionRequest(job_id=job, map_index=m, partition=partition, **kw)


@pytest.fixture
def served(tmp_path):
    """The address of a shuffle server that has DATA as map 0's partition 1 of
    job-1."""
    (tmp_path / "job-1").mkdir()
    with open(task.map_output(str(tmp_path / "job-1"), 0, 1), "wb") as f:
        f.write(DATA)
    with Server(str(tmp_path), "127.0.0.1:0") as srv:
        yield f"127.0.0.1:{srv.port}"


@pytest.fixture
def clients(monkeypatch):
    monkeypatch.setattr(shuffle, "BASE_DELAY", 0.001)
    with contextlib.closing(Clients(idle=0.3)) as c:
        yield c


class Flaky(shuffle_pb2_grpc.ShuffleServiceServicer):
    """Serves data in chunks of the given size. It breaks the first fails
    fetches after one chunk, stalls the next stalls before any, or fails every
    fetch at once with down. It records the offset of each fetch."""

    def __init__(self, data=b"0123456789", size=4, fails=0, stalls=0, down=None):
        self.data, self.size, self.fails, self.stalls, self.down = data, size, fails, stalls, down
        self.offsets = []

    def FetchPartition(self, req, context):
        self.offsets.append(req.offset)
        if self.down is not None:
            context.abort(self.down, "down")
        if self.fails:
            self.fails -= 1
            yield shuffle_pb2.FetchPartitionResponse(data=self.data[req.offset :][: self.size])
            context.abort(grpc.StatusCode.UNAVAILABLE, "connection lost")
        if self.stalls:
            self.stalls -= 1
            ended = threading.Event()
            context.add_callback(ended.set)
            ended.wait()
            return
        for i in range(req.offset, len(self.data), self.size):
            yield shuffle_pb2.FetchPartitionResponse(data=self.data[i : i + self.size])


@pytest.fixture
def flaky():
    """Returns a function that serves a Flaky and returns it and its address."""
    servers = []

    def start(**kw):
        srv = grpc.server(futures.ThreadPoolExecutor())
        shuffle_pb2_grpc.add_ShuffleServiceServicer_to_server(f := Flaky(**kw), srv)
        port = srv.add_insecure_port("127.0.0.1:0")
        srv.start()
        servers.append(srv)
        return f, f"127.0.0.1:{port}"

    yield start
    for srv in servers:
        srv.stop(None).wait()


def test_fetch(served, clients):
    for offset in (0, 5, CHUNK_SIZE, len(DATA), len(DATA) + 1):
        with clients.open(served, request(offset=offset)) as r:
            assert r.read() == DATA[offset:], offset


def test_server_errors(served, clients, tmp_path):
    for req, code in (
        (request(m=7), grpc.StatusCode.NOT_FOUND),
        (request(job="job-2"), grpc.StatusCode.NOT_FOUND),
        (request(job=".."), grpc.StatusCode.INVALID_ARGUMENT),
        (request(job="."), grpc.StatusCode.INVALID_ARGUMENT),
        (request(job=""), grpc.StatusCode.INVALID_ARGUMENT),
        (request(job="a/b"), grpc.StatusCode.INVALID_ARGUMENT),
        (request(job="a\\b"), grpc.StatusCode.INVALID_ARGUMENT),
        (request(job="a\0b"), grpc.StatusCode.INVALID_ARGUMENT),
    ):
        with clients.open(served, req) as r, pytest.raises(grpc.RpcError) as e:
            r.read()
        assert e.value.code() == code, req


def test_server_address_in_use(served, tmp_path):
    with pytest.raises(RuntimeError):
        Server(str(tmp_path), served)


def test_many_slow_readers(served, clients):
    """Reducers merge, so they hold a stream open per map output and read
    each a little at a time. The server must serve them all at once, however
    many wait: here none is read to its end before all have begun."""
    readers = [clients.open(served, request()) for _ in range(200)]
    try:
        assert all(r.read(10) == DATA[:10] for r in readers)
        assert all(r.read() == DATA[10:] for r in readers)
    finally:
        for r in readers:
            r.close()


def test_fetch_resumes(flaky, clients):
    """A fetch that breaks resumes where it stopped, so the bytes still
    arrive once each and in order."""
    f, addr = flaky(fails=2)
    with clients.open(addr, request()) as r:
        assert r.read() == f.data
    assert f.offsets == [0, 4, 8]


def test_fetch_resumes_after_a_stall(flaky, clients):
    f, addr = flaky(stalls=1)
    with clients.open(addr, request()) as r:
        assert r.read() == f.data
    assert f.offsets == [0, 0]


@pytest.mark.parametrize(
    "code, calls",
    [
        (grpc.StatusCode.UNAVAILABLE, MAX_RETRIES + 1),
        (grpc.StatusCode.RESOURCE_EXHAUSTED, MAX_RETRIES + 1),
        (grpc.StatusCode.INTERNAL, 1),
    ],
)
def test_fetch_gives_up(flaky, clients, code, calls):
    f, addr = flaky(down=code)
    with clients.open(addr, request()) as r, pytest.raises(grpc.RpcError) as e:
        r.read()
    assert e.value.code() == code and len(f.offsets) == calls


def test_fetch_that_stalls_for_ever_times_out(flaky, clients):
    f, addr = flaky(stalls=MAX_RETRIES + 1)
    with clients.open(addr, request()) as r, pytest.raises(shuffle.IdleError):
        r.read()
    assert len(f.offsets) == MAX_RETRIES + 1


class Call:
    """A call whose data comes when arrived is set, or that ends when it is
    cancelled."""

    def __init__(self):
        self.waited, self.arrived, self.cancelled = (threading.Event() for _ in range(3))

    def __next__(self):
        self.waited.set()
        self.arrived.wait()
        if self.cancelled.is_set():
            raise grpc.RpcError
        return "data"

    def cancel(self):
        self.cancelled.set()
        self.arrived.set()


def test_watchdog_keeps_watching_as_a_late_call_ends(monkeypatch):
    """A merge waits for one map output after another. One whose data comes
    just as the watchdog gives up on it leaves the next one watched."""
    late, stalled = Call(), Call()
    main = threading.current_thread()

    def monotonic():
        if threading.current_thread() is main or late.arrived.is_set():
            return time.monotonic()
        # The watchdog has seen late, whose time is up, but not yet ended it.
        late.arrived.set()
        stalled.waited.wait()
        return time.monotonic() + 1

    monkeypatch.setattr(shuffle, "time", SimpleNamespace(monotonic=monotonic))
    watchdog = shuffle._Watchdog(0.2)
    rescued = threading.Event()
    rescue = threading.Timer(5, lambda: (rescued.set(), stalled.cancel()))
    rescue.start()
    try:
        assert watchdog.receive(late) == "data"
        with pytest.raises(shuffle.IdleError):
            watchdog.receive(stalled)
        assert not rescued.is_set(), "the watchdog never ended the stalled call"
    finally:
        rescue.cancel()
        watchdog.close()


def test_cancel_ends_a_fetch(flaky):
    """Cancelling the attempt ends a fetch that waits for data, or for its
    next retry."""
    with contextlib.closing(Clients(idle=60)) as clients:
        for kw in ({"stalls": 1}, {"down": grpc.StatusCode.UNAVAILABLE}):
            _, addr = flaky(**kw)
            scope = Scope()
            threading.Timer(0.05, scope.cancel).start()
            with clients.open(addr, request(), scope) as r, pytest.raises(Cancelled):
                r.read()


def test_closed_clients_keep_no_connection(served):
    c = Clients()
    with c.open(served, request()) as r:
        assert r.read(3) == DATA[:3]
    c.close()
    with pytest.raises(ValueError):
        c.open(served, request())
