"""Moves map output from the worker that wrote it to the reducers that need it
(§3.1 step 5), mirroring go/internal/shuffle: every worker runs a Server over
its own work directory, and reducers read through Clients.
"""

import asyncio
import io
import os
import threading
import time
from collections.abc import Callable
from contextlib import suppress

import grpc

from mapreduce_reloaded import task
from mapreduce_reloaded.gen.mapreduce.v1 import shuffle_pb2, shuffle_pb2_grpc
from mapreduce_reloaded.scope import Scope

# The most data one FetchPartition message carries, well under gRPC's 4 MiB
# message limit. It bounds the memory each fetch uses.
CHUNK_SIZE = 64 << 10

# Retry policy for a fetch: after a transient error the reader reconnects,
# resuming at the bytes it already has, up to MAX_RETRIES times in a row. It
# waits BASE_DELAY seconds before the first, doubled for each further one.
MAX_RETRIES = 4
BASE_DELAY = 0.1

# Ends a fetch attempt that receives nothing for this many seconds, as from a
# frozen worker or a dead connection. It counts as a transient error.
IDLE_TIMEOUT = 30.0

_TRANSIENT = frozenset(
    [
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.RESOURCE_EXHAUSTED,
        grpc.StatusCode.ABORTED,
        grpc.StatusCode.DEADLINE_EXCEEDED,
        # A call the watchdog ended just as its data came; one that the
        # attempt's scope ended is not retried.
        grpc.StatusCode.CANCELLED,
    ]
)


class _Servicer(shuffle_pb2_grpc.ShuffleServiceServicer):
    """Serves the map output under a worker's work directory, laid out as
    <dir>/<job>/ by the worker."""

    def __init__(self, dir: str):
        self._dir = dir

    async def FetchPartition(self, req, context):
        """Streams one map output file from the requested offset."""
        job = req.job_id
        if job in ("", ".", "..") or any(c in job for c in "/\\\0"):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"bad job id {job!r}")
        path = task.map_output(os.path.join(self._dir, job), req.map_index, req.partition)
        try:
            f = open(path, "rb")
        except FileNotFoundError:
            what = f"job {job} map {req.map_index} partition {req.partition}"
            await context.abort(grpc.StatusCode.NOT_FOUND, f"no output for {what}")
        with f:
            # An offset past any file's end reads nothing, as past this one's.
            f.seek(min(req.offset, 1 << 62))
            while data := f.read(CHUNK_SIZE):
                yield shuffle_pb2.FetchPartitionResponse(data=data)


class Server:
    """Serves the map output under dir on address until closed; port is the
    port it listens on. Raises RuntimeError if it cannot listen.

    It runs on an event loop of its own thread. A reducer merges, so it holds
    a stream open for every map output of its partition and reads each a little
    at a time; a server with a thread per stream would run out of threads with
    every one waiting for a reader that waits for another stream."""

    def __init__(self, dir: str, address: str):
        self.port = 0
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        self._thread.start()
        try:
            self._server = self._run(self._start(dir, address))
        except BaseException:
            self._end_loop()
            raise

    async def _start(self, dir: str, address: str) -> grpc.aio.Server:
        # Without so_reuseport an address in use is an error, as in Go.
        server = grpc.aio.server(options=[("grpc.so_reuseport", 0)])
        shuffle_pb2_grpc.add_ShuffleServiceServicer_to_server(_Servicer(dir), server)
        self.port = server.add_insecure_port(address)
        await server.start()
        return server

    def _run(self, coroutine):
        return asyncio.run_coroutine_threadsafe(coroutine, self._loop).result()

    def _end_loop(self) -> None:
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join()
        self._loop.close()

    def close(self) -> None:
        """Stops serving at once, ending the fetches in progress."""
        self._run(self._server.stop(None))
        self._end_loop()

    def __enter__(self) -> "Server":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


class IdleError(Exception):
    """A fetch received nothing for IDLE_TIMEOUT."""


class _Watchdog:
    """Cancels a call that a thread has waited on for too long. A receive has
    no timeout of its own in Python's gRPC. One thread watches the only
    receive a worker makes at a time, so watching it costs two assignments
    rather than a timer thread for every chunk."""

    def __init__(self, timeout: float):
        self._timeout = timeout
        self._watched: tuple[float, grpc.Call] | None = None  # set only by receive
        self._expired: grpc.Call | None = None  # the last call cancelled; set only by _watch
        self._stop = threading.Event()
        threading.Thread(target=self._watch, daemon=True).start()

    def receive(self, call) -> shuffle_pb2.FetchPartitionResponse:
        """Returns the next message of call. Raises StopIteration at its end,
        and IdleError, cancelling it, if none comes in time."""
        self._watched = (time.monotonic() + self._timeout, call)
        try:
            return next(call)
        except grpc.RpcError:
            if self._expired is call:
                raise IdleError(f"shuffle: no data for {self._timeout:g}s") from None
            raise
        finally:
            self._watched = None

    def _watch(self) -> None:
        while not self._stop.wait(min(1.0, self._timeout / 4)):
            watched = self._watched
            if watched is not None and time.monotonic() > watched[0]:
                self._expired = watched[1]  # tells receive why its call ended
                watched[1].cancel()

    def close(self) -> None:
        self._stop.set()


class Clients:
    """Reads map output from other workers, over one connection to each. Only
    one thread at a time may read."""

    def __init__(self, idle: float = IDLE_TIMEOUT):
        self._channels: dict[str, grpc.Channel] = {}
        self._watchdog = _Watchdog(idle)
        self._closed = False

    def open(
        self,
        address: str,
        req: shuffle_pb2.FetchPartitionRequest,
        scope: Scope | None = None,
        fetched: Callable[[int], object] = lambda n: None,
    ) -> io.BufferedReader:
        """Returns a reader of the file req names, from req.offset, on the
        worker at address. The file is fetched as it is read, and fetched is
        called with the size of each chunk. Reading raises grpc.RpcError or
        IdleError if the file cannot be fetched, and Cancelled once scope is
        cancelled. Closing the reader ends any fetch in progress."""
        if self._closed:
            raise ValueError("shuffle: the clients are closed")
        if address not in self._channels:
            self._channels[address] = grpc.insecure_channel(address)
        stub = shuffle_pb2_grpc.ShuffleServiceStub(self._channels[address])
        raw = _Reader(stub, req, scope or Scope(), self._watchdog, fetched)
        return io.BufferedReader(raw, CHUNK_SIZE)

    def close(self) -> None:
        """Closes every connection."""
        self._closed = True
        self._watchdog.close()
        for channel in self._channels.values():
            channel.close()
        self._channels.clear()


class _Reader(io.RawIOBase):
    """Reads one map output file from the worker that holds it. It is a single
    contiguous stream, however many times it reconnects, so the file's
    checksums still cover everything read."""

    def __init__(self, stub, req, scope: Scope, watchdog: _Watchdog, fetched):
        self._stub, self._scope = stub, scope
        self._watchdog, self._fetched = watchdog, fetched
        self._req = shuffle_pb2.FetchPartitionRequest()
        self._req.CopyFrom(req)  # its offset is the next byte wanted
        self._call: grpc.Call | None = None
        self._forget: Callable[[], None] = lambda: None
        self._buf = memoryview(b"")
        self._failures = 0

    def readable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        while not self._buf:
            try:
                self._buf = memoryview(self._receive())
            except StopIteration:
                return 0
            except (grpc.RpcError, IdleError) as e:
                self._end_call()
                self._retry(e)
        n = min(len(b), len(self._buf))
        b[:n], self._buf = self._buf[:n], self._buf[n:]
        return n

    def _receive(self) -> bytes:
        """Returns the next chunk, starting a fetch if none is in progress."""
        self._scope.check()
        if self._call is None:
            self._call = self._stub.FetchPartition(self._req)
            self._forget = self._scope.on_cancel(self._call.cancel)
        data = self._watchdog.receive(self._call).data
        self._req.offset += len(data)
        self._failures = 0
        self._fetched(len(data))
        return data

    def _retry(self, e: Exception) -> None:
        """Waits before the next attempt, or raises e if it is not transient
        or the retries are used up."""
        self._scope.check()  # the call may have ended because of it
        if self._failures == MAX_RETRIES or not (
            isinstance(e, IdleError) or e.code() in _TRANSIENT
        ):
            raise e
        self._scope.wait(BASE_DELAY * 2**self._failures)
        self._failures += 1

    def _end_call(self) -> None:
        if self._call is not None:
            self._forget()
            with suppress(Exception):
                self._call.cancel()
            self._call = None

    def close(self) -> None:
        if not self.closed:
            self._end_call()
        super().close()
