"""Runs a Python job file's functions for a worker in another language (ADR
0029), as a process of its own that lives for one task attempt:

    python -m mapreduce_reloaded.udf

The Go worker starts it, sends it the job file and then batches of records on
standard input, and reads what the functions emit from standard output, in
the messages of proto/mapreduce/v1/udf.proto. The worker keeps everything
else: input, sorting, shuffle, files and retries. go/internal/udfhost holds
the worker's side, and the same host for Go job files.

Standard output carries only messages, so what user code prints goes to
standard error, which the worker adds to its log.
"""

import io
import logging
import os
import struct
import sys
import threading
from collections.abc import Callable, Iterator, Set
from operator import index
from typing import BinaryIO, NoReturn

from mapreduce_reloaded import jobfile
from mapreduce_reloaded.api import Context, Reducer, TaskID
from mapreduce_reloaded.extsort import groups
from mapreduce_reloaded.gen.mapreduce.v1 import types_pb2, udf_pb2
from mapreduce_reloaded.partition import partition

# How much output, or how much of a side file, to gather before sending it.
FLUSH_BYTES = 256 << 10
# What a pair counts for besides its bytes: small ones cost this much to hold.
PAIR_BYTES = 16
# The most bytes a key and its value may have together, as an MRKV file.
MAX_PAIR = 64 << 20
# The most bytes of a reply, which also carries what user code counted and
# logged since the last one: the worker, which must make room for a whole
# reply, takes no longer one.
MAX_REPLY = MAX_PAIR + (32 << 20)
# The most characters of an error's message that are sent.
MAX_FAILURE = 64 << 10

_KINDS = {types_pb2.TASK_KIND_MAP: "map", types_pb2.TASK_KIND_REDUCE: "reduce"}


class ProtocolError(BaseException):
    """The worker is gone, or sent what the protocol does not allow. Not an
    Exception: it may pass through user code, which must not handle it."""


class _Failed(BaseException):
    """The attempt has failed as failure says."""

    def __init__(self, failure: udf_pb2.UdfFailure):
        super().__init__(failure.message)
        self.failure = failure


def serve(requests: BinaryIO, replies: BinaryIO) -> int:
    """Answers a worker's requests until there are no more. Returns the exit
    status: 1 if the attempt failed, which the last reply says."""
    return _Host(requests, replies).serve()


class _Host:
    def __init__(self, requests: BinaryIO, replies: BinaryIO):
        self._requests, self._replies = requests, replies
        # What the next reply will carry, besides output.
        self._pending = udf_pb2.UdfReply()
        self._side_bytes = 0
        self._side: dict[str, BinaryIO] = {}
        self._counts: dict[str, int] = {}
        self._mu = threading.Lock()  # user code may count in threads of its own

    # --- Messages

    def _receive(self, optional: bool = False) -> udf_pb2.UdfRequest | None:
        """Reads a request. At the end of them it returns None if optional."""
        head = self._requests.read(4)
        if not head and optional:
            return None
        if len(head) == 4:
            size = struct.unpack(">I", head)[0]
            data = self._requests.read(size)
            if len(data) == size:
                return udf_pb2.UdfRequest.FromString(data)
        raise ProtocolError("the worker closed the connection")

    def _send(self, reply: udf_pb2.UdfReply) -> None:
        data = reply.SerializeToString()
        if len(data) > MAX_REPLY:
            why = f"the job's functions sent too much at once: a message of {len(data)} bytes"
            raise _Failed(udf_pb2.UdfFailure(message=f"{why}; the most is {MAX_REPLY}"))
        try:
            self._replies.write(struct.pack(">I", len(data)) + data)
            self._replies.flush()
        except OSError as e:
            raise ProtocolError(f"the worker closed the connection: {e}") from e

    def _reply(self, **fields) -> udf_pb2.UdfReply:
        """Returns a reply with fields and everything pending."""
        reply, self._pending = self._pending, udf_pb2.UdfReply()
        self._side_bytes = 0
        with self._mu:
            for name, n in self._counts.items():
                reply.counters[text(name)] = (n + 2**63) % 2**64 - 2**63  # wraps, as Go's do
            self._counts.clear()
        reply.MergeFrom(udf_pb2.UdfReply(**fields))
        return reply

    def _exchange(self, reply: udf_pb2.UdfReply, want: str):
        """Sends reply and returns the answer, a want request. A call that
        comes first runs to its end inside the current one."""
        while True:
            self._send(reply)
            req = self._receive()
            kind = req.WhichOneof("request")
            if kind == want:
                return getattr(req, want)
            if kind != "call":
                raise ProtocolError(f"got {kind}; want {want}")
            reply = self._run(req.call)

    def _input(self) -> Iterator[tuple[bytes, bytes]]:
        """Yields the current call's records, read as they are used."""
        last = False
        while not last:
            m = self._exchange(self._reply(more_input=udf_pb2.UdfMoreInput()), "records")
            yield from zip(m.keys, m.values, strict=True)
            last = m.last

    def _skipped(self, n: int, skip: Set[int]) -> bool:
        """Reports whether to skip record or group n, and if so counts it."""
        if n in skip:
            self._count("skipped.records", 1)
        return n in skip

    # --- The attempt

    def serve(self) -> int:
        try:
            req = self._receive()
            if req.WhichOneof("request") != "start":
                raise ProtocolError(f"got {req.WhichOneof('request')}; want start")
            reply = self._start(req.start)
            while True:
                self._send(reply)
                req = self._receive(optional=True)
                if req is None:
                    return 0
                if req.WhichOneof("request") != "call":
                    raise ProtocolError(f"got {req.WhichOneof('request')}; want call")
                reply = self._run(req.call)
        except _Failed as e:
            # Its output is no use now, but its log says how it came to fail.
            e.failure.message = e.failure.message[:MAX_FAILURE]
            try:
                self._send(udf_pb2.UdfReply(failure=e.failure, logs=self._pending.logs))
            except _Failed:  # the log is too much
                self._send(udf_pb2.UdfReply(failure=e.failure))
            return 1

    def _start(self, start: udf_pb2.UdfStart) -> udf_pb2.UdfReply:
        job, id = start.job, start.attempt
        try:
            self._program = jobfile.load(job.python_source)
        except ValueError as e:
            message = text(f"{job.program}: {e}")
            raise _Failed(udf_pb2.UdfFailure(message=message, fatal=True)) from e
        except (OSError, MemoryError) as e:
            _fail(e)
        own = self._program.partitioner is not partition and not job.partitioner
        self._partition = self._program.partitioner if own else None
        self._r = job.num_reduce_tasks
        logger = logging.Logger("mapreduce_reloaded.job")
        logger.addHandler(_Logs(lambda log: self._pending.logs.append(log)))
        self._ctx = Context(
            TaskID(_KINDS.get(id.task.kind, ""), id.task.index, id.attempt),
            params=job.params,
            input=start.input.decode(errors="surrogateescape"),
            logger=logger,
            on_count=self._count,
            on_side_output=self._side_output,
        )
        combiner = self._program.combiner is not None and job.use_combiner
        return self._reply(ready=udf_pb2.UdfReady(has_combiner=combiner))

    def _run(self, call: udf_pb2.UdfCall) -> udf_pb2.UdfReply:
        """Runs a call to its end, and returns its last reply."""
        out, function, skip = _Output(self), call.function, frozenset(call.skip)
        if function == udf_pb2.UDF_FUNCTION_MAP:
            self._map(out, skip)
        elif function == udf_pb2.UDF_FUNCTION_COMBINE and self._program.combiner is not None:
            self._combine(self._program.combiner, out)
        elif function == udf_pb2.UDF_FUNCTION_REDUCE:
            self._reduce(out, skip)
        else:
            raise ProtocolError(f"unknown function {function}")
        for f in self._side.values():
            if not f.closed:
                f.flush()
        return self._reply(done=udf_pb2.UdfDone(), **out.take())

    def _map(self, out: "_Output", skip: Set[int]) -> None:
        mapper, ctx, own, r = self._program.mapper, self._ctx, self._partition, self._r
        n: int | None = None
        try:
            for n, (key, value) in enumerate(self._input()):  # noqa: B007
                if self._skipped(n, skip):
                    continue
                for k, v in mapper(ctx, key, value):
                    if own is not None:
                        p = own(k, r)
                        if not 0 <= p < r:
                            why = f"the partitioner returned {p}; there are {r} partitions"
                            raise ValueError(why)
                        out.partitions.append(index(p))  # it may be a bool, but not a fraction
                    out.add(k, v)
        except BaseException as e:
            _fail(e, n)

    def _combine(self, combiner: Reducer, out: "_Output") -> None:
        try:
            for key, values in groups(self._input()):
                for k, v in combiner(self._ctx, key, values):
                    if k != key:
                        raise ValueError(f"combiner emitted key {k!r} while combining {key!r}")
                    out.add(k, v)
        except BaseException as e:
            _fail(e)

    def _reduce(self, out: "_Output", skip: Set[int]) -> None:
        n: int | None = None
        try:
            for n, (key, values) in enumerate(groups(self._input())):  # noqa: B007
                if self._skipped(n, skip):
                    continue
                for k, v in self._program.reducer(self._ctx, key, values):
                    out.add(k, v)
        except BaseException as e:
            _fail(e, n)

    # --- What user code reaches through its context

    def _count(self, name: str, delta: int) -> None:
        with self._mu:
            self._counts[name] = self._counts.get(name, 0) + delta

    def _side_output(self, name: str) -> BinaryIO:
        if not name or name != os.path.basename(name) or name.startswith((".", "_", "part-")):
            raise ValueError(f"bad side output name {name!r}")
        if name not in self._side:
            raw = _SideOutput(lambda data: self._write_side(name, data))
            raw.write(b"")  # the file exists even if nothing is written to it
            self._side[name] = io.BufferedWriter(raw, max(1, FLUSH_BYTES))
        return self._side[name]

    def _write_side(self, name: str, data: bytes) -> None:
        self._pending.side_outputs.add(name=name, data=data)
        self._side_bytes += len(data)
        if self._side_bytes >= FLUSH_BYTES:
            # Without the output gathered so far, so that no combine call can
            # come back while user code is inside a write.
            self._exchange(self._reply(), "proceed")


def _fail(e: BaseException, record: int | None = None) -> NoReturn:
    """Raises e as the end of the attempt, in the user code for record. Errors
    that are the machine's do not name it: after a full disk the record must
    be retried and never skipped (§4.6)."""
    if isinstance(e, (ProtocolError, _Failed)):
        raise e
    if isinstance(e, (OSError, MemoryError, KeyboardInterrupt)):
        record = None
    message = f"{type(e).__name__}: {e}" if str(e) else type(e).__name__
    raise _Failed(udf_pb2.UdfFailure(message=text(message), record=record)) from e


def text(s: str) -> str:
    """Returns s without what a protobuf string cannot hold."""
    return s.encode(errors="backslashreplace").decode()


class _Output:
    """What a call emits, sent on as it grows."""

    def __init__(self, host: _Host):
        self._host = host
        self.partitions: list[int] = []
        self._keys: list[bytes] = []
        self._values: list[bytes] = []
        self._size = 0

    def add(self, key: bytes, value: bytes) -> None:
        if (n := len(key) + len(value)) > MAX_PAIR:
            # Not an error of this record, which would then be skipped, and
            # leave the output without it.
            why = f"a key and its value have {n} bytes; the most is {MAX_PAIR}"
            raise _Failed(udf_pb2.UdfFailure(message=why))
        self._keys.append(key)
        self._values.append(value)
        self._size += len(key) + len(value) + PAIR_BYTES
        if self._size >= FLUSH_BYTES:
            self._host._exchange(self._host._reply(**self.take()), "proceed")

    def take(self) -> dict[str, list]:
        """Returns what was gathered, as fields of a reply, and forgets it."""
        fields = {"keys": self._keys, "values": self._values, "partitions": self.partitions}
        self._keys, self._values, self.partitions, self._size = [], [], [], 0
        return fields


class _SideOutput(io.RawIOBase):
    def __init__(self, write: Callable[[bytes], None]):
        self._write = write

    def writable(self) -> bool:
        return True

    def write(self, data) -> int:
        # Much data goes in pieces, as a reply has a limit: the buffer over
        # this file writes the rest next.
        data = bytes(data[:FLUSH_BYTES])
        self._write(data)
        return len(data)


class _Logs(logging.Handler):
    """Passes on each log record as a message."""

    def __init__(self, add: Callable[[udf_pb2.UdfLog], object]):
        super().__init__()
        self._add = add

    def emit(self, record: logging.LogRecord) -> None:
        level = "debug"
        for floor, name in ((logging.INFO, "info"), (30, "warn"), (logging.ERROR, "error")):
            if record.levelno >= floor:
                level = name
        try:
            message = self.format(record)
        except Exception:  # a bad logging call: user code must not see it
            self.handleError(record)
            return
        self._add(udf_pb2.UdfLog(level=level, message=text(message)))


def main() -> int:
    """Serves the worker on the standard streams, which it first takes away
    from user code: that reads nothing, and prints to standard error. With
    -check it only says, by its exit status, that it can start."""
    if sys.argv[1:] == ["-check"]:
        return 0
    requests, replies = os.fdopen(os.dup(0), "rb"), os.fdopen(os.dup(1), "wb")
    null = os.open(os.devnull, os.O_RDONLY)
    os.dup2(null, 0)
    os.close(null)
    os.dup2(2, 1)

    def let_go() -> None:
        for f in (requests, replies):
            os.dup2(2, f.fileno(), inheritable=False)

    # A process that user code forks must not hold the worker's pipes open: the
    # worker would not see this one die.
    os.register_at_fork(after_in_child=let_go)
    sys.stdout.reconfigure(line_buffering=True)
    try:
        return serve(requests, replies)
    except ProtocolError as e:
        print(f"mapreduce_reloaded.udf: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
