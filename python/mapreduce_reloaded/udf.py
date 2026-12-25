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
from collections.abc import Callable, Iterable, Iterator
from typing import BinaryIO, NoReturn

from mapreduce_reloaded import jobfile
from mapreduce_reloaded.api import Context, Reducer, TaskID
from mapreduce_reloaded.gen.mapreduce.v1 import types_pb2, udf_pb2
from mapreduce_reloaded.partition import partition

# How much output, or how much of a side file, to gather before sending it.
FLUSH_BYTES = 256 << 10
# What a pair counts for besides its bytes: small ones cost this much to hold.
PAIR_BYTES = 16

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
        try:
            self._replies.write(struct.pack(">I", len(data)) + data)
            self._replies.flush()
        except OSError as e:
            raise ProtocolError(f"the worker closed the connection: {e}") from e

    def _reply(self, **fields) -> udf_pb2.UdfReply:
        """Returns a reply with fields and everything pending."""
        reply, self._pending = self._pending, udf_pb2.UdfReply()
        self._side_bytes = 0
        for name, n in self._counts.items():
            reply.counters[name] = (n + 2**63) % 2**64 - 2**63  # wraps, as Go's do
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
            reply = self._run(req.call.function)

    def _more(self) -> udf_pb2.UdfRecords:
        return self._exchange(self._reply(more_input=udf_pb2.UdfMoreInput()), "records")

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
                reply = self._run(req.call.function)
        except _Failed as e:
            # Its output is no use now, but its log says how it came to fail.
            self._send(udf_pb2.UdfReply(failure=e.failure, logs=self._pending.logs))
            return 1

    def _start(self, start: udf_pb2.UdfStart) -> udf_pb2.UdfReply:
        job, id = start.job, start.attempt
        try:
            self._program = jobfile.load(job.program_source)
        except ValueError as e:
            message = _text(f"{job.program}: {e}")
            raise _Failed(udf_pb2.UdfFailure(message=message, fatal=True)) from e
        own = self._program.partitioner is not partition and not job.partitioner
        self._partition = self._program.partitioner if own else None
        self._r = job.num_reduce_tasks
        logger = logging.Logger("mapreduce_reloaded.job")
        logger.addHandler(_Logs(lambda log: self._pending.logs.append(log)))
        self._ctx = Context(
            TaskID(_KINDS.get(id.task.kind, ""), id.task.index, id.attempt),
            params=job.params,
            input=start.input,
            logger=logger,
            on_count=self._count,
            on_side_output=self._side_output,
        )
        combiner = self._program.combiner is not None and job.use_combiner
        return self._reply(ready=udf_pb2.UdfReady(has_combiner=combiner))

    def _run(self, function: int) -> udf_pb2.UdfReply:
        """Runs a call to its end, and returns its last reply."""
        out = _Output(self)
        if function == udf_pb2.UDF_FUNCTION_MAP:
            self._map(out)
        elif function == udf_pb2.UDF_FUNCTION_COMBINE and self._program.combiner is not None:
            self._combine(self._program.combiner, out)
        elif function == udf_pb2.UDF_FUNCTION_REDUCE:
            self._reduce(out)
        else:
            raise ProtocolError(f"unknown function {function}")
        for f in self._side.values():
            f.flush()
        return self._reply(done=udf_pb2.UdfDone(), **out.take())

    def _map(self, out: "_Output") -> None:
        mapper, ctx, own, r = self._program.mapper, self._ctx, self._partition, self._r
        n: int | None = None
        try:
            last = False
            while not last:
                records = self._more()
                last = records.last
                pairs = zip(records.keys, records.values, strict=True)
                for n, (key, value) in enumerate(pairs, records.first):  # noqa: B007
                    if own is None:
                        for k, v in mapper(ctx, key, value):
                            out.add(k, v)
                    else:
                        for k, v in mapper(ctx, key, value):
                            p = own(k, r)
                            if not 0 <= p < r:
                                why = f"the partitioner returned {p}; there are {r} partitions"
                                raise _Failed(udf_pb2.UdfFailure(message=why))
                            out.partitions.append(p)
                            out.add(k, v)
        except BaseException as e:
            _fail(e, n)

    def _combine(self, combiner: Reducer, out: "_Output") -> None:
        try:
            for _, key, values in _groups(self._more):
                for k, v in combiner(self._ctx, key, values):
                    if k != key:
                        raise ValueError(f"combiner emitted key {k!r} while combining {key!r}")
                    out.add(k, v)
        except BaseException as e:
            _fail(e)

    def _reduce(self, out: "_Output") -> None:
        n: int | None = None
        try:
            for n, key, values in _groups(self._more):  # noqa: B007
                for k, v in self._program.reducer(self._ctx, key, values):
                    out.add(k, v)
        except BaseException as e:
            _fail(e, n)

    # --- What user code reaches through its context

    def _count(self, name: str, delta: int) -> None:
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
    raise _Failed(udf_pb2.UdfFailure(message=_text(message), record=record)) from e


def _text(s: str) -> str:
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


def _groups(
    more: Callable[[], udf_pb2.UdfRecords],
) -> Iterator[tuple[int, bytes, Iterable[bytes]]]:
    """Yields each key group's number, key and values, which it reads as they
    are used: a group may span any number of the messages more returns."""
    chunk, i, at = more(), 0, 0

    def values() -> Iterator[bytes]:
        nonlocal chunk, i, at
        while True:
            count = chunk.counts[i]
            yield from chunk.values[at : at + count]
            i, at = i + 1, at + count
            if i < len(chunk.keys) or chunk.last:
                return
            chunk, i, at = more(), 0, 0
            if not chunk.continues:
                return

    while True:
        while i == len(chunk.keys):
            if chunk.last:
                return
            chunk, i, at = more(), 0, 0
        group = values()
        yield chunk.first + i, chunk.keys[i], group
        for _ in group:  # what the function left
            pass


class _SideOutput(io.RawIOBase):
    def __init__(self, write: Callable[[bytes], None]):
        self._write = write

    def writable(self) -> bool:
        return True

    def write(self, data) -> int:
        data = bytes(data)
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
        self._add(udf_pb2.UdfLog(level=level, message=_text(self.format(record))))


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
    sys.stdout.reconfigure(line_buffering=True)
    try:
        return serve(requests, replies)
    except ProtocolError as e:
        print(f"mapreduce_reloaded.udf: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
