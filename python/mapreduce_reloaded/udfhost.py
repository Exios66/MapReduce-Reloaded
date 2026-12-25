"""Runs a job file's functions in a process of their own, the host, when they
are not in Python (ADR 0029), mirroring the worker's side of
go/internal/udfhost: a Python worker runs Go job files with mr udf-host.

The two sides exchange the messages of proto/mapreduce/v1/udf.proto over the
host's standard input and output, in turns and many records at a time. udf.py
is the host for Python job files, which Go workers start.
"""

import codecs
import logging
import os
import signal
import struct
import subprocess
import threading
from collections import deque
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager, suppress
from functools import partial

from mapreduce_reloaded.api import Context, Mapper, Pair, Program, Reducer
from mapreduce_reloaded.gen.mapreduce.v1 import types_pb2, udf_pb2
from mapreduce_reloaded.partition import partition
from mapreduce_reloaded.scope import Scope

# The functions a host can be called for.
MAP = udf_pb2.UDF_FUNCTION_MAP
COMBINE = udf_pb2.UDF_FUNCTION_COMBINE
REDUCE = udf_pb2.UDF_FUNCTION_REDUCE

# How much input to gather before sending it, in bytes, and what a record
# counts for besides its own.
FLUSH_BYTES = 256 << 10
PAIR_BYTES = 16

# The most bytes of a reply, as the hosts': the worker makes no room for more.
MAX_REPLY = 96 << 20

# How long a host whose work is done may take to exit, in seconds.
EXIT_GRACE = 5.0
# How long to wait for the last of its log once it has exited, which a process
# it started may still hold open.
LOG_GRACE = 1.0
CHECK_TIMEOUT = 30.0

# The most bytes of a line on the host's standard error that are logged as one.
MAX_LINE = 64 << 10

# How many of the host's last lines, and characters of each, an error quotes.
TAIL_LINES, TAIL_CHARS = 20, 200

_KINDS = {"map": types_pb2.TASK_KIND_MAP, "reduce": types_pb2.TASK_KIND_REDUCE}
_LEVELS = {"debug": logging.DEBUG, "warn": logging.WARNING, "error": logging.ERROR}


class HostError(Exception):
    """The host did not start, ended early or broke the protocol."""


class UserError(Exception):
    """An error of the job file. record is the input record or key group whose
    function crashed, if one did (§4.6); fatal says that the file does not
    load, so that no attempt can succeed."""

    def __init__(self, failure: udf_pb2.UdfFailure):
        super().__init__(failure.message)
        self.record = failure.record if failure.HasField("record") else None
        self.fatal = failure.fatal


def command(mr: str) -> list[str]:
    """Returns the command that starts the host for Go job files, given the
    path of the mr command."""
    return [mr, "udf-host"]


def check(command: Sequence[str]) -> None:
    """Raises ValueError unless command starts a host."""
    try:
        p = subprocess.run(
            [*command, "-check"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=CHECK_TIMEOUT,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as e:
        raise ValueError(f"{' '.join(command)}: {e}") from e
    if p.returncode:
        last = p.stdout.decode(errors="replace").strip().split("\n")[-1]
        raise ValueError(f"{' '.join(command)}: {_status(p.returncode)}: {last}")


def _status(code: int) -> str:
    return f"exit status {code}" if code >= 0 else f"signal {-code}"


class _Code(Mapper, Reducer):
    """Stands for the functions of a job file in another language, in a
    Program. opened finds it there; calling it only says that nothing started
    a host for it."""

    def __init__(self, job: types_pb2.JobSpec, command: Sequence[str]):
        self.job, self.command = job, command

    def __call__(self, ctx, key, arg) -> Iterator[Pair]:
        raise RuntimeError(f"{self.job.program} runs in a host process, not here")


def program(job: types_pb2.JobSpec, command: Sequence[str]) -> Program:
    """Returns the program of job's job file, whose functions a host started
    with command runs."""
    code = _Code(job, command)
    return Program(mapper=code, reducer=code)


@contextmanager
def opened(program: Program, ctx: Context, scope: Scope) -> Iterator["Host | None"]:
    """Yields a host for one task attempt, which has loaded the job file, or
    None if program's functions run in this process. What user code counts,
    logs and writes to side files goes to ctx. The host is killed once scope
    is cancelled, and has exited when the block ends."""
    if not isinstance(program.mapper, _Code):
        yield None
        return
    host = Host(program.mapper, ctx, scope)
    try:
        host.start()
        yield host
    finally:
        host.close()


class Host:
    """The worker's side of a running host. Not safe for concurrent use."""

    def __init__(self, code: _Code, ctx: Context, scope: Scope):
        self._job, self._ctx, self._scope = code.job, ctx, scope
        self._r = code.job.num_reduce_tasks
        self._unfinished = 1  # start, and calls that have not run to their end
        self.has_combiner = False
        try:
            self._p = subprocess.Popen(
                code.command,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                process_group=0,  # for _kill
            )
        except OSError as e:
            raise HostError(f"starting the host of {code.job.program}: {e}") from e
        self._forget = scope.on_cancel(self._kill)
        self._tail: deque[str] = deque(maxlen=TAIL_LINES)
        self._log = threading.Thread(target=self._log_stderr, daemon=True)
        self._log.start()

    def start(self) -> None:
        """Has the host load the job file."""
        task = self._ctx.task
        id = types_pb2.TaskAttemptId(
            task=types_pb2.TaskId(kind=_KINDS[task.kind], index=task.index), attempt=task.attempt
        )
        input = self._ctx.input.encode(errors="surrogateescape")
        reply = self._exchange(
            udf_pb2.UdfRequest(start=udf_pb2.UdfStart(job=self._job, attempt=id, input=input))
        )
        if not reply.HasField("ready"):
            raise HostError("the job file's process did not say that it is ready")
        self.has_combiner = reply.ready.has_combiner
        self._unfinished = 0

    def close(self) -> None:
        """Ends the host, and returns once it has exited."""
        self._forget()
        if self._unfinished:
            self._kill()  # it is not waiting for the end of its input
        self._end()
        self._p.stdout.close()

    def _kill(self) -> None:
        """Kills the host and what it started. The process this one started may
        be a script that started the host, which would otherwise keep the
        pipes open, and the worker waiting."""
        if self._p.returncode is None:
            with suppress(ProcessLookupError):
                os.killpg(self._p.pid, signal.SIGKILL)

    def _end(self) -> int:
        """Closes the host's input, which tells it that there is no more to
        do, and returns its exit status."""
        with suppress(OSError):
            self._p.stdin.close()
        try:
            code = self._p.wait(EXIT_GRACE)
        except subprocess.TimeoutExpired:
            self._kill()
            code = self._p.wait()
        self._log.join(LOG_GRACE)
        return code

    def _log_stderr(self) -> None:
        """Logs each line, a long one in parts. A part may end in the middle of
        a character, whose rest then comes with the next."""
        decode = codecs.getincrementaldecoder("utf-8")("backslashreplace").decode
        with self._p.stderr as f:
            for line in iter(partial(f.readline, MAX_LINE), b""):
                ended = len(line) < MAX_LINE or line.endswith(b"\n")
                text = decode(line, ended)
                if text := text.rstrip() if ended else text:
                    self._tail.append(text[:TAIL_CHARS])
                    self._ctx.logger.info("%s", text)

    def _exchange(self, req: udf_pb2.UdfRequest) -> udf_pb2.UdfReply:
        """Sends a request and returns its reply, after passing on what user
        code logged, counted and wrote. Raises UserError if the reply says
        that the attempt failed."""
        data, f = req.SerializeToString(), self._p.stdout
        try:
            self._p.stdin.write(struct.pack(">I", len(data)))
            self._p.stdin.write(data)
            self._p.stdin.flush()
            head = f.read(4)
            size = struct.unpack(">I", head)[0] if len(head) == 4 else 0
            if size > MAX_REPLY:
                why = f"sent a message of {size} bytes; the most is {MAX_REPLY}"
                raise HostError(f"the job file's process {why}")
            data = f.read(size)
        except OSError:  # its last words are on its standard error
            head = b""
        if len(head) < 4 or len(data) < size:
            self._scope.check()  # which killed the host
            self._p.stdout.close()
            why = " ".join([_status(self._end()) + ":", *self._tail])
            raise HostError(f"the job file's process ended early: {why}")
        reply = udf_pb2.UdfReply.FromString(data)
        for entry in reply.logs:
            self._ctx.logger.log(_LEVELS.get(entry.level, logging.INFO), "%s", entry.message)
        for name, n in reply.counters.items():
            self._ctx.count(name, n)
        for side in reply.side_outputs:
            self._ctx.side_output(side.name).write(side.data)
        if reply.HasField("failure"):
            self._unfinished = 0  # it is about to exit
            raise UserError(reply.failure)
        return reply

    def call(
        self,
        function: int,
        records: Iterable[Pair],
        skip: Iterable[int] = (),
        processed: Callable[[], object] = lambda: None,
    ) -> Iterator[tuple[int, bytes, bytes]]:
        """Runs one of the job's functions over records: the map function on
        each, or the combiner or the reduce function on each group with the
        same key, which must be together. Records or groups are numbered from
        0, and those in skip are left out. Yields the partition of map output
        (0 for the others), the key and the value of each pair the functions
        emit. Another call may be made between two of them, and then runs
        inside this one. Records are read many at a time, and processed is
        called whenever the function has gone through all those read so far.
        After an error the host is of no more use."""
        self._unfinished += 1
        batches = _batches(records)
        req = udf_pb2.UdfRequest(call=udf_pb2.UdfCall(function=function, skip=skip))
        proceed = udf_pb2.UdfRequest(proceed=udf_pb2.UdfContinue())
        while True:
            reply = self._exchange(req)
            parts: Iterable[int] = reply.partitions
            if parts:
                if (worst := max(parts)) >= self._r:
                    why = f"the partitioner returned {worst}; there are {self._r} partitions"
                    raise UserError(udf_pb2.UdfFailure(message=why))
            elif function == MAP:
                parts = [partition(key, self._r) for key in reply.keys]
            else:
                parts = [0] * len(reply.keys)
            yield from zip(parts, reply.keys, reply.values, strict=True)
            if reply.HasField("done") or reply.HasField("more_input"):
                processed()
            if reply.HasField("done"):
                self._unfinished -= 1
                return
            if reply.HasField("more_input"):
                req = udf_pb2.UdfRequest(records=next(batches))
            else:
                req = proceed


def _batches(records: Iterable[Pair]) -> Iterator[udf_pb2.UdfRecords]:
    """Cuts a call's input into messages, the last of which says so."""
    keys: list[bytes] = []
    values: list[bytes] = []
    size = 0
    for key, value in records:
        keys.append(key)
        values.append(value)
        size += len(key) + len(value) + PAIR_BYTES
        if size >= FLUSH_BYTES:
            yield udf_pb2.UdfRecords(keys=keys, values=values)
            keys, values, size = [], [], 0
    yield udf_pb2.UdfRecords(keys=keys, values=values, last=True)
