"""Runs one attempt of a map or reduce task (§3.1), mirroring go/internal/task.
Local mode runs every task with it in turn; a worker runs the tasks it is
given.

An attempt writes its files under temporary names and commits them only once
they are complete, so a failed or duplicate attempt never leaves a partial
file under a final name (§3.3).
"""

import glob
import logging
import os
import shutil
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import ExitStack, contextmanager, suppress
from typing import BinaryIO

from mapreduce_reloaded import combine, udfhost
from mapreduce_reloaded.api import Context, JobSpec, Pair, TaskID
from mapreduce_reloaded.extsort import DEFAULT_BUDGET, Sorter, groups, merge
from mapreduce_reloaded.formats import Split, input_format, kv, output_format
from mapreduce_reloaded.scope import Scope

# Framework counters, reported alongside the user's.
MAP_INPUT_RECORDS = "map.input.records"
MAP_INPUT_BYTES = "map.input.bytes"  # the split's size
MAP_OUTPUT_RECORDS = "map.output.records"
MAP_OUTPUT_BYTES = "map.output.bytes"  # file sizes, after combining and compression
REDUCE_INPUT_RECORDS = "reduce.input.records"
REDUCE_OUTPUT_RECORDS = "reduce.output.records"
REDUCE_OUTPUT_BYTES = "reduce.output.bytes"  # keys and values emitted, before the output format
SKIPPED_RECORDS = "skipped.records"

# The directory under a job's output where attempts write before committing.
# Readers of the output skip it, as they skip every name starting with "_".
# The job creates it with setup and removes it with cleanup; attempts never
# create it, so one that runs after the job has finished fails and leaves
# nothing behind. What an attempt commits is in a directory of its job's own in
# there, so that this also holds once another job has set up the same output.
TEMP_DIR = "_temporary"


class CrashError(Exception):
    """User code raised on a record: for a map task, the input record's number
    in its split; for a reduce task, the key group's number. Both count from 0
    (§4.6). The user's exception is its __cause__."""

    def __init__(self, record: int, cause: BaseException):
        super().__init__(f"task: user code raised on record {record}: {describe(cause)}")
        self.record = record
        self.__cause__ = cause


def describe(e: BaseException) -> str:
    """Returns e's type and message, for a report of what went wrong."""
    return f"{type(e).__name__}: {e}" if str(e) else type(e).__name__


def map_output(dir: str, m: int, r: int) -> str:
    """Returns the path of map task m's output for partition r in dir."""
    return os.path.join(dir, f"map-{m:05d}-r-{r:05d}.kv")


def stored_map_output(output: str, job: str, id: TaskID, r: int) -> str:
    """Returns the name, in the job's TEMP_DIR under output, that attempt id
    of a map task gives its output for partition r when it writes to shared
    storage, as Go's StoredMapOutput. It names the job as well as the attempt:
    a worker that has not yet heard that an earlier job ended may still write
    to the same output directory."""
    name = f"map-{id.index:05d}-r-{r:05d}.{job}.attempt-{id.attempt}.kv"
    return os.path.join(output, TEMP_DIR, name)


def _attempt_path(path: str, attempt: int) -> str:
    return f"{path}.attempt-{attempt}"


def check_output(output: str) -> None:
    """Raises FileExistsError if output already holds part files, so that a
    job's output is never mixed with an earlier job's."""
    if glob.glob(os.path.join(glob.escape(output), "part-r-*")):
        raise FileExistsError(f"{output} already holds job output")


def setup(output: str, job: str = "") -> None:
    """Creates TEMP_DIR, and in it the directory of job unless that is "", as
    it is for a job that runs in one process."""
    os.makedirs(os.path.join(output, TEMP_DIR, job), exist_ok=True)


def _temp_file(output: str, job: str, name: str, attempt: int) -> str:
    """Returns the name under which an attempt of job writes the output file
    called name before it commits it."""
    return _attempt_path(os.path.join(output, TEMP_DIR, job, name), attempt)


def cleanup(output: str) -> None:
    """Removes a finished job's TEMP_DIR, with the files of attempts that
    failed or died before committing."""
    shutil.rmtree(os.path.join(output, TEMP_DIR))


def run_map(
    spec: JobSpec,
    id: TaskID,
    split: Split,
    dir: str,
    *,
    job: str = "",
    stored: bool = False,
    skip: Sequence[int] = (),
    scope: Scope | None = None,
    check: Callable[[dict[str, int]], None] = lambda counts: None,
    progress: Callable[[float], None] | None = None,
    logger: logging.Logger | logging.LoggerAdapter | None = None,
) -> tuple[list[int], dict[str, int]]:
    """Runs a map task attempt: maps one split and writes one sorted, combined
    MRKV file per reduce task to dir, named by map_output. If stored it writes
    them to the TEMP_DIR of the output of job instead, named by stored_map_output,
    where they outlive this machine (ADR 0026); only the sort's spills then go
    to dir. It skips the split's records numbered in skip (§4.6), and calls
    progress after each record, or batch of them if a host maps them, with the
    fraction of the split read, if the input format can tell. Before it commits
    anything it passes its counters to check, which may raise. Returns the size
    of each file and the attempt's counters. Raises CrashError if user code
    raises on a record, and Cancelled once scope is cancelled."""
    scope = scope or Scope()
    p, codec = spec.program, kv.parse_codec(spec.intermediate_codec)
    names = []  # (written as, committed as) of each partition
    for r in range(spec.r):
        if not stored:
            final = map_output(dir, id.index, r)
            names.append((_attempt_path(final, id.attempt), final))
        else:  # the names are the attempt's own, so there is nothing to commit
            names.append((stored_map_output(spec.output, job, id, r),) * 2)

    size, at = split.end - split.start, [0]
    with (
        _attempt(spec, job, id, skip, logger, split.path) as a,
        _committed(names),
        ExitStack() as stack,
        # None unless the program is a job file in another language.
        udfhost.opened(p, a.ctx, scope) as host,
    ):
        combine_fn = None
        if host is not None and host.has_combiner:
            combine_fn = combine.hosted(a.ctx, host)
        elif p.combiner is not None:
            combine_fn = combine.func(a.ctx, p.combiner)
        sorters = [
            stack.enter_context(Sorter(dir, DEFAULT_BUDGET // spec.r, combine_fn))
            for _ in range(spec.r)
        ]
        a.ctx.count(MAP_INPUT_BYTES, size)

        def mapped(key: bytes, value: bytes) -> Iterator[tuple[int, Pair]]:
            for pair in p.mapper(a.ctx, key, value):
                part = p.partitioner(pair[0], spec.r)
                if not 0 <= part < spec.r:
                    why = f"the partitioner returned {part}; there are {spec.r} partitions"
                    raise ValueError(why)
                yield part, pair

        def records() -> Iterator[Pair]:
            """Yields the split's records."""
            read = input_format(spec.input_format).read
            for record in read(split, lambda pos: at.__setitem__(0, pos)):
                scope.check()
                a.ctx.count(MAP_INPUT_RECORDS)
                yield record

        def processed() -> None:
            """Calls progress, once every record read has been mapped."""
            if progress is not None and at[0] and size:
                # The last line may end past the split.
                progress(min((at[0] - split.start) / size, 1.0))

        if host is not None:
            with _hosted_crash():
                for part, k, v in host.call(udfhost.MAP, records(), skip, processed):
                    a.ctx.count(MAP_OUTPUT_RECORDS)
                    sorters[part].add(k, v)
        else:
            for n, (key, value) in enumerate(records()):
                for part, pair in a.call(n, mapped, key, value):
                    a.ctx.count(MAP_OUTPUT_RECORDS)
                    sorters[part].add(*pair)
                processed()

        sizes = []
        for (tmp, _), sorter in zip(names, sorters, strict=True):
            scope.check()
            with open(tmp, "wb") as f, kv.Writer(f, codec=codec) as w:
                for k, v in sorter.sorted():
                    w.write(k, v)
            sizes.append(os.path.getsize(tmp))
            a.ctx.count(MAP_OUTPUT_BYTES, sizes[-1])
        if host is not None:
            host.close()  # now, as the attempt may be cancelled while it exits
        check(a.counts)
        scope.check()  # a cancel during the last write commits nothing
    return sizes, dict(a.counts)


def run_reduce(
    spec: JobSpec,
    id: TaskID,
    sources: Sequence[Iterable[Pair]],
    *,
    job: str = "",
    skip: Sequence[int] = (),
    scope: Scope | None = None,
    check: Callable[[dict[str, int]], None] = lambda counts: None,
    logger: logging.Logger | logging.LoggerAdapter | None = None,
) -> dict[str, int]:
    """Runs a reduce task attempt over partition id.index of every map task's
    output, given in map task order, and writes <output>/part-r-<id.index>
    through a file in job's part of TEMP_DIR. It skips the key groups numbered in skip
    (§4.6). Before it commits anything it passes its counters to check, which
    may raise. Returns the attempt's counters. Raises CrashError if user code
    raises on a group, an error from the sources as it is, and Cancelled once
    scope is cancelled."""
    scope = scope or Scope()
    out = output_format(spec.output_format, spec.output_codec)
    name = f"part-r-{id.index:05d}"
    tmp = _temp_file(spec.output, job, name, id.attempt)
    # The part file marks the task done, so it is committed after side files.
    with (
        _committed([(tmp, os.path.join(spec.output, name))]),
        _attempt(spec, job, id, skip, logger) as a,
        out.create(tmp) as w,
        udfhost.opened(spec.program, a.ctx, scope) as host,
    ):

        def write(k: bytes, v: bytes) -> None:
            a.ctx.count(REDUCE_OUTPUT_RECORDS)
            a.ctx.count(REDUCE_OUTPUT_BYTES, len(k) + len(v))
            w.write(k, v)

        # In map task order, so equal keys stay in input order.
        source = _Source(merge(*sources), a.ctx)
        if host is not None:
            with _hosted_crash():
                for _, k, v in host.call(udfhost.REDUCE, source, skip):
                    write(k, v)
            host.close()  # now, as the attempt may be cancelled while it exits
        else:
            for n, (key, values) in enumerate(groups(source)):
                scope.check()
                try:
                    for k, v in a.call(n, spec.program.reducer, a.ctx, key, values):
                        write(k, v)
                finally:
                    source.check()
        source.check()
        check(a.counts)
        scope.check()  # a cancel during the last group commits nothing
    return dict(a.counts)


@contextmanager
def _hosted_crash() -> Iterator[None]:
    """Raises CrashError in place of an error that says that user code raised
    on a record in its host."""
    try:
        yield
    except udfhost.UserError as e:
        if e.record is None:
            raise
        raise CrashError(e.record, e) from e


@contextmanager
def open_sources(paths: Iterable[str]) -> Iterator[list[Iterator[Pair]]]:
    """Opens MRKV files as reduce sources."""
    with ExitStack() as stack:
        yield [kv.read(stack.enter_context(open(p, "rb"))) for p in paths]


class _Source:
    """The merged map output of a reduce task, whose records it counts. The
    reducer reads it through its values, so an error while reading surfaces
    inside user code: it is kept, and check raises it as what it is, whatever
    user code made of it."""

    def __init__(self, records: Iterator[Pair], ctx: Context):
        self._records, self._ctx = records, ctx
        self._err: Exception | None = None

    def __iter__(self) -> Iterator[Pair]:
        try:
            for record in self._records:
                self._ctx.count(REDUCE_INPUT_RECORDS)
                yield record
        except Exception as e:
            self._err = e
            raise

    def check(self) -> None:
        if self._err is not None:
            raise self._err


class _Attempt:
    """An attempt's context, counters and skip list."""

    def __init__(self, skip: Sequence[int]):
        self.ctx: Context
        self.counts: Counter[str] = Counter()
        self._skip = frozenset(skip)

    def count(self, name: str, delta: int) -> None:
        self.counts[name] += delta

    def skipped(self, n: int) -> bool:
        """Reports whether to skip record n, and if so counts it."""
        if n in self._skip:
            self.ctx.count(SKIPPED_RECORDS)
        return n in self._skip

    def call(self, n: int, user: Callable[..., Iterable], *args) -> Iterator:
        """Yields what user(*args), the user's code for record n, does, unless
        n is to be skipped. What user code raises becomes a CrashError, so the
        worker can report the record, except errors that are the machine's:
        after a full disk the record must be retried and never skipped."""
        if self.skipped(n):
            return
        try:
            yield from user(*args)
        except (OSError, MemoryError, GeneratorExit, KeyboardInterrupt):
            raise
        except BaseException as e:
            raise CrashError(n, e) from e


@contextmanager
def _attempt(
    spec: JobSpec, job: str, id: TaskID, skip: Sequence[int], logger, input: str = ""
) -> Iterator[_Attempt]:
    """Yields an attempt at id, whose side files are committed if the block
    succeeds."""
    a = _Attempt(skip)
    with _SideFiles(spec.output, job, id) as side:
        a.ctx = Context(
            id,
            params=spec.params,
            input=input,
            logger=logger,
            on_count=a.count,
            on_side_output=side.open,
        )
        yield a


@contextmanager
def _committed(names: Sequence[tuple[str, str]]) -> Iterator[None]:
    """Renames each (temporary, final) name that differs once the block
    succeeds, or removes the temporary files if it fails, e.g. out of disk
    space, so that it leaves none behind (#183)."""
    try:
        yield
        for tmp, final in names:
            if tmp != final:
                os.replace(tmp, final)
    except BaseException:
        for tmp, _ in names:
            with suppress(OSError):  # best effort: the attempt has already failed
                os.remove(tmp)
        raise


class _SideFiles:
    """One attempt's side outputs (§4.5). They are written in TEMP_DIR and
    renamed into the output if the attempt succeeds, or removed if it fails."""

    def __init__(self, output: str, job: str, id: TaskID):
        self._output, self._job, self._id = output, job, id
        self._files: dict[str, BinaryIO] = {}

    def open(self, name: str) -> BinaryIO:
        if not name or name != os.path.basename(name) or name.startswith((".", "_", "part-")):
            raise ValueError(f"bad side output name {name!r}")
        if name not in self._files:
            task = f"{name}.{self._id.kind}-{self._id.index}"
            tmp = _temp_file(self._output, self._job, task, self._id.attempt)
            self._files[name] = open(tmp, "wb")
        return self._files[name]

    def __enter__(self) -> "_SideFiles":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        with _committed([(f.name, os.path.join(self._output, n)) for n, f in self._files.items()]):
            for f in self._files.values():
                f.close()
            if exc is not None:
                raise exc
