"""Tests for task attempts, ported from go/internal/task/task_test.go."""

import dataclasses
import errno
import os
import threading

import pytest

from mapreduce_reloaded import task
from mapreduce_reloaded.api import JobSpec, TaskID, combiner, mapper, reducer
from mapreduce_reloaded.examples.wordcount import program, wc_sum
from mapreduce_reloaded.formats import Split, kv
from mapreduce_reloaded.scope import Cancelled, Scope

MAP, REDUCE = TaskID("map", 0), TaskID("reduce", 0)


@pytest.fixture
def setup(tmp_path):
    """Returns a function that writes an input file and returns a word count
    spec over it, with its output set up, and the input's single split."""

    def make(text=b"a b a\nc\n", r=2, **changes):
        p = tmp_path / "in.txt"
        p.write_bytes(text)
        prog = {k: changes.pop(k) for k in list(changes) if hasattr(program, k)}
        spec = JobSpec(
            program=dataclasses.replace(program, **prog),
            inputs=(str(p),),
            output=str(tmp_path / "out"),
            r=r,
            **changes,
        )
        task.setup(spec.output)
        return spec, Split(str(p), 0, len(text))

    return make


@pytest.fixture
def work(tmp_path):
    d = tmp_path / "work"
    d.mkdir()
    return str(d)


def records(path):
    with open(path, "rb") as f:
        return list(kv.read(f))


def temps(spec):
    return os.listdir(os.path.join(spec.output, task.TEMP_DIR))


def reduce(spec, work, id=REDUCE, m=1, **kw):
    with task.open_sources([task.map_output(work, i, id.index) for i in range(m)]) as sources:
        return task.run_reduce(spec, id, sources, **kw)


@pytest.mark.parametrize("codec", ["", "none", "zstd", "snappy"])
def test_map_then_reduce(setup, work, codec):
    spec, split = setup(intermediate_codec=codec, r=1)
    sizes, counts = task.run_map(spec, MAP, split, work)
    path = task.map_output(work, 0, 0)
    assert records(path) == [(b"a", b"2"), (b"b", b"1"), (b"c", b"1")]
    assert sizes == [os.path.getsize(path)]
    assert os.listdir(work) == [os.path.basename(path)], "spills or attempt files are left"
    assert counts[task.MAP_INPUT_RECORDS] == 2 and counts[task.MAP_INPUT_BYTES] == 8
    assert counts[task.MAP_OUTPUT_RECORDS] == 4 and counts[task.MAP_OUTPUT_BYTES] == sizes[0]
    counts = reduce(spec, work)
    assert (counts[task.REDUCE_INPUT_RECORDS], counts[task.REDUCE_OUTPUT_RECORDS]) == (3, 3)
    with open(os.path.join(spec.output, "part-r-00000"), "rb") as f:
        assert f.read() == b"a\t2\nb\t1\nc\t1\n"
    assert not temps(spec)


def test_output_codec(setup, work):
    spec, split = setup(output_format="kv", output_codec="zstd", r=1)
    task.run_map(spec, MAP, split, work)
    reduce(spec, work)
    path = os.path.join(spec.output, "part-r-00000")
    assert records(path) == [(b"a", b"2"), (b"b", b"1"), (b"c", b"1")]
    with open(path, "rb") as f:
        assert f.read(6)[5] == kv.CODEC_ZSTD


def test_map_to_storage(setup, work):
    """A map attempt can write to the job's _temporary directory, under names
    that no other attempt or job uses (ADR 0026)."""
    spec, split = setup()
    id = TaskID("map", 3, 2)
    task.run_map(spec, id, split, work, job="job-7", stored=True)
    assert os.listdir(work) == []
    assert sorted(temps(spec)) == [
        "map-00003-r-00000.job-7.attempt-2.kv",
        "map-00003-r-00001.job-7.attempt-2.kv",
    ]
    task.cleanup(spec.output)
    with pytest.raises(FileNotFoundError):
        task.run_map(spec, id, split, work, job="job-7", stored=True)
    assert not os.path.exists(os.path.join(spec.output, task.TEMP_DIR))


@pytest.mark.parametrize("stored", [False, True])
def test_failed_map_leaves_no_partitions(setup, work, stored):
    """An attempt that fails after writing some of its partitions leaves none (#183)."""

    @combiner
    def fail(ctx, key, values):
        if key == b"b":  # in partition 1, written after partition 0
            raise OSError(errno.ENOSPC, "disk full")
        return wc_sum(ctx, key, values)

    spec, split = setup(b"a b\n", partitioner=lambda k, r: k[0] - ord("a"), combiner=fail)
    with pytest.raises(OSError, match="disk full"):
        task.run_map(spec, MAP, split, work, job="job-1", stored=stored)
    assert os.listdir(work) == [] and temps(spec) == []


def test_failed_reduce_leaves_the_earlier_output(setup, work):
    spec, split = setup(r=1)
    task.run_map(spec, MAP, split, work)
    reduce(spec, work)

    @reducer
    def fail(ctx, key, values):
        yield key, b""
        raise RuntimeError("boom")

    failing = dataclasses.replace(spec, program=dataclasses.replace(spec.program, reducer=fail))
    with pytest.raises(task.CrashError, match="record 0: RuntimeError: boom"):
        reduce(failing, work, TaskID("reduce", 0, 1))
    with open(os.path.join(spec.output, "part-r-00000"), "rb") as f:
        assert f.read() == b"a\t2\nb\t1\nc\t1\n"
    assert not temps(spec)


def test_bad_records(setup, work):
    """User code that raises on a record fails the attempt with the record's
    number; an attempt told to skip that record succeeds without it (§4.6)."""

    @mapper
    def m(ctx, key, value):
        if value == b"bad":
            raise ValueError("bad line")
        return [(value, b"1")]

    @reducer
    def r(ctx, key, values):
        if key == b"c":
            raise SystemExit("bad key")  # must not end the worker
        yield key, b"%d" % sum(map(int, values))

    spec, split = setup(b"a\nbad\nc\n", r=1, mapper=m, reducer=r)
    with pytest.raises(task.CrashError, match="bad line") as e:
        task.run_map(spec, MAP, split, work)
    assert e.value.record == 1 and isinstance(e.value.__cause__, ValueError)
    _, counts = task.run_map(spec, MAP, split, work, skip=[1])
    assert counts[task.SKIPPED_RECORDS] == 1 and counts[task.MAP_OUTPUT_RECORDS] == 2
    assert counts[task.MAP_INPUT_RECORDS] == 3

    with pytest.raises(task.CrashError, match="bad key") as e:
        reduce(spec, work)
    assert e.value.record == 1
    counts = reduce(spec, work, skip=[1])
    assert counts[task.SKIPPED_RECORDS] == 1 and counts[task.REDUCE_OUTPUT_RECORDS] == 1
    with open(os.path.join(spec.output, "part-r-00000"), "rb") as f:
        assert f.read() == b"a\t1\n"


def test_partitioner_crash_names_the_record(setup, work):
    def part(key, r):
        return {b"a": 0, b"b": 0}[key]

    spec, split = setup(b"a\nc\n", partitioner=part)
    with pytest.raises(task.CrashError) as e:
        task.run_map(spec, MAP, split, work)
    assert e.value.record == 1


@pytest.mark.parametrize("bad", [-1, 4])
def test_a_partition_out_of_range_names_the_record(setup, work, bad):
    spec, split = setup(b"a\nc\n", r=4, partitioner=lambda key, r: 0 if key == b"a" else bad)
    with pytest.raises(task.CrashError, match=f"the partitioner returned {bad}") as e:
        task.run_map(spec, MAP, split, work)
    assert e.value.record == 1


def test_no_space_is_not_a_bad_record(setup, work):
    """A full disk is the machine's fault, not the record's: skipping the
    record would lose it."""

    @mapper
    def m(ctx, key, value):
        raise OSError(errno.ENOSPC, "disk full")

    spec, split = setup(mapper=m)
    with pytest.raises(OSError, match="disk full"):
        task.run_map(spec, MAP, split, work)


class LostOutput(Exception):
    pass


@pytest.mark.parametrize("swallow", [False, True])
def test_source_error_is_not_a_crash(setup, swallow):
    """An error reading map output reaches the reducer through its values, but
    is not the reducer's: it fails the attempt as itself, even if the reducer
    catches it."""

    def source():
        yield b"a", b"1"
        raise LostOutput("gone")

    @reducer
    def r(ctx, key, values):
        try:
            yield key, b"%d" % len(list(values))
        except LostOutput:
            if not swallow:
                raise

    spec, _ = setup(reducer=r)
    with pytest.raises(LostOutput):
        task.run_reduce(spec, REDUCE, [source()])
    assert os.listdir(spec.output) == [task.TEMP_DIR] and not temps(spec)


def test_side_output(setup, work):
    @mapper
    def m(ctx, key, value):
        ctx.side_output(f"seen-{ctx.task.index}").write(value)
        if value == b"c" and ctx.task.attempt == 0:
            raise RuntimeError("boom")

    spec, split = setup(mapper=m)
    with pytest.raises(task.CrashError):
        task.run_map(spec, MAP, split, work)
    assert os.listdir(spec.output) == [task.TEMP_DIR] and not temps(spec)
    task.run_map(spec, TaskID("map", 0, 1), split, work)
    with open(os.path.join(spec.output, "seen-0"), "rb") as f:
        assert f.read() == b"a b ac"
    assert not temps(spec)


def test_ended_job_cannot_touch_the_next(setup):
    """An attempt still running when its job is cancelled commits nothing to
    the output once the next job has set it up, not even the file that the next
    job's attempt of the same task is writing."""
    spec, _ = setup()

    def attempt(job, during):
        @reducer
        def r(ctx, key, values):
            during()
            ctx.side_output("side").write(job.encode())
            yield key, job.encode()

        change = dataclasses.replace(spec, program=dataclasses.replace(spec.program, reducer=r))
        task.run_reduce(change, REDUCE, [[(b"k", b"")]], job=job)

    started, go_on = threading.Event(), threading.Event()

    def wait():
        started.set()
        assert go_on.wait(30)

    second = threading.Thread(target=attempt, args=("job-2", wait))

    def cancelled():
        task.cleanup(spec.output)
        task.setup(spec.output, "job-2")
        second.start()
        assert started.wait(30)

    task.setup(spec.output, "job-1")
    with pytest.raises(FileNotFoundError):
        attempt("job-1", cancelled)
    assert os.listdir(spec.output) == [task.TEMP_DIR]
    go_on.set()
    second.join()
    for name, want in {"part-r-00000": b"k\tjob-2\n", "side": b"job-2"}.items():
        with open(os.path.join(spec.output, name), "rb") as f:
            assert f.read() == want


def test_cancelled_attempt_stops(setup, work):
    """A cancelled attempt stops at the next record or key and commits nothing."""
    scope = Scope()

    @mapper
    def m(ctx, key, value):
        scope.cancel()
        return [(value, b"1")]

    spec, split = setup(b"a\nb\n", r=1, mapper=m)
    with pytest.raises(Cancelled):
        task.run_map(spec, MAP, split, work, scope=scope)
    assert os.listdir(work) == []

    task.run_map(spec, MAP, split, work, scope=Scope())  # m cancels the old scope
    scope = Scope()

    @reducer
    def r(ctx, key, values):
        if key == b"b":  # the last group: nothing may be committed after it
            scope.cancel()
        yield key, b""

    spec = dataclasses.replace(spec, program=dataclasses.replace(spec.program, reducer=r))
    with pytest.raises(Cancelled):
        reduce(spec, work, scope=scope)
    assert os.listdir(spec.output) == [task.TEMP_DIR] and not temps(spec)


@pytest.mark.parametrize("fmt", ["text", "kv"])
def test_map_progress(setup, work, tmp_path, fmt):
    """progress hears the fraction of the split read after each record, which
    never falls and reaches 1. A kv file cannot say how far it is."""
    got = []
    spec, split = setup(b"a\nbb\r\nccc", input_format=fmt)
    if fmt == "kv":
        p = tmp_path / "in.kv"
        with open(p, "wb") as f, kv.Writer(f) as w:
            w.write(b"k", b"v")
        split = Split(str(p), 0, os.path.getsize(p))
    task.run_map(spec, MAP, split, work, progress=got.append)
    assert got == ([2 / 9, 6 / 9, 1.0] if fmt == "text" else [])


def test_context(setup, work):
    seen = []

    @mapper
    def m(ctx, key, value):
        seen.append((ctx.params, ctx.input, ctx.task))
        ctx.count("user", 5)

    spec, split = setup(b"x\n", mapper=m, params={"k": "v"})
    _, counts = task.run_map(spec, MAP, split, work)
    assert seen == [({"k": "v"}, split.path, MAP)] and counts["user"] == 5


def test_scope():
    parent = Scope()
    child, heard = Scope(parent), []
    remove = child.on_cancel(lambda: heard.append("removed"))
    child.on_cancel(lambda: heard.append("called"))
    remove()
    child.check()
    parent.cancel(ValueError("why"))
    assert child.cancelled and child.wait(0) and heard == ["called"]
    with pytest.raises(Cancelled):
        child.check()
    assert isinstance(child.cause, ValueError)
    child.on_cancel(lambda: heard.append("at once"))
    assert heard == ["called", "at once"]
    assert Scope(parent).cancelled, "a child of a cancelled scope is cancelled"
    closed = Scope(live := Scope())
    closed.close()
    live.cancel()
    assert not closed.cancelled
