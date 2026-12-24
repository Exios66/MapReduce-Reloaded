"""Runs a job in one process, one task at a time (§4.7), mirroring
go/internal/local.

Its output depends only on the job and its input, never on M: splits run in
input order, and equal keys keep that order through the sort. That makes it
the oracle the distributed runs are checked against.
"""

import sys
from collections import Counter
from contextlib import contextmanager

from mapreduce_reloaded import task
from mapreduce_reloaded.api import JobSpec, TaskID
from mapreduce_reloaded.formats import input_format, output_format
from mapreduce_reloaded.split import plan, plan_m
from mapreduce_reloaded.task import (  # noqa: F401 - the counters' older home
    MAP_INPUT_BYTES,
    MAP_INPUT_RECORDS,
    MAP_OUTPUT_BYTES,
    MAP_OUTPUT_RECORDS,
    REDUCE_INPUT_RECORDS,
    REDUCE_OUTPUT_BYTES,
    REDUCE_OUTPUT_RECORDS,
    TEMP_DIR,
)


def raise_open_file_limit():
    """Raises the soft limit on open files to the hard one, as the Go runtime
    does at startup (capped at OPEN_MAX, 10240, on macOS and when unlimited):
    a reduce task opens all M map outputs at once. A limit that cannot be
    raised stays as it is, as does any on Windows, which has none."""
    try:
        import resource
    except ImportError:  # pragma: no cover - Windows
        return
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if hard == resource.RLIM_INFINITY:
        want = 10240
    else:
        want = min(hard, 10240) if sys.platform == "darwin" else hard
    if soft < want:
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (want, hard))
        except (ValueError, OSError):
            pass


def run(spec: JobSpec, work_dir: str) -> dict[str, int]:
    """Executes spec and returns its counters. Intermediate files go in
    work_dir, which the caller removes. Reduce task r writes
    <output>/part-r-<r>."""
    raise_open_file_limit()
    in_format = input_format(spec.input_format)
    output_format(spec.output_format, spec.output_codec)  # fail before writing anything
    if spec.m:
        splits = plan_m(in_format, spec.inputs, spec.m)
    else:
        splits = plan(in_format, spec.inputs, spec.split_size)
    if not splits:
        raise ValueError("the input is empty")
    task.check_output(spec.output)
    task.setup(spec.output)

    counts: Counter[str] = Counter()
    try:
        for i, split in enumerate(splits):
            with _task("map", i):
                counts.update(task.run_map(spec, TaskID("map", i), split, work_dir)[1])
        for r in range(spec.r):
            paths = [task.map_output(work_dir, i, r) for i in range(len(splits))]
            with _task("reduce", r), task.open_sources(paths) as sources:
                counts.update(task.run_reduce(spec, TaskID("reduce", r), sources))
    finally:
        task.cleanup(spec.output)
    return dict(counts)


@contextmanager
def _task(kind: str, index: int):
    """Notes the failing task on any exception raised inside it. What user
    code raised is raised as it was: no other attempt will skip the record."""
    try:
        yield
    except Exception as e:
        cause = e.__cause__ if isinstance(e, task.CrashError) and e.__cause__ else e
        cause.add_note(f"in {kind} task {index}")
        if cause is e:
            raise
        raise cause from None
