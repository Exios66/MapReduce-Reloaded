"""Loading Python job files (ADR 0029)."""

import sys

import pytest

from mapreduce_reloaded import jobfile
from mapreduce_reloaded.api import Program

GOOD = """
from mapreduce_reloaded.api import Program, mapper, reducer

@mapper
def m(ctx, k, v):
    yield v, b"1"

@reducer
def r(ctx, k, vs):
    yield k, b"%d" % len(list(vs))

program = Program(m, r)
"""


def test_load_returns_the_program_and_caches_it():
    p = jobfile.load(GOOD)
    assert isinstance(p, Program) and list(p.mapper(None, b"", b"x")) == [(b"x", b"1")]
    assert jobfile.load(GOOD) is p
    assert jobfile.load(GOOD + "\n") is not p


def test_a_job_file_dropped_from_the_cache_leaves_nothing_behind():
    """A worker lives long and may run any number of job files."""

    def modules():
        return {name for name in sys.modules if name.startswith("mapreduce_job_")}

    first = jobfile.load(GOOD + "# the first\n")
    for i in range(3 * jobfile.CACHED):
        jobfile.load(GOOD + f"# {i}\n")
    assert len(modules()) == jobfile.CACHED
    assert list(first.mapper(None, b"", b"x")) == [(b"x", b"1")], "a task may still run it"
    assert jobfile.load(GOOD + "# the first\n") is not first


def test_a_job_file_may_use_what_looks_itself_up_by_module():
    src = "from __future__ import annotations\nimport dataclasses, typing, pickle\n" + GOOD
    src += "@dataclasses.dataclass\nclass C:\n    x: typing.ClassVar[int] = 1\n    y: int = 2\n"
    src += "assert pickle.loads(pickle.dumps(C())) == C()\nassert __name__ != '__main__'\n"
    assert isinstance(jobfile.load(src), Program)


@pytest.mark.parametrize(
    "source, why",
    [
        ("def m(:\n", "SyntaxError"),
        ("x = 1\n", "it has no program"),
        ("program = 3\n", "program is a int, not a Program"),
        ("import nosuchmodule\n", "ModuleNotFoundError: No module named 'nosuchmodule'"),
        ("raise SystemExit(3)\n", "SystemExit: 3"),
        ("x = '\\ud800'\n\x00", "null byte"),
        ("#" * (jobfile.MAX_SIZE + 1), "the limit is 1 MiB"),
        (GOOD.replace("@mapper", ""), "mapper must be a @mapper"),
        (GOOD.replace("@reducer", ""), "reducer must be a @reducer"),
        (GOOD.replace("(m, r)", "(m, r, combiner=len)"), "combiner must be a @combiner"),
    ],
)
def test_a_bad_job_file_is_a_value_error(source, why):
    with pytest.raises(ValueError, match="^job file: ") as e:
        jobfile.load(source)
    assert why in str(e.value)


def test_an_interrupt_stops_the_worker_and_not_only_the_job():
    with pytest.raises(KeyboardInterrupt):
        jobfile.load("raise KeyboardInterrupt\n")
