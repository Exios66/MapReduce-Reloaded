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


def modules():
    return {name for name in sys.modules if name.startswith("mapreduce_job")}


def test_load_returns_the_program():
    p = jobfile.load(GOOD)
    assert isinstance(p, Program) and list(p.mapper(None, b"", b"x")) == [(b"x", b"1")]


def test_each_load_starts_afresh():
    """What an attempt left in a module's variables must not reach another."""
    source = GOOD.replace("    yield v", "    seen.append(v)\n    yield b'%d' % len(seen)")
    source += "seen = []\n"
    for _ in range(2):
        assert list(jobfile.load(source).mapper(None, b"", b"x")) == [(b"1", b"1")]


def test_job_files_do_not_pile_up():
    """A worker lives long and may run any number of job files."""
    first = jobfile.load(GOOD)
    for i in range(5):
        jobfile.load(GOOD + f"# {i}\n")
    assert len(modules()) == 1
    assert list(first.mapper(None, b"", b"x")) == [(b"x", b"1")], "a task may still run it"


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
