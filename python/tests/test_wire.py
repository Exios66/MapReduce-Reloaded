"""Tests for the conversions a worker makes (mapreduce_reloaded.wire), ported
from go/internal/wire. test_coordinator_server.py tests the coordinator's."""

import pytest

from mapreduce_reloaded import examples, wire
from mapreduce_reloaded.api import TaskID
from mapreduce_reloaded.formats import Split
from mapreduce_reloaded.gen.mapreduce.v1 import types_pb2
from mapreduce_reloaded.partition import partition


def job(**kw):
    fields = {"program": "wordcount", "inputs": ["file:///in%20a"], "output": "file:///out"}
    return types_pb2.JobSpec(**(fields | {"num_reduce_tasks": 2} | kw))


def test_job_spec():
    m = job(
        use_combiner=True,
        num_map_tasks=3,
        input_format="kv",
        output_format="kv",
        intermediate_codec="snappy",
        output_codec="zstd",
        params={"k": "v"},
    )
    spec = wire.job_spec(m, examples.programs())
    assert spec.program is examples.programs()["wordcount"]
    assert (spec.inputs, spec.output, spec.r, spec.m) == (("/in a",), "/out", 2, 3)
    assert (spec.input_format, spec.output_format) == ("kv", "kv")
    assert (spec.intermediate_codec, spec.output_codec) == ("snappy", "zstd")
    assert spec.params == {"k": "v"}


def test_job_spec_drops_what_the_job_does_not_use():
    assert wire.job_spec(job(), examples.programs()).program.combiner is None
    m, programs = job(program="distsort"), examples.programs()
    own = wire.job_spec(m, programs).program.partitioner
    assert own is programs["distsort"].partitioner is not partition
    m.partitioner = "hash"
    assert wire.job_spec(m, programs).program.partitioner is partition


@pytest.mark.parametrize(
    "change, msg",
    [
        ({"program": "nope"}, 'unknown program "nope"'),
        ({"num_reduce_tasks": 0}, "R must be at least 1"),
        ({"output": "s3://b/x"}, "Python stores only local files"),
    ],
)
def test_job_spec_rejects(change, msg):
    with pytest.raises(ValueError, match=msg):
        wire.job_spec(job(**change), examples.programs())


def test_job_spec_of_a_go_job_file():
    """Only a worker with a host for Go runs one (ADR 0029)."""
    m = job(program="x.go", program_source="package main")
    with pytest.raises(wire.CannotRun, match="x.go is a Go job file"):
        wire.job_spec(m, {})
    spec = wire.job_spec(m, {}, ["mr", "udf-host"])
    assert spec.program.mapper.command == ["mr", "udf-host"]
    assert spec.program.mapper.job == m


def test_job_spec_of_a_python_job_file():
    source = "from mapreduce_reloaded.examples.wordcount import program"
    m = job(program="x.py", python_source=source)
    assert wire.job_spec(m, {}).program.combiner is None
    m.use_combiner = True
    assert wire.job_spec(m, {}).program == examples.programs()["wordcount"]
    m.python_source = "x = 1"
    with pytest.raises(ValueError, match="wire: x.py: job file: it has no program"):
        wire.job_spec(m, {})


@pytest.mark.parametrize(
    "change, msg",
    [
        ({"python_source": "#" * (2**20 + 1)}, "job file is 1048577 bytes; the limit is 1 MiB"),
        ({"program_source": "package job"}, "both a Go and a Python job file"),
        # An older coordinator would run its own program of that name.
        ({"program": "wordcount"}, '"wordcount": the name of a Python job file must end in .py'),
    ],
)
def test_a_python_job_file_that_is_refused(change, msg):
    m = job(**{"program": "x.py", "python_source": "x"} | change)
    assert [msg in e for e in wire.validate(m)] == [True]
    with pytest.raises(ValueError, match=msg):
        wire.job_spec(m, examples.programs(), ["mr", "udf-host"])


def test_split():
    s = Split("/a b", 3, 10)
    assert wire.split(wire.input_split(s)) == s


def test_task_id():
    m = types_pb2.TaskAttemptId(
        task={"job_id": "j", "index": 4, "kind": "TASK_KIND_REDUCE"}, attempt=2
    )
    assert wire.task_id(m) == TaskID("reduce", 4, 2)
    m.task.kind = types_pb2.TASK_KIND_MAP
    assert wire.task_id(m) == TaskID("map", 4, 2)
    m.task.kind = types_pb2.TASK_KIND_UNSPECIFIED
    with pytest.raises(ValueError, match="task kind"):
        wire.task_id(m)
