"""Tests for local mode and the command line, mirroring go/internal/local
and go/cmd/mr. The expected files come from scripts/make-corpus-expected.py."""

import dataclasses
import re
import resource
from pathlib import Path

import pytest

from mapreduce_reloaded import combine, local, split
from mapreduce_reloaded.__main__ import load, main
from mapreduce_reloaded.api import JobSpec, Program, mapper, reducer
from mapreduce_reloaded.examples.wordcount import program
from mapreduce_reloaded.formats import kv

CORPUS = Path(__file__).resolve().parents[2] / "testdata" / "corpus"
INPUTS = (str(CORPUS / "*.txt"),)
RAVEN = str(CORPUS / "raven.txt")


def assert_same_files(want_dir: Path, got_dir: Path) -> None:
    want = sorted(p.name for p in want_dir.iterdir())
    assert sorted(p.name for p in got_dir.iterdir()) == want
    for name in want:
        assert (got_dir / name).read_bytes() == (want_dir / name).read_bytes(), name


@pytest.mark.parametrize("m", [1, 3, 7])
def test_wordcount_golden(tmp_path, m):
    spec = JobSpec(
        program=program,
        inputs=INPUTS,
        output=str(tmp_path / "out"),
        r=4,
        split_size=split.size_for(INPUTS, m),
    )
    counts = local.run(spec, str(tmp_path))
    assert_same_files(CORPUS / "expected", tmp_path / "out")
    assert counts[local.MAP_INPUT_BYTES] == 461826  # the corpus size
    assert counts[local.MAP_OUTPUT_RECORDS] == 78658
    assert counts[local.REDUCE_INPUT_RECORDS] == counts[combine.OUTPUT_RECORDS]
    assert counts[local.REDUCE_OUTPUT_RECORDS] == 16851
    # The expected files' 175,998 bytes, less a tab and a newline per line.
    assert counts[local.REDUCE_OUTPUT_BYTES] == 175998 - 2 * 16851


def test_without_combiner(tmp_path):
    no_combiner = dataclasses.replace(program, combiner=None)
    spec = JobSpec(program=no_combiner, inputs=INPUTS, output=str(tmp_path / "out"), r=4)
    local.run(spec, str(tmp_path))
    assert_same_files(CORPUS / "expected", tmp_path / "out")


def test_value_order_independent_of_m(tmp_path):
    """A key's values reach the reducer in input order, whatever M is. The
    reducer concatenates them, so any reordering changes the output."""

    @mapper
    def first_byte(ctx, offset, line):
        if line:
            yield line[:1], offset

    @reducer
    def join(ctx, key, values):
        yield key, b" ".join(values)

    outputs = []
    for m in [1, 3, 7]:
        out = tmp_path / f"m{m}"
        spec = JobSpec(
            program=Program(mapper=first_byte, reducer=join),
            inputs=INPUTS,
            output=str(out),
            r=2,
            split_size=split.size_for(INPUTS, m),
        )
        local.run(spec, str(tmp_path))
        outputs.append(out)
    assert_same_files(outputs[0], outputs[1])
    assert_same_files(outputs[0], outputs[2])


def test_no_input(tmp_path):
    spec = JobSpec(program=program, inputs=(str(tmp_path / "*.txt"),), output=str(tmp_path), r=1)
    with pytest.raises(FileNotFoundError, match="no input matches"):
        local.run(spec, str(tmp_path))


def test_empty_input(tmp_path):
    (tmp_path / "empty.txt").touch()
    spec = JobSpec(
        program=program, inputs=(str(tmp_path / "empty.txt"),), output=str(tmp_path / "out"), r=1
    )
    with pytest.raises(ValueError, match="input is empty"):
        local.run(spec, str(tmp_path))


def test_output_in_use(tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    (out / "part-r-00003").touch()  # from an earlier job with more reducers
    spec = JobSpec(program=program, inputs=(RAVEN,), output=str(out), r=1)
    with pytest.raises(FileExistsError, match="already holds job output"):
        local.run(spec, str(tmp_path))


def test_failed_reduce_leaves_no_part(tmp_path):
    @reducer
    def fail(ctx, key, values):
        yield key, b"partial"
        raise RuntimeError("boom")

    out = tmp_path / "out"
    spec = JobSpec(
        program=dataclasses.replace(program, reducer=fail), inputs=(RAVEN,), output=str(out), r=1
    )
    with pytest.raises(RuntimeError, match="boom"):
        local.run(spec, str(tmp_path))
    assert not list(out.rglob("part-r-*"))


def test_side_output(tmp_path):
    @reducer
    def keys(ctx, key, values):
        ctx.side_output(f"keys-{ctx.task.index}").write(key + b"\n")
        yield key, b""

    def run(reduce):
        out = tmp_path / "out"
        spec = JobSpec(
            program=Program(mapper=program.mapper, reducer=reduce),
            inputs=(RAVEN,),
            output=str(out),
            r=2,
        )
        local.run(spec, str(tmp_path))
        return out

    out = run(keys)
    assert sorted(p.name for p in out.iterdir()) == [
        "keys-0",
        "keys-1",
        "part-r-00000",
        "part-r-00001",
    ]
    for r in range(2):
        want = b"".join(
            line.split(b"\t")[0] + b"\n"
            for line in (out / f"part-r-0000{r}").read_bytes().splitlines(True)
        )
        assert (out / f"keys-{r}").read_bytes() == want


def test_failed_side_output_leaves_nothing(tmp_path):
    @reducer
    def fail(ctx, key, values):
        ctx.side_output("keys").write(key)
        raise RuntimeError("boom")

    out = tmp_path / "out"
    spec = JobSpec(
        program=dataclasses.replace(program, reducer=fail), inputs=(RAVEN,), output=str(out), r=1
    )
    with pytest.raises(RuntimeError, match="boom"):
        local.run(spec, str(tmp_path))
    assert not list(out.iterdir())  # no side file, part file or _temporary


@pytest.mark.parametrize("name", ["", ".", "..", ".hidden", "_SUCCESS", "part-r-00000", "a/b"])
def test_side_output_bad_name(tmp_path, name):
    @mapper
    def bad(ctx, key, value):
        ctx.side_output(name)

    spec = JobSpec(
        program=dataclasses.replace(program, mapper=bad),
        inputs=(RAVEN,),
        output=str(tmp_path / "out"),
        r=1,
    )
    with pytest.raises(ValueError, match="bad side output name"):
        local.run(spec, str(tmp_path))


def test_error_names_task(tmp_path):
    @mapper
    def fail(ctx, key, value):
        raise RuntimeError("boom")

    spec = JobSpec(
        program=dataclasses.replace(program, mapper=fail),
        inputs=(RAVEN,),
        output=str(tmp_path / "out"),
        r=1,
    )
    with pytest.raises(RuntimeError, match="boom") as e:
        local.run(spec, str(tmp_path))
    assert e.value.__notes__ == ["in map task 0"]


def test_cli(tmp_path, capsys):
    out = tmp_path / "out"
    main(["run", "--local", "-m", "2", "-r", "3", "wordcount", str(out), RAVEN])
    assert len(list(out.glob("part-r-*"))) == 3
    assert "map.input.records\t" in capsys.readouterr().err
    assert not (out / local.TEMP_DIR).exists()


def test_cli_params(tmp_path, monkeypatch):
    specs = []
    monkeypatch.setattr(local, "run", lambda spec, work: specs.append(spec) or {})
    main(
        [
            "run",
            "--local",
            "--param",
            "k=old",
            "--param",
            "k=a=b",
            "--param",
            "e=",
            "wordcount",
            str(tmp_path),
            RAVEN,
        ]
    )
    assert specs[0].params == {"k": "a=b", "e": ""}
    main(["run", "--local", "-m", "4", "wordcount", str(tmp_path), RAVEN])
    assert (specs[1].m, specs[1].split_size) == (4, 0)


def test_a_machine_error_names_its_task(tmp_path):
    """An error that is not a record's fault is raised as it was."""

    @mapper
    def full(ctx, key, value):
        raise OSError("disk full")

    spec = JobSpec(
        program=dataclasses.replace(program, mapper=full),
        inputs=INPUTS,
        output=str(tmp_path / "out"),
        r=1,
    )
    with pytest.raises(OSError, match="disk full") as e:
        local.run(spec, str(tmp_path))
    assert e.value.__notes__ == ["in map task 0"]


def test_exact_m(tmp_path, monkeypatch):
    planned = []
    real = local.plan_m
    monkeypatch.setattr(local, "plan_m", lambda *a: planned.append(real(*a)) or planned[-1])
    spec = JobSpec(program=program, inputs=INPUTS, output=str(tmp_path / "out"), r=4, m=5)
    local.run(spec, str(tmp_path))
    assert len(planned[0]) == 5
    assert_same_files(CORPUS / "expected", tmp_path / "out")


def test_cli_input_format(tmp_path, capsys):
    # --input-format kv reads what --output-format kv wrote: one record per
    # distinct word of the first job.
    main(
        [
            "run",
            "--local",
            "--output-format",
            "kv",
            "-r",
            "2",
            "wordcount",
            str(tmp_path / "words"),
            RAVEN,
        ]
    )
    first = capsys.readouterr().err
    parts = str(tmp_path / "words" / "part-r-*")
    main(["run", "--local", "--input-format", "kv", "wordcount", str(tmp_path / "again"), parts])
    second = capsys.readouterr().err
    words = re.search(r"reduce\.output\.records\t(\d+)", first)
    records = re.search(r"map\.input\.records\t(\d+)", second)
    assert words and records and words[1] == records[1]


def test_cli_codecs(tmp_path):
    """The codecs change how files are compressed, not what they hold."""
    out, codecs = tmp_path / "out", ["--intermediate-codec", "snappy", "--output-codec", "zstd"]
    main(["run", "--local", "--output-format", "kv", *codecs, "wordcount", str(out), RAVEN])
    main(["run", "--local", "wordcount", str(tmp_path / "plain"), RAVEN])
    part = out / "part-r-00000"
    assert part.read_bytes()[5] == kv.CODEC_ZSTD
    with open(part, "rb") as f:
        lines = b"".join(b"%s\t%s\n" % pair for pair in kv.read(f))
    assert lines == (tmp_path / "plain" / "part-r-00000").read_bytes()


def test_cli_globs_once(tmp_path):
    (tmp_path / "[a].txt").write_bytes(Path(RAVEN).read_bytes())  # "[a]" is glob syntax
    main(["run", "--local", "wordcount", str(tmp_path / "out"), str(tmp_path / "*.txt")])
    assert (tmp_path / "out" / "part-r-00000").stat().st_size > 0


@pytest.mark.parametrize(
    "args, want",
    [
        (["run", "wordcount", "out", RAVEN], "only --local"),
        (["run", "--local", "nope", "out", RAVEN], "No module named"),
        (["run", "--local", "--output-codec", "zstd", "wordcount", "out", RAVEN], "only kv does"),
        (["run", "--local", "wordcount", "out", "missing"], "no input matches"),
        (["run", "--local", "-r", "0", "wordcount", "out", RAVEN], "at least 1"),
        (["run", "--local", "-m", "-1", "wordcount", "out", RAVEN], "m must not be negative"),
        (["run", "--local", "--param", "novalue", "wordcount", "out", RAVEN], "is not NAME=VALUE"),
        (["run", "--local", "--input-format", "csv", "wordcount", "out", RAVEN], "invalid choice"),
    ],
)
def test_cli_errors(capsys, args, want):
    with pytest.raises(SystemExit):
        main(args)
    assert want in capsys.readouterr().err


def test_load():
    assert load("wordcount") is program
    assert load("mapreduce_reloaded.examples.wordcount:program") is program
    job_file = load(str(Path(__file__).parents[2] / "examples/wordcount.py"))
    assert job_file.reducer is job_file.combiner and job_file is not program
    with pytest.raises(TypeError, match="not a Program"):
        load("mapreduce_reloaded.examples.wordcount:wc_map")


@pytest.mark.parametrize(
    "platform, limits, want",
    [
        ("linux", (1024, 4096), (4096, 4096)),
        ("darwin", (256, 2**40), (10240, 2**40)),  # OPEN_MAX, as Go
        ("linux", (1024, resource.RLIM_INFINITY), (10240, resource.RLIM_INFINITY)),
        ("linux", (4096, 4096), None),  # already there
    ],
)
def test_raise_open_file_limit(monkeypatch, platform, limits, want):
    set_to = []
    monkeypatch.setattr(local.sys, "platform", platform)
    monkeypatch.setattr(resource, "getrlimit", lambda _: limits)
    monkeypatch.setattr(resource, "setrlimit", lambda _, v: set_to.append(v))
    local.raise_open_file_limit()
    assert set_to == ([want] if want else [])


def test_raise_open_file_limit_keeps_a_limit_it_cannot_raise(monkeypatch):
    def refuse(*_):
        raise ValueError("not allowed")

    monkeypatch.setattr(resource, "getrlimit", lambda _: (256, 4096))
    monkeypatch.setattr(resource, "setrlimit", refuse)
    local.raise_open_file_limit()  # no error
