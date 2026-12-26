"""The interoperability matrix of docs/interop.md (#39): the Go and the Python
coordinator, each with Go workers, Python workers, and both at once, as
processes over localhost sockets. Every job must give the expected output,
byte for byte, whoever ran its tasks. Skipped or failed without Go as
test_coordinator_e2e.py, whose clusters it uses."""

import json
import signal
from pathlib import Path

import pytest
from google.protobuf.timestamp_pb2 import Timestamp
from test_coordinator_e2e import (  # noqa: F401 - bin_dir and cluster are fixtures
    BAD_JOB,
    ROOT,
    bin_dir,
    cluster,
    mr,
    parts,
    pytestmark,
)

from mapreduce_reloaded.client import Client
from mapreduce_reloaded.gen.mapreduce.v1 import coordinator_pb2, types_pb2

CORPUS = str(ROOT / "testdata/corpus") + "/*.txt"
COORDINATORS = pytest.mark.parametrize("coordinator", ["go", "python"])
EXAMPLES, PACKAGED = ROOT / "examples", ROOT / "python/mapreduce_reloaded/examples"
JOB_FILES = {
    ("wordcount", "go"): str(EXAMPLES / "wordcount.go"),
    ("wordcount", "python"): str(EXAMPLES / "wordcount.py"),
    ("invertedindex", "go"): str(EXAMPLES / "invertedindex.go"),
    # The built-in Python programs are job files as they are.
    ("invertedindex", "python"): str(PACKAGED / "invertedindex.py"),
    ("distsort", "go"): str(EXAMPLES / "distsort.go"),
    ("distsort", "python"): str(PACKAGED / "distsort.py"),
}
WORKERS = {"go": ["go"] * 2, "python": ["python"] * 2, "mixed": ["go", "python"]}


def ran(c, kind):
    """How many tasks of kind ("map" or "reduce") each worker finished."""
    return [
        sum("task ended" in line and f"{kind}" in line for line in w.output().splitlines())
        for w in c.workers
    ]


@COORDINATORS
@pytest.mark.parametrize("workers", WORKERS)
def test_matrix(cluster, bin_dir, tmp_path, coordinator, workers):  # noqa: F811
    """Word count, the inverted index and the distributed sort: built into the
    workers, with map output on the workers and in shared storage, plain and
    compressed, and as job files in both languages."""
    c = cluster(WORKERS[workers], coordinator=coordinator, hosts=True)
    examples = json.loads((ROOT / "testdata/examples/jobs.json").read_text())
    for program in ("wordcount", "invertedindex", "distsort"):
        if program == "wordcount":
            args, inputs, want = [], [CORPUS], ROOT / "testdata/corpus/expected"
        else:
            params = examples[program].get("params") or {}
            args = [a for k in sorted(params) for a in ("-param", f"{k}={params[k]}")]
            inputs = [str(ROOT / i) for i in examples[program]["inputs"]]
            want = ROOT / "testdata/examples" / program / "expected/r4"
        for code, shuffle, codec in (
            (program, "worker", "zstd"),
            (program, "storage", "none"),
            (JOB_FILES[program, "go"], "worker", "none"),
            (JOB_FILES[program, "python"], "worker", "none"),
        ):
            out = tmp_path / f"{Path(code).name}-{shuffle}"
            options = ["-shuffle", shuffle, "-intermediate-codec", codec, "-m", "8", "-r", "4"]
            st = c.wait(c.submit(*options, *args, code, str(out), *inputs), 40)
            assert st["state"] == "SUCCEEDED", (code, shuffle, st)
            assert parts(out) == parts(want), (code, shuffle)
    tasks = [m + r for m, r in zip(ran(c, "map"), ran(c, "reduce"), strict=True)]
    assert all(tasks), f"tasks by worker: {tasks}; every worker must have had some"


@COORDINATORS
@pytest.mark.parametrize("killed", [0, 1])
def test_mixed_cluster_loses_a_worker(cluster, bin_dir, tmp_path, coordinator, killed):  # noqa: F811
    """Either kind of worker does again what a dead one of the other kind did
    (§3.3)."""
    text = b"".join(p.read_bytes() for p in sorted((ROOT / "testdata/corpus").glob("*.txt")))
    (tmp_path / "words.txt").write_bytes(text * 4)
    input = str(tmp_path / "words.txt")
    mr(bin_dir, "run", "-local", "-m", "12", "-r", "4", "wordcount", str(tmp_path / "ref"), input)
    c = cluster(["go", "python"], coordinator=coordinator)
    job, out = c.mid_map(tmp_path, input)
    c.workers[killed].stop(signal.SIGKILL, 5)
    c.signal_workers(signal.SIGCONT)
    st = c.wait(job, 45)
    assert st["state"] == "SUCCEEDED", st
    assert parts(out) == parts(tmp_path / "ref")


BAD_PYTHON_JOB = """
from mapreduce_reloaded.api import Program, mapper, reducer

@mapper
def m(ctx, offset, line):
    if ctx.task.index == 0 and offset == b"0":
        raise ValueError("bad record")
    yield line, b""

@reducer
def r(ctx, key, values):
    yield key, b""

program = Program(m, r)
"""


@COORDINATORS
def test_job_files_go_to_workers_that_run_them(cluster, bin_dir, tmp_path, coordinator):  # noqa: F811
    """Without -python and -mr, each job file on a mixed cluster runs on the
    worker of its language alone (ADR 0027), with bad records skipped as
    usual."""
    c = cluster(["python", "go"], coordinator=coordinator)
    before = [0, 0]
    for name, source, other in (("bad.go", BAD_JOB, 0), ("bad.py", BAD_PYTHON_JOB, 1)):
        (tmp_path / name).write_text(source)
        out = tmp_path / f"{name}.out"
        st = c.wait(c.submit("-m", "4", "-r", "2", str(tmp_path / name), str(out), CORPUS), 40)
        assert st["state"] == "SUCCEEDED" and st["skipped.records"] == "1", (name, st)
        now = [m + r for m, r in zip(ran(c, "map"), ran(c, "reduce"), strict=True)]
        assert now[other] == before[other] and now[1 - other] > before[1 - other], (name, now)
        before = now


@COORDINATORS
@pytest.mark.parametrize("worker, name", [("python", "bad.go"), ("go", "bad.py")])
def test_a_host_names_the_bad_record(cluster, bin_dir, tmp_path, coordinator, worker, name):  # noqa: F811
    """A job file in the other language runs in a host, whose user code's
    crashes say which record they are for, so that it is skipped (§4.6); one
    that does not load fails its job at once."""
    c = cluster([worker], coordinator=coordinator, hosts=True)
    job_file, out = tmp_path / name, tmp_path / "out"
    job_file.write_text(BAD_JOB if name == "bad.go" else BAD_PYTHON_JOB)
    st = c.wait(c.submit("-m", "4", "-r", "2", str(job_file), str(out), CORPUS), 40)
    assert st["state"] == "SUCCEEDED" and st["skipped.records"] == "1", st
    assert "bad record" in c.workers[0].output()
    if name == "bad.py":
        job_file.write_text("import nothing_like_it\n")
        st = c.wait(c.submit("-r", "2", str(job_file), str(tmp_path / "none"), CORPUS), 40)
        assert st["state"] == "FAILED" and "nothing_like_it" in st["error"], st


@COORDINATORS
def test_coordinator_recovers_the_others_log(cluster, bin_dir, tmp_path, coordinator):  # noqa: F811
    """A coordinator killed mid-job and replaced by the other kind, on the
    same -data-dir, finishes the job from the first one's log (ADR 0007)."""
    text = b"".join(p.read_bytes() for p in sorted((ROOT / "testdata/corpus").glob("*.txt")))
    (tmp_path / "words.txt").write_bytes(text * 8)
    input = str(tmp_path / "words.txt")
    mr(bin_dir, "run", "-local", "-m", "12", "-r", "4", "wordcount", str(tmp_path / "ref"), input)
    c = cluster(["go", "python"], wal=True, coordinator=coordinator)
    job, out = c.mid_map(tmp_path, input)
    c.coord.stop(signal.SIGKILL, 5)
    c.kind = {"go": "python", "python": "go"}[coordinator]
    c.start_coordinator()
    c.signal_workers(signal.SIGCONT)
    st = c.wait(job, 45)
    assert st["state"] == "SUCCEEDED", st
    assert parts(out) == parts(tmp_path / "ref")


def two_jobs(c, jobs, tmp_path):
    """Submits a word count and an inverted index of the same input while the
    workers are stopped, one with mr and one, a job file, over HTTP. Returns
    the output directory of each by its ID."""
    text = b"".join(p.read_bytes() for p in sorted((ROOT / "testdata/corpus").glob("*.txt")))
    words = tmp_path / "words.txt"
    words.write_bytes(text * 2)
    outs = [tmp_path / "count", tmp_path / "index"]
    c.signal_workers(signal.SIGSTOP)
    first = c.submit("-m", "12", "-r", "3", "wordcount", str(outs[0]), str(words))
    index = JOB_FILES["invertedindex", "python"]
    second = jobs.submit(index, words, outs[1], num_map_tasks=12, num_reduce_tasks=3)
    for name, program in (("ref-count", "wordcount"), ("ref-index", "invertedindex")):
        c.mr("run", "-local", "-m", "12", "-r", "3", program, str(tmp_path / name), str(words))
    return {first: outs[0], second: outs[1]}


def check_two_jobs(jobs, outs, tmp_path):
    """Waits for both jobs of two_jobs and checks their outputs."""
    for job, ref in zip(outs, ("ref-count", "ref-index"), strict=True):
        jobs.wait(job, timeout=60, poll=0.05)
        assert parts(outs[job]) == parts(tmp_path / ref), ref


def nanos(t: Timestamp) -> int:
    return t.ToNanoseconds()


@COORDINATORS
@pytest.mark.parametrize("workers", WORKERS)
def test_two_jobs_share_the_cluster(cluster, bin_dir, tmp_path, coordinator, workers):  # noqa: F811
    """Two concurrent jobs both give the right output, and the cluster is
    shared fairly (#52): while both have map tasks to start, a free worker
    goes to the one with the fewest attempts running."""
    c = cluster(WORKERS[workers] * 2, coordinator=coordinator, hosts=True, api=True)
    jobs = Client(f"http://{c.http}")
    outs = two_jobs(c, jobs, tmp_path)
    c.signal_workers(signal.SIGCONT)
    check_two_jobs(jobs, outs, tmp_path)
    assert [(s.status.job_id, s.program) for s in jobs.jobs()] == list(
        zip(outs, ("wordcount", "invertedindex.py"), strict=True)
    )

    maps = {
        job: [a for a in jobs.attempts(job) if a.kind == types_pb2.TASK_KIND_MAP] for job in outs
    }
    both = max(nanos(jobs.status(job).submitted_at) for job in outs)
    checked = overlapped = 0
    for job, other in (tuple(outs), tuple(reversed(outs))):
        # A backup starts once neither job has a task left to start (§3.6).
        last = max(nanos(a.started_at) for a in maps[other] if not a.backup)
        for a in maps[job]:
            at = nanos(a.started_at)
            if not both < at < last:
                continue
            running = {
                j: sum(nanos(b.started_at) < at < nanos(b.ended_at) for b in maps[j]) for j in outs
            }
            assert running[job] <= running[other], (job, a, running)
            checked += 1
            overlapped += running[other] > 0
    assert checked >= 8 and overlapped >= 8, "the jobs hardly ran at the same time"


@COORDINATORS
def test_two_jobs_outlive_their_coordinator(cluster, bin_dir, tmp_path, coordinator):  # noqa: F811
    """Two running jobs both finish on the other kind of coordinator, from
    the first one's log (ADR 0007)."""
    c = cluster(["go", "python"], wal=True, coordinator=coordinator, hosts=True, api=True)
    jobs = Client(f"http://{c.http}")
    outs = two_jobs(c, jobs, tmp_path)
    c.signal_workers(signal.SIGCONT)
    for job in outs:
        c.wait(job, 30, lambda st: not st.get("map", "0/").startswith("0/"))
    c.signal_workers(signal.SIGSTOP)
    states = [jobs.status(job).state for job in outs]
    ended = {coordinator_pb2.JOB_STATE_SUCCEEDED, coordinator_pb2.JOB_STATE_FAILED}
    assert not ended & {*states}, "a job ended before the coordinator was killed"
    c.coord.stop(signal.SIGKILL, 5)
    c.kind = {"go": "python", "python": "go"}[coordinator]
    c.start_coordinator()
    c.signal_workers(signal.SIGCONT)
    check_two_jobs(jobs, outs, tmp_path)
