"""The interoperability matrix of docs/interop.md (#39): the Go and the Python
coordinator, each with Go workers, Python workers, and both at once, as
processes over localhost sockets. Every job must give the expected output,
byte for byte, whoever ran its tasks. Skipped or failed without Go as
test_coordinator_e2e.py, whose clusters it uses."""

import json
import signal

import pytest
from test_coordinator_e2e import (  # noqa: F401 - bin_dir and cluster are fixtures
    BAD_JOB,
    ROOT,
    bin_dir,
    cluster,
    mr,
    parts,
    pytestmark,
)

CORPUS = str(ROOT / "testdata/corpus") + "/*.txt"
COORDINATORS = pytest.mark.parametrize("coordinator", ["go", "python"])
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
    """Word count, the inverted index and the distributed sort, with map
    output on the workers and in shared storage, plain and compressed."""
    c = cluster(WORKERS[workers], coordinator=coordinator)
    examples = json.loads((ROOT / "testdata/examples/jobs.json").read_text())
    for program in ("wordcount", "invertedindex", "distsort"):
        if program == "wordcount":
            args, inputs, want = [], [CORPUS], ROOT / "testdata/corpus/expected"
        else:
            params = examples[program].get("params") or {}
            args = [a for k in sorted(params) for a in ("-param", f"{k}={params[k]}")]
            inputs = [str(ROOT / i) for i in examples[program]["inputs"]]
            want = ROOT / "testdata/examples" / program / "expected/r4"
        for shuffle, codec in (("worker", "zstd"), ("storage", "none")):
            out = tmp_path / f"{program}-{shuffle}"
            options = ["-shuffle", shuffle, "-intermediate-codec", codec, "-m", "8", "-r", "4"]
            st = c.wait(c.submit(*options, *args, program, str(out), *inputs), 40)
            assert st["state"] == "SUCCEEDED", (program, shuffle, st)
            assert parts(out) == parts(want), (program, shuffle)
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


@COORDINATORS
def test_job_files_go_to_go_workers(cluster, bin_dir, tmp_path, coordinator):  # noqa: F811
    """A Go job file on a mixed cluster runs on its Go worker alone (ADR
    0027), with bad records skipped as usual."""
    job_file = tmp_path / "bad.go"
    job_file.write_text(BAD_JOB)
    c = cluster(["python", "go"], coordinator=coordinator)
    out = tmp_path / "out"
    st = c.wait(c.submit("-m", "4", "-r", "2", str(job_file), str(out), CORPUS), 40)
    assert st["state"] == "SUCCEEDED" and st["skipped.records"] == "1", st
    assert ran(c, "map")[0] == ran(c, "reduce")[0] == 0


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
