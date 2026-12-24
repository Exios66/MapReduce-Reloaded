"""bench/run.sh's startup permissions and its result.json, without starting the
Compose cluster."""

import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "bench" / "run.sh"


@pytest.mark.parametrize("mask", ["022", "027", "077"])
@pytest.mark.parametrize("existing_data", [False, True])
def test_input_is_accessible_to_nonroot_workers(tmp_path, mask, existing_data):
    startup, marker, _ = SCRIPT.read_text().partition("\nurls=()\n")
    assert marker, "benchmark startup boundary was not found"
    bench = tmp_path / "bench"
    bench.mkdir()
    (bench / "run.sh").write_text(startup)
    (bench / "gen-grep.py").write_text("print('input record')\n")
    data = tmp_path / "data"
    if existing_data:
        data.mkdir(mode=0o700)
    # At Compose startup, the bind mount must already belong to the caller
    # and be traversable. Docker must not create it as root. find's -user and
    # -perm work in GNU and BSD find alike; stat -c is GNU only (#373).
    code = f"""
        umask {mask}
        docker() {{
            [ "$1" != compose ] || {{
                [ -d data ] && [ -n "$(find data -prune -user "$(id -u)")" ] || exit 91
                [ -n "$(find data -prune -perm -0111)" ] || exit 92
            }}
        }}
        source "$0" grep
        trap - EXIT
    """
    subprocess.run(
        ["bash", "-c", code, str(bench / "run.sh")],
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert data.stat().st_uid == os.getuid()
    assert stat.S_IMODE(data.stat().st_mode) & 0o111 == 0o111
    (generated,) = data.glob("bench-input-grep-*.txt")
    assert generated.read_text() == "input record\n"
    assert stat.S_IMODE(generated.stat().st_mode) & 0o444 == 0o444


def result(tmp_path, status):
    """What run.sh writes to result.json when mr submit -wait printed status."""
    program = SCRIPT.read_text().split("<<'EOF'\n", 1)[1].split("\nEOF\n", 1)[0]
    (tmp_path / "status.txt").write_text(status)
    names = (
        "INPUT_BYTES WORKERS SIZE M R SEED INTERVAL START END DIRTY SCENARIO PROGRAM COMMIT DOCKER"
    )
    out = subprocess.run(
        [sys.executable, "-c", program, str(tmp_path / "status.txt")],
        env=os.environ | dict.fromkeys(names.split(), "1"),
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(out.stdout)["job"]


def test_result_records_the_job(tmp_path):
    job = result(tmp_path, "job-1\tSUCCEEDED\nmap\t2/2\nseconds\t1.500\nmap.input.records\t7\n")
    assert job == {
        "id": "job-1",
        "state": "SUCCEEDED",
        "map": "2/2",
        "seconds": 1.5,
        "map.input.records": 7,
    }


def test_result_of_a_job_that_failed_or_was_never_submitted(tmp_path):
    """A failed job's error is several words, and its result is still written."""
    job = result(tmp_path, "job-1\tFAILED\nerror\tmap 3: no space left\nmap.input.records\t7\n")
    assert job["error"] == "map 3: no space left" and job["map.input.records"] == 7
    assert result(tmp_path, "") == {}
