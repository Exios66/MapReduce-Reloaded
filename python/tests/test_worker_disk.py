"""Tests for how a worker manages its disk, ported from
go/internal/worker/disk_test.go and go/cmd/worker/workdir_test.go."""

import os
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from mapreduce_reloaded.worker import disk
from mapreduce_reloaded.worker.disk import PRUNE_SLACK, dir_size, free_bytes, prune, temp_work_dir


def job(dir, name, at):
    """Makes a job's directory, last modified at at, with 3 bytes in it."""
    d = dir / name
    d.mkdir()
    (d / "map").write_bytes(b"abc")
    os.utime(d, (at, at))


def test_prune(tmp_path):
    """Only the directories of jobs that are not active, and were not written
    since the heartbeat was sent, are deleted."""
    sent = time.time()
    work, external = tmp_path / "work", tmp_path / "external"
    work.mkdir()
    external.mkdir()
    (external / "keep").write_bytes(b"outside")
    for name in ("job-1", "job-dmgsvzla3q28-4", "job-2", "job-x", "job-4-extra", "job-backup-1"):
        job(work, name, sent - 60)
    job(work, "job-3", sent)
    job(work, "job-6", sent - PRUNE_SLACK / 2)  # it may still be written
    (work / "job-4").write_bytes(b"not a directory")
    (work / "job-5").symlink_to(external)

    got = prune(str(work), ["job-2"], sent)
    assert sorted(got) == [("job-1", 3), ("job-dmgsvzla3q28-4", 3)]
    kept = ["job-2", "job-3", "job-4", "job-4-extra", "job-5", "job-6", "job-backup-1", "job-x"]
    assert sorted(os.listdir(work)) == kept
    assert (external / "keep").read_bytes() == b"outside"
    assert prune(str(work), ["job-2"], sent) == []


def test_prune_goes_on_after_an_error(tmp_path, monkeypatch, caplog):
    for name in ("job-1", "job-2"):
        job(tmp_path, name, 0)
    real = os.rmdir

    def rmdir(path, *args, **kw):
        if str(path).endswith("job-1"):
            raise PermissionError("no")
        real(path, *args, **kw)

    monkeypatch.setattr(os, "rmdir", rmdir)
    assert prune(str(tmp_path), [], time.time()) == [("job-2", 3)]
    assert "job-1" in caplog.text
    assert prune(str(tmp_path / "missing"), [], 0) == []  # made by the first task


def test_prune_cannot_list(tmp_path, caplog):
    (tmp_path / "file").touch()
    assert prune(str(tmp_path / "file"), [], 0) == []
    assert "listing map output" in caplog.text


def test_dir_size(tmp_path):
    (tmp_path / "a" / "b").mkdir(parents=True)
    (tmp_path / "a" / "b" / "f").write_bytes(b"12345")
    (tmp_path / "g").write_bytes(b"12")
    (tmp_path / "link").symlink_to(tmp_path / "g")
    assert dir_size(str(tmp_path)) == 7


def test_free_bytes(tmp_path):
    assert free_bytes(str(tmp_path)) > 0
    with pytest.raises(OSError):
        free_bytes(str(tmp_path / "missing"))


def test_temp_work_dir_reaps_dead_workers(tmp_path):
    """A starting worker deletes the work directory of a worker that exited
    without removing it, and keeps those of live or starting workers. The Go
    worker marks its directories the same way."""

    def mk(name, marked):
        (tmp_path / name / "job-1").mkdir(parents=True)
        if marked:
            (tmp_path / name / ".lock").touch()

    mk("mr-worker-dead", True)
    mk("mr-worker-starting", False)
    mk("not-a-worker", True)
    with temp_work_dir(str(tmp_path)) as live, temp_work_dir(str(tmp_path)) as second:
        names = {os.path.basename(live), os.path.basename(second)}
        assert len(names) == 2 and all(n.startswith("mr-worker-") for n in names)
        assert set(os.listdir(tmp_path)) == names | {"mr-worker-starting", "not-a-worker"}
    assert set(os.listdir(tmp_path)) == {"mr-worker-starting", "not-a-worker"}


def test_temp_work_dir_gives_up(tmp_path, monkeypatch):
    """A directory that a sweep locks first is given up for another, a few
    times; one that cannot be marked is an error. Neither is left behind."""
    monkeypatch.setattr(disk, "_lock", lambda dir: None)
    with pytest.raises(OSError, match="every time"), temp_work_dir(str(tmp_path)):
        pass
    monkeypatch.undo()
    monkeypatch.setattr(disk, "_MARKER", "no/such")
    with pytest.raises(FileNotFoundError), temp_work_dir(str(tmp_path)):
        pass
    assert os.listdir(tmp_path) == []


def test_reaping_goes_on_after_an_error(tmp_path, monkeypatch, caplog):
    for name in ("mr-worker-a", "mr-worker-b"):
        (tmp_path / name).mkdir()
        (tmp_path / name / ".lock").touch()
    real = disk._lock

    def lock(dir):
        if dir.endswith("-a"):
            raise PermissionError("no")
        return real(dir)

    monkeypatch.setattr(disk, "_lock", lock)
    with temp_work_dir(str(tmp_path)):
        assert not (tmp_path / "mr-worker-b").exists()
    assert "mr-worker-a: no" in caplog.text


def test_temp_work_dir_concurrent_starts(tmp_path):
    """Workers that start at the same moment each get a directory that
    survives the others' sweeps."""

    def start(_):
        d = temp_work_dir(str(tmp_path))
        return d, d.__enter__()

    with ThreadPoolExecutor(16) as pool:
        got = list(pool.map(start, range(64)))
    assert len({path for _, path in got}) == 64
    assert all(os.path.isdir(path) for _, path in got)
    for d, _ in got:
        d.__exit__(None, None, None)
    assert os.listdir(tmp_path) == []
