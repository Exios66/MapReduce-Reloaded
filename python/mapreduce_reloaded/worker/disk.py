"""Manages a worker's disk, mirroring go/internal/worker/disk.go and
go/cmd/worker's work directories.

Map output, kept in one directory per job under the work directory, is
deleted once the coordinator says the job has ended, as the paper deletes
intermediate files when a job is done.
"""

import fcntl
import logging
import os
import re
import shutil
import tempfile
from collections.abc import Collection, Iterator
from contextlib import contextmanager, suppress

log = logging.getLogger("mapreduce_reloaded.worker")

# The directories prune may delete: the coordinator's job IDs, job-<n>, or
# job-<p>-<n> from a coordinator without a log, whose prefix p is its start
# time in base 36. A work directory that holds anything else keeps it.
JOB_DIR = re.compile(r"job-([0-9a-z]{12,13}-)?[0-9]+", re.ASCII)

# How much older than the heartbeat a directory must be to be deleted, in
# seconds, since some file systems keep modification times in whole seconds or
# two: a job's directory made just after the heartbeat was sent could
# otherwise appear older than it.
PRUNE_SLACK = 3.0


def prune(
    work_dir: str, active: Collection[str], sent: float, slack: float = PRUNE_SLACK
) -> list[tuple[str, int]]:
    """Deletes the job directories under work_dir that are not in active, as of
    a heartbeat sent at sent, and returns the job and size of each. One
    modified less than slack before sent is kept: it may belong to a job
    submitted after the coordinator answered. Errors are logged, and the next
    call tries again."""
    try:
        entries = list(os.scandir(work_dir))
    except FileNotFoundError:
        return []  # made by the first task, so there is nothing to prune
    except OSError as e:
        log.warning("listing map output: %s", e)
        return []
    pruned = []
    for e in entries:
        if e.name in active or not JOB_DIR.fullmatch(e.name):
            continue
        try:
            if (
                not e.is_dir(follow_symlinks=False)
                or e.stat(follow_symlinks=False).st_mtime >= sent - slack
            ):
                continue
            size = dir_size(e.path)
            shutil.rmtree(e.path)
        except OSError as err:
            log.warning("deleting map output of %s: %s", e.name, err)
            continue
        pruned.append((e.name, size))
        log.info("deleted the map output of an ended job: %s, %d bytes", e.name, size)
    return pruned


def dir_size(dir: str) -> int:
    """Returns the bytes in the files under dir, as far as it can read."""
    n = 0
    for root, _, names in os.walk(dir):
        for name in names:
            path = os.path.join(root, name)
            with suppress(OSError):
                if not os.path.islink(path):
                    n += os.lstat(path).st_size
    return n


def free_bytes(dir: str) -> int:
    """Returns the bytes free to unprivileged users on dir's file system."""
    st = os.statvfs(dir)
    return st.f_bavail * st.f_frsize


# A worker without -work-dir keeps its map output in a temporary directory,
# which it removes when it exits cleanly. A worker that is killed cannot, so
# each holds a lock on its directory while it runs, and a starting worker
# deletes every other whose lock it can take. The Go worker names, marks and
# locks its directories the same way, and explains why (workdir_unix.go), so
# either deletes those that the other left.
_PREFIX = "mr-worker-"
_MARKER = ".lock"  # written once its worker holds the lock; no other is swept
_ATTEMPTS = 5


@contextmanager
def temp_work_dir(parent: str | None = None) -> Iterator[str]:
    """Makes a work directory under parent, or the system's temporary
    directory, after deleting those of dead workers there. It is removed, and
    its lock dropped, at the end of the with block."""
    parent = parent or tempfile.gettempdir()
    _reap_dead(parent)
    dir, fd = _make(parent)
    try:
        yield dir
    finally:
        shutil.rmtree(dir, ignore_errors=True)
        os.close(fd)


def _make(parent: str) -> tuple[str, int]:
    """Returns a new directory under parent and the descriptor that locks it."""
    for _ in range(_ATTEMPTS):
        dir, fd = tempfile.mkdtemp(prefix=_PREFIX, dir=parent), None
        with suppress(FileNotFoundError):  # a sweep already deleted it
            fd = _lock(dir)
        if fd is not None:
            try:
                open(os.path.join(dir, _MARKER), "x").close()
                return dir, fd
            except BaseException:
                shutil.rmtree(dir, ignore_errors=True)
                os.close(fd)
                raise
        shutil.rmtree(dir, ignore_errors=True)  # a sweep took the lock first
    raise OSError("locking a new work directory: swept by another worker every time")


def _lock(dir: str) -> int | None:
    """Takes an exclusive lock on dir, which the kernel drops when the process
    exits, and returns its descriptor, or None if another holds the lock."""
    fd = os.open(dir, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BaseException as e:
        os.close(fd)
        if isinstance(e, BlockingIOError):
            return None
        raise
    return fd


def _reap_dead(parent: str) -> None:
    """Deletes the work directories under parent whose workers have exited."""
    for name in os.listdir(parent):
        dir = os.path.join(parent, name)
        marker = os.path.join(dir, _MARKER)
        if not name.startswith(_PREFIX) or os.path.islink(marker) or not os.path.isfile(marker):
            continue
        try:
            if (fd := _lock(dir)) is None:
                continue
            try:
                shutil.rmtree(dir)
            finally:
                os.close(fd)
        except OSError as e:  # the next worker to start tries again
            log.warning("deleting a dead worker's work directory %s: %s", dir, e)
        else:
            log.info("deleted a dead worker's work directory: %s", dir)
