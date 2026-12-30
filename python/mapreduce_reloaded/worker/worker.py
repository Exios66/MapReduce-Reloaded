"""Runs tasks for a coordinator (§3.1): registers, then repeatedly asks for a
task, runs it and reports the outcome, until the coordinator says to shut
down. It speaks the same protocol as go/internal/worker, keeps the same files
and retries the same way, so either kind can take over the other's tasks.

An attempt runs on the thread that called run, beside a thread that sends
heartbeats and one that serves map output. They share Python's one
interpreter lock, so a worker keeps one core busy: run one per core.
"""

import logging
import os
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import ExitStack
from functools import partial
from typing import BinaryIO

import grpc

from mapreduce_reloaded import examples, task, udf, udfhost, wire
from mapreduce_reloaded.api import Pair, Program
from mapreduce_reloaded.formats import kv
from mapreduce_reloaded.gen.mapreduce.v1 import (
    coordinator_pb2,
    coordinator_pb2_grpc,
    shuffle_pb2,
    types_pb2,
)
from mapreduce_reloaded.logs import Tail, attrs
from mapreduce_reloaded.scope import Cancelled, Scope
from mapreduce_reloaded.worker.disk import PRUNE_SLACK, free_bytes, prune
from mapreduce_reloaded.worker.metrics import Stats
from mapreduce_reloaded.worker.shuffle import Clients, IdleError

_log = logging.getLogger("mapreduce_reloaded.worker")

# How long to wait when the coordinator sends no assignment this worker
# understands, and before registering again, in seconds.
DEFAULT_WAIT = 1.0

# How much of what an attempt's user code logs, in bytes, its report carries
# to the coordinator: the end of it, for mr logs.
MAX_LOG = 4 << 10

# gRPC refuses a report over 4 MiB, and user code may put its data in one: the
# most bytes of a report, before its log and that field's header, and
# characters of an error in it.
MAX_REPORT = (4 << 20) - MAX_LOG - 8
MAX_MESSAGE = 10_000

# What a fetch that fails for good says of the worker that holds the output:
# it is gone, or no longer has it (§3.3).
_LOST = frozenset(
    [
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.NOT_FOUND,
        grpc.StatusCode.DEADLINE_EXCEEDED,
    ]
)

# The errors of a coordinator that is stopping, away, or broken for one call.
_REGISTER_AGAIN = frozenset(
    [grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.CANCELLED, grpc.StatusCode.INTERNAL]
)


def capabilities(programs: Mapping[str, Program], go: bool = False) -> types_pb2.WorkerCapabilities:
    """Says what a worker with programs can run, for WorkerInfo (ADR 0027):
    job files in Python and, if go, in Go, nothing that is not a
    local file, and only the codecs whose packages are installed."""
    return types_pb2.WorkerCapabilities(
        programs=sorted(programs),
        job_file_languages=[wire.GO, wire.PYTHON] if go else [wire.PYTHON],
        codecs=kv.available_codecs(),
    )


class Forgotten(Exception):
    """The coordinator no longer knows this worker: it declared it dead
    (§3.3), or restarted."""


class Fatal(Exception):
    """An attempt failed as every attempt of its job would (#176)."""


class LostOutput(Exception):
    """A map output's worker is gone, or the output is missing or damaged
    where it was written (§3.3), so its map task must run again."""

    def __init__(self, src: types_pb2.PartitionLocation, cause: BaseException):
        where = src.worker_address or src.uri
        super().__init__(f"map {src.map_index} output at {where}: {_describe(cause)}")
        self.src = src


def _describe(e: BaseException) -> str:
    if isinstance(e, grpc.RpcError):  # whose str is a page long
        return f"{e.code().name}: {e.details()}"
    return task.describe(e)


class Worker:
    """Runs tasks for one coordinator, and writes map output under work_dir.
    If info.shuffle_address is set, the caller serves work_dir there with a
    shuffle.Server; otherwise every worker must share work_dir.

    programs are the programs it can run, by name, and go_host the command that
    runs Go job files, if any (ADR 0029). It takes no task while
    work_dir's file system has under min_free bytes free, as free_bytes tells
    it, asking again every disk_poll seconds. keep_ended_jobs keeps the map
    output of jobs that have ended, for tests and debugging."""

    def __init__(
        self,
        coordinator: coordinator_pb2_grpc.CoordinatorServiceStub,
        work_dir: str,
        info: types_pb2.WorkerInfo,
        *,
        programs: Mapping[str, Program] | None = None,
        go_host: Sequence[str] = (),
        min_free: int = 0,
        keep_ended_jobs: bool = False,
        free_bytes: Callable[[str], int] = free_bytes,
        disk_poll: float = 1.0,
    ):
        self._coordinator, self._work_dir, self._info = coordinator, work_dir, info
        self._programs = examples.programs() if programs is None else programs
        self._go_host = go_host
        self._min_free, self._free_bytes, self._disk_poll = min_free, free_bytes, disk_poll
        self.keep_ended_jobs = keep_ended_jobs
        self.stats = Stats()
        self._pruning = threading.Lock()
        self._clients: Clients

    def run(self, scope: Scope) -> None:
        """Registers and runs tasks until the coordinator says to shut down or
        scope is cancelled, and raises the error of an RPC that failed. If the
        coordinator forgets the worker, cannot be reached, as while it
        restarts, cancels a call, as when it stops, or fails one with INTERNAL,
        as when a handler raises, the worker registers again under a new ID."""
        self._clients = Clients()
        try:
            while not scope.cancelled:
                try:
                    return self._session(scope)
                except Cancelled:
                    continue
                except Forgotten as e:
                    _log.warning("registering again: %s", e)
                except grpc.RpcError as e:
                    if e.code() not in _REGISTER_AGAIN:
                        raise
                    # Registering waits for the coordinator, but it may fail
                    # again at once.
                    scope.wait(DEFAULT_WAIT)
                    _log.warning("registering again: %s", _describe(e))
        finally:
            self._clients.close()

    def _session(self, parent: Scope) -> None:
        """Registers, then runs tasks under that registration, sending
        heartbeats while it does."""
        # Wait for the coordinator to come up: workers may start before it.
        reg = _call(
            parent,
            self._coordinator.RegisterWorker,
            coordinator_pb2.RegisterWorkerRequest(worker=self._info),
            wait_for_ready=True,
        )
        self.stats.add("registrations")
        scope = Scope(parent)
        s = _Session(self, reg.worker_id, scope)
        s.log.info("registered")
        interval = reg.heartbeat_interval.ToTimedelta().total_seconds()
        beat = threading.Thread(target=s.heartbeat, args=(interval,), daemon=True)
        beat.start()
        try:
            s.serve()
        except (Cancelled, grpc.RpcError):
            if isinstance(scope.cause, Forgotten):
                raise scope.cause from None
            raise
        finally:
            scope.cancel()
            scope.close()
            beat.join()

    def wait_for_disk(self, scope: Scope, paused: Callable[[], bool], log) -> bool:
        """Returns once the work directory's file system has min_free bytes
        free, with True, or with False once paused, which asks the coordinator
        for no task, says that it is shutting down. If the free space cannot
        be read it does not wait."""
        waiting = False
        while True:
            try:
                free = self._free_bytes(self._work_dir)
            except OSError:
                return True
            self.stats.disk_free = free
            if free >= self._min_free:
                if waiting:
                    log.info("disk space is back; taking tasks again: %d bytes free", free)
                return True
            if not waiting:
                want = self._min_free
                log.warning("disk nearly full; not taking tasks: %d of %d bytes free", free, want)
                self.stats.add("disk_waits")
                waiting = True
            if paused():
                return False
            scope.wait(self._disk_poll)
            scope.check()

    def prune(self, active: list[str], sent: float) -> None:
        """Deletes, in the background, the map output of jobs that are not in
        active, as of a heartbeat sent at sent. Only one runs at a time,
        outside the heartbeat thread, so a large delete delays no heartbeat."""
        if self.keep_ended_jobs or not self._pruning.acquire(blocking=False):
            return

        def run():
            try:
                for _, size in prune(self._work_dir, active, sent, PRUNE_SLACK):
                    self.stats.add("pruned_jobs")
                    self.stats.add("pruned_bytes", size)
            finally:
                self._pruning.release()

        threading.Thread(target=run, daemon=True).start()

    def run_map(
        self,
        m: coordinator_pb2.MapTask,
        scope: Scope,
        log,
        progress: Callable[[float], None],
        check: Callable[[coordinator_pb2.TaskSuccess], None],
    ) -> coordinator_pb2.TaskSuccess:
        """Runs a map task, and returns where its output partitions are. Calls
        progress with the fraction of the split read. Before it commits its
        output it passes check what it will return, but for the partitions'
        sizes, which are then the largest there can be."""
        spec, id = self._job_spec(m.job), wire.task_id(m.attempt)
        job = m.attempt.task.job_id
        dir = os.path.join(self._work_dir, job)
        os.makedirs(dir, exist_ok=True)
        address, name = self._info.shuffle_address, partial(task.map_output, dir, id.index)
        stored = m.job.shuffle == wire.SHUFFLE_STORAGE
        if stored:
            address, name = "", partial(task.stored_map_output, spec.output, job, id)
        outputs = [
            types_pb2.PartitionLocation(
                map_index=id.index,
                partition=r,
                size_bytes=2**64 - 1,  # until it is known
                worker_address=address,
                uri="" if address else wire.uri(name(r)),
            )
            for r in range(spec.r)
        ]

        def success(counts: dict[str, int]) -> coordinator_pb2.TaskSuccess:
            return coordinator_pb2.TaskSuccess(outputs=outputs, counters=_counters(counts))

        sizes, counts = task.run_map(
            spec,
            id,
            wire.split(m.split),
            dir,
            job=job,
            stored=stored,
            skip=m.skip_records,
            scope=scope,
            check=lambda counts: check(success(counts)),
            progress=progress,
            logger=log,
        )
        for output, size in zip(outputs, sizes, strict=True):
            output.size_bytes = size
        self.stats.add("map_output_bytes", sum(sizes))
        # Not below 0: a user program may count on a framework name too.
        self.stats.add("map_input_bytes", max(0, counts[task.MAP_INPUT_BYTES]))
        return success(counts)

    def run_reduce(
        self,
        m: coordinator_pb2.ReduceTask,
        scope: Scope,
        log,
        progress: Callable[[float], None],
        check: Callable[[coordinator_pb2.TaskSuccess], None],
    ) -> coordinator_pb2.TaskSuccess:
        """Runs a reduce task over the map outputs it lists. Calls progress
        with the fraction of their bytes read. The merge fetches and reduces in
        one pass, so the bytes read measure the whole task. Before it commits
        its output it passes check what it will return."""
        spec, id = self._job_spec(m.job), wire.task_id(m.attempt)
        total, read = sum(src.size_bytes for src in m.sources), 0

        def advance(n: int) -> None:
            nonlocal read
            read += n
            if total:
                progress(read / total)

        def success(counts: dict[str, int]) -> coordinator_pb2.TaskSuccess:
            return coordinator_pb2.TaskSuccess(counters=_counters(counts))

        with ExitStack() as stack:
            job = m.attempt.task.job_id
            sources = [
                _checked(stack.enter_context(self._open(job, src, scope, advance)), src)
                for src in m.sources
            ]
            counts = task.run_reduce(
                spec,
                id,
                sources,
                job=job,
                skip=m.skip_records,
                scope=scope,
                check=lambda counts: check(success(counts)),
                logger=log,
            )
        self.stats.add("reduce_output_bytes", max(0, counts.get(task.REDUCE_OUTPUT_BYTES, 0)))
        return success(counts)

    def _job_spec(self, m: types_pb2.JobSpec):
        try:
            return wire.job_spec(m, self._programs, self._go_host)
        except ValueError as e:
            raise Fatal(str(e)) from e

    def _open(
        self,
        job: str,
        src: types_pb2.PartitionLocation,
        scope: Scope,
        advance: Callable[[int], None],
    ) -> BinaryIO:
        """Opens one map output: from the worker that holds it, or from shared
        storage when its location has no worker address."""
        if not src.worker_address:
            try:
                return _Metered(wire.path(src.uri), advance)
            except FileNotFoundError as e:
                raise LostOutput(src, e) from e

        def fetched(n: int) -> None:
            self.stats.add("shuffle_fetched_bytes", n)
            advance(n)

        req = shuffle_pb2.FetchPartitionRequest(
            job_id=job, map_index=src.map_index, partition=src.partition
        )
        return self._clients.open(src.worker_address, req, scope, fetched)


class _Metered:
    """A file that tells advance how many bytes each read returned."""

    def __init__(self, path: str, advance: Callable[[int], None]):
        self._f, self._advance = open(path, "rb"), advance

    def read(self, n: int) -> bytes:
        data = self._f.read(n)
        self._advance(len(data))
        return data

    def __enter__(self) -> "_Metered":
        return self

    def __exit__(self, *exc) -> None:
        self._f.close()


def _checked(f: BinaryIO, src: types_pb2.PartitionLocation) -> Iterator[Pair]:
    """Yields the records of map output src, read from f. An error that shows
    the output cannot be fetched or is damaged, such as a checksum that does
    not match, says that it is lost: the map task must run again, since every
    attempt to reduce it would fail the same way."""
    try:
        yield from kv.read(f)
    except (kv.FormatError, IdleError) as e:
        raise LostOutput(src, e) from e
    except grpc.RpcError as e:
        if e.code() in _LOST:
            raise LostOutput(src, e) from e
        raise


def _call(scope: Scope, method, req, **options):
    """Calls method, ending the call if scope is cancelled first."""
    call = method.future(req, **options)
    forget = scope.on_cancel(call.cancel)
    try:
        return call.result()
    except grpc.FutureCancelledError:
        scope.check()
        raise
    finally:
        forget()


class _Session:
    """One registration of a worker."""

    def __init__(self, worker: Worker, id: str, scope: Scope):
        self._worker, self._id, self._scope = worker, id, scope
        self.log = logging.LoggerAdapter(_log, attrs(worker=id))
        self._current = Current()

    def serve(self) -> None:
        """Runs tasks until the coordinator says to shut down. Raises
        Forgotten if it does not know the worker, Cancelled once the session's
        scope is cancelled, and other RPC errors as they are. A task that
        fails is reported, and does not end the loop."""
        w = self._worker
        while True:
            if not w.wait_for_disk(self._scope, self._paused, self.log):
                return
            resp = self._request(paused=False)
            kind = resp.WhichOneof("assignment")
            if kind == "map_task":
                report = self._run("map", resp.map_task, w.run_map)
            elif kind == "reduce_task":
                report = self._run("reduce", resp.reduce_task, w.run_reduce)
            elif kind == "shutdown":
                return
            else:
                wait = DEFAULT_WAIT
                if resp.wait.HasField("retry_after"):
                    wait = resp.wait.retry_after.ToTimedelta().total_seconds()
                self._scope.wait(wait)
                self._scope.check()
                continue
            self._scope.check()
            if report is not None:
                self._report(report)

    def _request(self, paused: bool) -> coordinator_pb2.RequestTaskResponse:
        req = coordinator_pb2.RequestTaskRequest(worker_id=self._id, paused=paused)
        try:
            return _call(self._scope, self._worker._coordinator.RequestTask, req)
        except grpc.RpcError as e:
            if e.code() == grpc.StatusCode.NOT_FOUND:
                raise Forgotten("the coordinator forgot this worker") from None
            raise

    def _paused(self) -> bool:
        """Asks for no task, and reports whether to shut down."""
        return self._request(paused=True).HasField("shutdown")

    def _report(self, report: coordinator_pb2.ReportTaskRequest) -> None:
        try:
            _call(self._scope, self._worker._coordinator.ReportTask, report)
        except grpc.RpcError as e:
            if e.code() != grpc.StatusCode.NOT_FOUND:
                raise
            # The coordinator no longer knows the job, as after a restart
            # without its log or once it forgets an ended job: there is no one
            # to tell, and the worker can still run other jobs.
            self.log.warning("report for an unknown job dropped: %s", _describe(e))

    def _run(self, kind: str, m, run) -> coordinator_pb2.ReportTaskRequest | None:
        """Runs one attempt, and returns the report on it, or None if the
        coordinator has nothing to hear: it said to stop it, or the session
        is over."""
        t = m.attempt.task
        name = f"{kind}-{t.index}.{m.attempt.attempt}"
        log = logging.LoggerAdapter(_log, attrs(worker=self._id, job=t.job_id, task=name))
        log.info("task started")
        tail = Tail(MAX_LOG)
        user = logging.LoggerAdapter(tail.logger(_log), log.extra)
        report = coordinator_pb2.ReportTaskRequest(worker_id=self._id, attempt=m.attempt)

        def check(success: coordinator_pb2.TaskSuccess) -> None:
            """Raises ValueError if the report would be too big. The attempt
            checks that before it commits its output: afterwards there is no
            taking it back, and it would keep the job from running again."""
            whole = coordinator_pb2.ReportTaskRequest(
                worker_id=self._id, attempt=m.attempt, success=success
            )
            if (n := whole.ByteSize()) > MAX_REPORT:
                why = f"over {MAX_REPORT}: it has {len(success.counters.values)} counters"
                raise ValueError(f"the task's report is {n} bytes, {why}")

        began, scope = time.monotonic(), Scope(self._scope)
        self._current.start(m.attempt, scope)
        err: BaseException | None = None
        try:
            with self._worker.stats.running(kind):
                done = run(m, scope, user, self._current.advance, check)
                report.success.CopyFrom(done)
        except BaseException as e:  # user code may raise anything, even SystemExit
            err = e
        stopped = self._current.end()
        scope.close()
        ended = attrs(**log.extra["attrs"], seconds=round(time.monotonic() - began, 6), ok=not err)
        _log.info("task ended", extra=ended)
        if stopped:
            log.info("attempt stopped by the coordinator")
            return None
        if self._scope.cancelled:
            return None  # the session ended under the attempt
        if err is not None:
            log.warning("task failed: %s", _describe(err))
            report.failure.CopyFrom(failure(err))
        report.log = tail.text()
        return report

    def heartbeat(self, interval: float) -> None:
        """Tells the coordinator every interval seconds that the worker is
        alive, and which attempt it runs and how far it has got, until the
        session ends. Asking for a task counts as a heartbeat too; these cover
        the time a task runs. The reply may say to stop the attempt (§3.6) or
        to register again, and lists the jobs still running. A failed
        heartbeat is not retried: the next one, or the next task request,
        tells the coordinator."""
        while interval > 0 and not self._scope.wait(interval):
            sent = time.time()
            req = coordinator_pb2.HeartbeatRequest(
                worker_id=self._id, running=self._current.running()
            )
            try:
                resp = _call(self._scope, self._worker._coordinator.Heartbeat, req)
            except (grpc.RpcError, Cancelled):
                continue
            if resp.reregister:
                self._scope.cancel(Forgotten("the coordinator forgot this worker"))
                return
            self._current.stop(resp.cancel)
            if resp.HasField("active_jobs"):
                self._worker.prune(list(resp.active_jobs.job_ids), sent)


def _counters(counts: dict[str, int]) -> types_pb2.Counters:
    # A user's name for one may hold what UTF-8 cannot.
    return types_pb2.Counters(values={udf.text(name): n for name, n in counts.items()})


def failure(e: BaseException) -> coordinator_pb2.TaskFailure:
    """Returns the report of an attempt that failed with e: which record
    crashed the user's code, which map output was lost, or that no attempt of
    the job can run."""
    message = _describe(e) if not isinstance(e, (task.CrashError, LostOutput, Fatal)) else str(e)
    # A path or a user's message may hold what UTF-8 cannot.
    f = coordinator_pb2.TaskFailure(
        message=udf.text(message[:MAX_MESSAGE]),
        fatal=isinstance(e, Fatal) or isinstance(e, udfhost.UserError) and e.fatal,
    )
    if isinstance(e, task.CrashError):
        f.failed_record = e.record
    if isinstance(e, LostOutput):
        f.lost_output.CopyFrom(e.src)
    return f


class Current:
    """The attempt a session runs, shared with its heartbeats."""

    def __init__(self):
        self._mu = threading.Lock()
        self._attempt: types_pb2.TaskAttemptId | None = None  # None between attempts
        self._scope = Scope()
        self._stopped = False
        # The fraction of the attempt's input processed. The attempt writes it
        # once per record or read, so it is not guarded by _mu.
        self._progress = 0.0

    def start(self, attempt: types_pb2.TaskAttemptId, scope: Scope) -> None:
        """Makes attempt, which runs under scope, the current one."""
        with self._mu:
            self._attempt, self._scope = attempt, scope
            self._stopped, self._progress = False, 0.0

    def end(self) -> bool:
        """Ends the current attempt, and reports whether the coordinator said
        to stop it."""
        with self._mu:
            self._attempt = None
            return self._stopped

    def advance(self, fraction: float) -> None:
        """Records that the attempt has processed fraction of its input. What
        it reports never falls and never passes 1."""
        self._progress = max(self._progress, min(fraction, 1.0))

    def running(self) -> list[coordinator_pb2.TaskProgress]:
        """Lists the current attempt, if any, for a heartbeat."""
        with self._mu:
            if self._attempt is None:
                return []
            return [
                coordinator_pb2.TaskProgress(attempt=self._attempt, fraction_done=self._progress)
            ]

    def stop(self, attempts: Sequence[types_pb2.TaskAttemptId]) -> None:
        """Cancels the current attempt if it is one of attempts."""
        with self._mu:
            if self._attempt is not None and self._attempt in attempts:
                self._stopped = True
                self._scope.cancel()
