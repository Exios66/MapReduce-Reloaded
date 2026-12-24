"""The task table, mirroring go/internal/coordinator/tasktable.go."""

import math
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import NamedTuple

from mapreduce_reloaded.gen.mapreduce.v1 import coordinator_pb2, types_pb2

MAP = types_pb2.TASK_KIND_MAP
REDUCE = types_pb2.TASK_KIND_REDUCE
IDLE = types_pb2.TASK_STATE_IDLE
IN_PROGRESS = types_pb2.TASK_STATE_IN_PROGRESS
COMPLETED = types_pb2.TASK_STATE_COMPLETED

# How many attempts must crash on a record before later attempts skip it:
# more than one, so that one crash with another cause loses no record (§4.6).
SKIP_AFTER = 2


class Task(NamedTuple):
    """Names one task of the job."""

    kind: int
    index: int

    def __str__(self):
        return f"{types_pb2.TaskKind.Name(self.kind)} {self.index}"


@dataclass
class _Run:
    """A running attempt."""

    worker: str
    started: float
    backup: bool  # started while another attempt of the task was running (§3.6)
    fraction: float = 0.0  # of its input the worker last reported processed
    reported: float | None = None  # when the coordinator heard it; None before the first report


@dataclass
class _Speed:
    """The sum of 1/duration, in 1/s, over a worker's completed attempts of
    one kind, and their number."""

    sum: float = 0.0
    n: int = 0

    def mean(self) -> float:
        return self.sum / self.n


class LateParams(NamedTuple):
    """The settings of TaskTable.late_backup, from Zaharia et al., "Improving
    MapReduce Performance in Heterogeneous Environments" (OSDI 2008). A zero
    field has no default here: Config fills them in."""

    # The share of the workers that may be running backup attempts at once,
    # with room for at least one.
    speculative_cap: float
    # The percentile of the candidates' progress rates at or below which a
    # task may get a backup.
    slow_task_percentile: float
    # The percentile of the workers' speeds below which a worker gets no
    # backup.
    slow_node_percentile: float
    # How long, in seconds, an attempt must have run before it may get a
    # backup.
    min_runtime: float

    def max_backups(self, n_workers: int) -> int:
        """Returns how many backup attempts n_workers workers may be running
        at once."""
        return max(1, int(self.speculative_cap * n_workers))


def percentile(sorted_values: list[float], p: float) -> float:
    """Returns the p-th percentile of sorted_values, which must not be empty
    unless the result is unused: the linear interpolation between the values
    at the ranks on either side of p/100*(len-1)."""
    if not sorted_values:
        return 0.0
    rank = min(max(p, 0.0), 100.0) / 100 * (len(sorted_values) - 1)
    lo = int(rank)
    if lo + 1 >= len(sorted_values):
        return sorted_values[-1]
    return sorted_values[lo] + (sorted_values[lo + 1] - sorted_values[lo]) * (rank - lo)


@dataclass
class _Task:
    state: int = IDLE
    attempts: int = 0  # attempts started; the next one gets this number
    running: dict[int, _Run] = field(default_factory=dict)  # each running attempt
    worker: str = ""  # worker of the accepted attempt, once completed
    outputs: list = field(default_factory=list)  # map tasks: one per partition, once completed
    crashes: dict[int, int] = field(default_factory=dict)  # attempts that crashed on each record
    # Failed attempts, except fetches of lost map output, and losses of its
    # output from shared storage.
    failures: int = 0
    skip: list[int] = field(default_factory=list)  # records later attempts skip

    def can_back_up(self, worker: str) -> bool:
        """Reports whether the task may get a backup attempt on worker: it is
        in progress with one attempt, on another worker."""
        return (
            self.state == IN_PROGRESS
            and len(self.running) == 1
            and all(r.worker != worker for r in self.running.values())
        )

    def started(self) -> float:
        """Returns when the task's earliest running attempt started."""
        return min(r.started for r in self.running.values())

    def runs_on(self, attempt: int, worker: str) -> bool:
        r = self.running.get(attempt)
        return r is not None and r.worker == worker

    def stop_attempts_on(self, worker: str) -> bool:
        """Stops the task's running attempts on worker, and reports whether
        that made the task idle."""
        stopped = [a for a, r in self.running.items() if r.worker == worker]
        for a in stopped:
            del self.running[a]
        return bool(stopped) and self.idle_if_stopped()

    def crashed(self, n: int) -> bool:
        """Counts an attempt that crashed on record n, and skips n once
        SKIP_AFTER attempts have. Reports whether it added n to the skip list."""
        self.crashes[n] = self.crashes.get(n, 0) + 1
        if self.crashes[n] != SKIP_AFTER:
            return False
        self.skip.append(n)
        return True

    def idle_if_stopped(self) -> bool:
        """Makes an in-progress task with no running attempt idle, and reports
        whether it did."""
        if self.state != IN_PROGRESS or self.running:
            return False
        self.state = IDLE
        return True

    def on_worker(self) -> bool:
        """Reports whether a completed map task's output is on the disk of the
        worker that wrote it, and not in shared storage."""
        return any(o.worker_address for o in self.outputs)


class TaskTable:
    """Tracks the state of a job's M map and R reduce tasks:

        IDLE --assign--> IN_PROGRESS --complete--> COMPLETED
          ^                   |                        |
          +--- fail, or reset_worker on its worker ----+ (map tasks only)

    A task returns to IDLE when its last running attempt fails or its worker
    is lost. A completed map task also returns to IDLE when its worker is
    lost, if its output was on the worker's disk, or when a reduce task
    cannot fetch its output. Output in shared storage outlives the worker
    (ADR 0026), as a completed reduce task's output in the global file system
    does, so such tasks stay done (§3.3). The first attempt to complete wins;
    later reports are rejected.

    Near the end of a phase, an in-progress task may get one backup attempt
    on another worker, so that one slow machine does not hold up the job
    (§3.6). The task that has run longest gets the first backup.
    """

    def __init__(self, m: int, r: int):
        self._maps = [_Task() for _ in range(m)]
        self._reduces = [_Task() for _ in range(r)]
        self._maps_done = 0
        self._reduces_done = 0
        self._skipped = 0  # records on every task's skip list
        self._backups = 0  # backup attempts started
        self._backup_wins = 0  # tasks completed by a backup attempt
        # Replays a log written before the table's rules changed
        # (JobSubmitted.rules 0): a lost worker's completed map tasks all
        # return to IDLE, wherever their output is, and done needs every map
        # task.
        self.legacy = False
        # Each worker's record of completed attempts, per kind of task, for
        # late_backup.
        self._speeds: dict[int, dict[str, _Speed]] = {}

    def next(self, rank: Callable[[int], int] | None = None) -> Task | None:
        """Returns an idle task to run: a map task, or a reduce task once
        every map task has completed (§3.1). If rank is given, it is the map
        task that rank ranks lowest, the first one if several tie. Returns
        None if there is none."""
        kind, tasks = self._phase()
        if kind == REDUCE:
            rank = None
        best, best_rank = None, 0
        for i, ts in enumerate(tasks):
            if ts.state != IDLE:
                continue
            if rank is None:
                return Task(kind, i)
            if (r := rank(i)) < best_rank or best is None:
                best, best_rank = i, r
        return None if best is None else Task(kind, best)

    def backup(self, worker: str) -> Task | None:
        """Returns the in-progress task of the current phase that may get a
        backup attempt on worker and whose attempt started first, so the
        likeliest straggler is backed up first (§3.6), or None."""
        kind, tasks = self._phase()
        best = None
        for i, ts in enumerate(tasks):
            if ts.can_back_up(worker) and (best is None or ts.started() < tasks[best].started()):
                best = i
        return None if best is None else Task(kind, best)

    def late_backup(self, worker: str, now: float, p: LateParams, n_workers: int) -> Task | None:
        """Returns the in-progress task of the current phase that should get a
        backup attempt on worker at now, following LATE (Zaharia et al. 2008),
        or None. n_workers is the number of registered workers. Its rules:

        1. If the running backup attempts number at least speculative_cap of
           n_workers (rounded down, but at least 1), there is none.
        2. A worker's speed is the mean of 1/duration over its completed
           attempts of the phase's kind. If worker has completed some and its
           speed is below the slow_node_percentile of the speeds of all
           workers that have, there is none. A worker with no history passes.
        3. The candidates are the tasks that can get a backup on worker (see
           backup) whose one attempt has run for at least min_runtime and has
           reported its progress at least once. An attempt's rate is the
           fraction it reported done divided by the seconds it has run. The
           slow candidates are those with a rate at or below the
           slow_task_percentile of the candidates' rates.
        4. Of those, the task with the most time left, (1-fraction)/rate, wins,
           and a rate of 0 counts as infinite time left. Ties go to the attempt
           that started first, then the lowest task index.

        A percentile is the linear interpolation between the closest ranks of
        the sorted values: at rank p/100*(n-1). backup does not use any of
        this."""
        if self.running_backups() >= p.max_backups(n_workers):
            return None
        kind, tasks = self._phase()
        history = self._speeds.get(kind, {})
        if worker in history:
            speeds = sorted(s.mean() for s in history.values())
            if history[worker].mean() < percentile(speeds, p.slow_node_percentile):
                return None
        candidates = []  # (index, started, rate, time left)
        for i, ts in enumerate(tasks):
            if not ts.can_back_up(worker):
                continue
            for r in ts.running.values():  # the only one
                elapsed = now - r.started
                if elapsed < p.min_runtime or elapsed <= 0 or r.reported is None:
                    continue
                rate = r.fraction / elapsed
                left = (1 - r.fraction) / rate if rate > 0 else math.inf
                candidates.append((i, r.started, rate, left))
        slow = percentile(sorted(c[2] for c in candidates), p.slow_task_percentile)
        best = None
        for c in candidates:
            if c[2] > slow:
                continue
            if best is None or c[3] > best[3] or (c[3] == best[3] and c[1] < best[1]):
                best = c
        return None if best is None else Task(kind, best[0])

    def running_backups(self) -> int:
        """Returns the number of running backup attempts."""
        return sum(r.backup for ts in self._maps + self._reduces for r in ts.running.values())

    def _phase(self):
        """Returns the kind and tasks of the current phase: map tasks until
        every one has completed, then reduce tasks (§3.1)."""
        if self._maps_done == len(self._maps):
            return REDUCE, self._reduces
        return MAP, self._maps

    def assign(self, id: Task, worker: str, started: float) -> int:
        """Starts a new attempt on worker at started, of an idle task, or a
        backup attempt of one running elsewhere, and returns its number."""
        ts = self._task(id)
        backup = ts.state != IDLE
        if backup and not ts.can_back_up(worker):
            state, n = types_pb2.TaskState.Name(ts.state), len(ts.running)
            raise ValueError(
                f"coordinator: assign {id} to {worker}: task is {state} on {n} workers"
            )
        if backup:
            self._backups += 1
        attempt = ts.attempts
        ts.attempts += 1
        ts.running[attempt] = _Run(worker, started, backup)
        ts.state = IN_PROGRESS
        return attempt

    def set_fraction(self, id: Task, attempt: int, worker: str, fraction: float, at: float) -> bool:
        """Records that attempt of task id, running on worker, reported at at
        that it had processed fraction of its input, clamped to 0 to 1.
        Reports whether it recorded it: not if the attempt is not running on
        worker, or fraction is NaN. The attempt keeps the larger of the stored
        and the new fraction, so heartbeats that arrive out of order cannot
        lower it. The paper's rule for backups (backup) ignores the fraction;
        late_backup uses it (ADR 0019)."""
        if not self.runs(id, attempt, worker) or math.isnan(fraction):
            return False
        r = self._task(id).running[attempt]
        r.fraction, r.reported = max(r.fraction, min(max(fraction, 0.0), 1.0)), at
        return True

    def fraction(self, id: Task, worker: str) -> float:
        """Returns the fraction of its input that the attempt of task id
        running on worker last reported processed, or 0 if it has not
        reported or no attempt of the task runs on worker."""
        try:
            running = self._task(id).running.values()
        except ValueError:
            return 0.0
        return next((r.fraction for r in running if r.worker == worker), 0.0)

    def complete(
        self, id: Task, attempt: int, worker: str, outputs=(), at: float | None = None
    ) -> bool:
        """Records that worker finished an attempt, at at if given. A map
        task's outputs must hold one location per partition, in order. Reports
        whether the result was accepted: False if the task already completed
        or the attempt is not running on worker, for example because its
        worker was declared lost. If it was accepted, the time since the
        attempt started is added to worker's record for late_backup; no at,
        or one not after the start, adds nothing."""
        ts = self._task(id)
        if not ts.runs_on(attempt, worker):
            return False
        if id.kind == MAP:
            self._check_outputs(id.index, outputs)
            ts.outputs = list(outputs)
            self._maps_done += 1
        else:
            self._reduces_done += 1
        if ts.running[attempt].backup:
            self._backup_wins += 1
        if at is not None and at > ts.running[attempt].started:
            s = self._speeds.setdefault(id.kind, {}).setdefault(worker, _Speed())
            s.sum, s.n = s.sum + 1 / (at - ts.running[attempt].started), s.n + 1
        ts.running.clear()
        ts.state, ts.worker = COMPLETED, worker
        return True

    def fail(
        self, id: Task, attempt: int, worker: str, f: coordinator_pb2.TaskFailure | None = None
    ):
        """Records that an attempt on worker failed as f says. The task
        becomes idle again unless another attempt is still running. If the
        attempt could not fetch a map output, that map task runs again
        (§3.3); if it crashed on a record, later attempts may skip that record
        (§4.6). Reports for attempts that are not running on worker are
        ignored."""
        ts = self._task(id)
        if not ts.runs_on(attempt, worker):
            return
        del ts.running[attempt]
        ts.idle_if_stopped()
        lost = f.lost_output if f is not None and f.HasField("lost_output") else None
        if lost is None:  # a lost map output is not this task's fault
            ts.failures += 1
        else:
            self._lose(lost)
        if f is not None and f.HasField("failed_record") and ts.crashed(f.failed_record):
            self._skipped += 1

    def failures(self, id: Task) -> int:
        """Returns how many attempts of a task failed, not counting those that
        could not fetch lost map output but, for a map task, counting each
        loss of its output from shared storage. It is 0 for an invalid task."""
        try:
            return self._task(id).failures
        except ValueError:
            return 0

    def skip(self, id: Task) -> list[int]:
        """Returns the records that attempts of a task skip, in the order they
        were added."""
        return list(self._task(id).skip)

    def _lose(self, lost: types_pb2.PartitionLocation):
        """Makes a completed map task idle if its output for lost's partition
        is still where lost says. One already run again elsewhere is kept. A
        lost worker is not the map task's fault, but a loss from shared
        storage counts as a failure of the task, since nothing else bounds how
        often storage that keeps losing files makes it run."""
        i, p, addr = lost.map_index, lost.partition, lost.worker_address
        if not (addr or lost.uri) or i >= len(self._maps):
            return
        ts = self._maps[i]
        if p >= len(ts.outputs) or ts.outputs[p].worker_address != addr:
            return
        if not addr:
            if ts.outputs[p].uri != lost.uri:
                return
            ts.failures += 1
        self._reset(ts)

    def _reset(self, ts: _Task):
        """Makes a completed map task idle again."""
        ts.state, ts.worker, ts.outputs = IDLE, "", []
        self._maps_done -= 1

    def reset_worker(self, worker: str) -> list[Task]:
        """Handles the loss of a worker (§3.3): its running attempts stop, its
        completed map tasks whose output was on its disk must run again, and
        its record of completed attempts for late_backup is forgotten, so that
        a dead worker does not count in the slow-node percentile. Returns the
        tasks that became idle."""
        for history in self._speeds.values():
            history.pop(worker, None)
        reset = []
        for i, ts in enumerate(self._maps):
            if ts.state == COMPLETED:
                if ts.worker == worker and (self.legacy or ts.on_worker()):
                    self._reset(ts)
                    reset.append(Task(MAP, i))
            elif ts.stop_attempts_on(worker):
                reset.append(Task(MAP, i))
        reset += [
            Task(REDUCE, i) for i, ts in enumerate(self._reduces) if ts.stop_attempts_on(worker)
        ]
        return reset

    def stop_all(self):
        """Stops every running attempt, as when the coordinator restarts: the
        attempts' workers will register again under new IDs. Completed tasks
        stay completed; a map output that turns out to be lost is reported by
        the reduce task that cannot fetch it. The workers' records of completed
        attempts are forgotten too: they are under IDs that will not return."""
        self._speeds.clear()
        for ts in self._maps + self._reduces:
            ts.running.clear()
            ts.idle_if_stopped()

    def sources(self, p: int) -> list:
        """Returns where partition p of every map task's output lives, for a
        reduce task. Call it only once all map tasks have completed."""
        return [ts.outputs[p] for ts in self._maps]

    def state(self, id: Task) -> int:
        """Returns the state of a task."""
        return self._task(id).state

    def running(self) -> dict[str, list[Task]]:
        """Returns the tasks each worker is running an attempt of, in order:
        map tasks, then reduce tasks."""
        running: dict[str, list[Task]] = {}
        for kind, tasks in ((MAP, self._maps), (REDUCE, self._reduces)):
            for i, ts in enumerate(tasks):
                for r in ts.running.values():
                    running.setdefault(r.worker, []).append(Task(kind, i))
        return running

    def attempts_running(self) -> int:
        """Returns the number of running attempts."""
        return sum(len(ts.running) for tasks in (self._maps, self._reduces) for ts in tasks)

    def runs(self, id: Task, attempt: int, worker: str) -> bool:
        """Reports whether attempt of task id is running on worker."""
        try:
            return self._task(id).runs_on(attempt, worker)
        except ValueError:
            return False

    def progress(self) -> tuple[int, int]:
        """Returns the number of completed map and reduce tasks. Once the job
        is done every map task counts, even one whose output was then lost."""
        return len(self._maps) if self.done() else self._maps_done, self._reduces_done

    def skipped(self) -> int:
        """Returns the number of records on every task's skip list."""
        return self._skipped

    def backups(self) -> tuple[int, int]:
        """Returns the number of backup attempts started, and of tasks that a
        backup attempt completed (§3.6)."""
        return self._backups, self._backup_wins

    def done(self) -> bool:
        """Reports whether the job is done: every reduce task has completed.
        Each needed every map task's output, so all of those had completed
        too, and one whose output has been lost since need not run again:
        nothing will read it."""
        return self._reduces_done == len(self._reduces) and (
            not self.legacy or self._maps_done == len(self._maps)
        )

    def _task(self, id: Task) -> _Task:
        tasks = {MAP: self._maps, REDUCE: self._reduces}.get(id.kind, [])
        if not 0 <= id.index < len(tasks):
            raise ValueError(f"coordinator: no task {id}")
        return tasks[id.index]

    def _check_outputs(self, index: int, outputs):
        where = f"coordinator: map {index} reported"
        if len(outputs) != len(self._reduces):
            raise ValueError(f"{where} {len(outputs)} outputs, want {len(self._reduces)}")
        for p, o in enumerate(outputs):
            if o is None or not (o.worker_address or o.uri):
                raise ValueError(f"{where} output {p} with no location")
            if o.map_index != index or o.partition != p:
                raise ValueError(f"{where} output {p} as map {o.map_index} partition {o.partition}")
