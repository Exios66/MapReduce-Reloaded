"""Tests for jobs that run at the same time (#52, ADR 0030), ported from
go/internal/coordinator/jobs_test.go."""

import grpc
import pytest
from test_coordinator_server import (
    CTX,
    FAILED,
    MAP,
    MAPPING,
    PENDING,
    REDUCE,
    REDUCING,
    Aborted,
    Coordinator,
    MemLog,
    code,
    outputs,
)

from mapreduce_reloaded.coordinator import Task
from mapreduce_reloaded.coordinator.recover import recover
from mapreduce_reloaded.coordinator.server import (
    MAX_ATTEMPTS,
    MAX_JOB_LOGS,
    MAX_LOG,
    SPECULATION_LATE,
    SPECULATION_PAPER,
    TEMP_DIR,
    Config,
    JobTask,
    Server,
)
from mapreduce_reloaded.gen.mapreduce.v1 import coordinator_pb2, types_pb2


@pytest.fixture
def start(tmp_path):
    """Returns a function that starts, or restarts, a coordinator from the log."""
    logs = []

    def make(**cfg):
        if logs:
            logs.pop().close()
        s, _ = recover(Config(**cfg), str(tmp_path / "coordinator.log"))
        logs.append(s)
        return Coordinator(s)

    yield make
    for s in logs:
        s.close()


@pytest.fixture
def submit(tmp_path):
    """Returns a function that submits word count with m map tasks and one
    reduce task, by default to an output of its own."""
    n = 0

    def job(c, m=1, **spec):
        nonlocal n
        n += 1
        inp = tmp_path / f"in-{n}.txt"
        inp.write_bytes(b"a b\n" * m)
        spec = {"program": "wordcount", "output": str(tmp_path / f"out-{n}"), **spec}
        spec = {"num_reduce_tasks": 1, **spec}
        return c.submit(inputs=[str(inp)], split_size_bytes=4, **spec)

    return job


def ask(c, *workers):
    """Has each worker request a task, and returns the job each got one of."""
    return [c.next(w).task.job_id for w in workers]


def register(c, n):
    return [c.register() for _ in range(n)]


def cancel(c, job):
    return c.s.CancelJob(coordinator_pb2.CancelJobRequest(job_id=job), CTX).status


def list_jobs(c):
    return c.s.ListJobs(coordinator_pb2.ListJobsRequest(), CTX).jobs


def attempts(c, job):
    return c.s.GetJobAttempts(coordinator_pb2.GetJobAttemptsRequest(job_id=job), CTX).attempts


def finish(c, worker, job):
    """Runs a job's one map and one reduce task on worker, which must be
    given no task of another job."""
    for outs in (outputs(0, 1), ()):
        id = c.next(worker)
        assert id.task.job_id == job and c.succeed(worker, id, outs)


def test_jobs_share_the_workers(submit):
    c = Coordinator(Server(Config(backups=False)))
    w = register(c, 6)
    j1, j2 = submit(c, 4), submit(c, 4)
    # The one with the fewest running attempts goes first, then the older.
    assert ask(c, *w[:4]) == [j1, j2, j1, j2]
    # A job that comes late catches up.
    j3 = submit(c, 1)
    assert ask(c, *w[4:]) == [j3, j1]
    assert c.heartbeat(w[0]).active_jobs.job_ids == [j1, j2, j3]
    # Cancelling one frees its share, and leaves the others running.
    cancel(c, j1)
    assert ask(c, *register(c, 3)) == [j2, j2, ""]
    assert c.status(j2).state == MAPPING


def test_priority(submit):
    """A job of higher priority gets every worker it has tasks for; the others
    get the rest."""
    c = Coordinator(Server(Config(backups=False)))
    w = register(c, 5)
    low, normal, high = submit(c, 2, priority=-1), submit(c, 1), submit(c, 2, priority=7)
    assert ask(c, *w) == [high, high, normal, low, low]
    assert [j.priority for j in list_jobs(c)] == [-1, 0, 7]


def test_pending_until_a_task_is_assigned(start, submit):
    c = start()
    first, second = submit(c), submit(c)
    c.next(c.register())
    c = start()
    assert (c.status(first).state, c.status(second).state) == (MAPPING, PENDING)


@pytest.mark.parametrize("mode", [SPECULATION_PAPER, SPECULATION_LATE])
def test_backups_wait_for_every_jobs_tasks(submit, mode):
    """No job gets a backup attempt while another has a task nobody runs."""
    now = [1000.0]
    c = Coordinator(Server(Config(speculation=mode, slow_task_percentile=100, now=lambda: now[0])))
    w = register(c, 4)
    j1 = submit(c)
    run = c.next(w[0])
    now[0] += 60
    c.report_progress(w[0], run, 0.1)
    j2 = submit(c, priority=-1)
    assert ask(c, *w[1:3]) == [j2, j1]
    assert c.status(j1).backup_attempts == 1


def test_jobs_take_turns(submit):
    """Jobs of the same priority take turns, however few workers there are, and
    a new one is next."""
    c = Coordinator(Server(Config(backups=False)))
    w, got = c.register(), []

    def run(times):
        for _ in range(times):
            id = c.next(w)
            got.append(id.task.job_id)
            assert c.succeed(w, id, outputs(id.task.index, 1))

    j1, j2 = submit(c, 3), submit(c, 3)
    run(3)
    j3 = submit(c)
    run(2)
    assert got == [j1, j2, j1, j3, j2]


def test_reduce_attempts_count_too(submit):
    """A job's share is of its reduce tasks as well as its map tasks."""
    c = Coordinator(Server(Config(backups=False)))
    w = register(c, 2)
    j1 = submit(c, num_reduce_tasks=2)
    assert c.succeed(w[0], c.next(w[0]), outputs(0, 2))
    assert ask(c, w[1]) == [j1]
    j2 = submit(c, 3)
    for i in range(2):  # it has no other attempt running, and the first job does
        id = c.next(w[0])
        assert id.task.job_id == j2 and c.succeed(w[0], id, outputs(i, 1))


def test_status_of_several_jobs(submit):
    """Each worker's running tasks, their progress and their loss are those of
    every job."""
    tick = [100.0]
    c = Coordinator(Server(Config(backups=False, worker_timeout=60, clock=lambda: tick[0])))
    w = register(c, 2)
    jobs = [submit(c), submit(c)]
    for i in range(2):
        c.report_progress(w[i], c.next(w[i]), 0.25 * (i + 1))
    workers = {s.worker.id: s for s in c.s.status().workers}
    for i in range(2):
        of = JobTask(jobs[i], Task(MAP, 0))
        assert workers[w[i]].running == [of] and workers[w[i]].progress == {of: 0.25 * (i + 1)}
    tick[0] += 100
    c.s.expire(tick[0])
    assert [a.outcome for j in jobs for a in attempts(c, j)] == ["lost", "lost"]


def test_unrunnable_job_holds_up_no_other(submit):
    """A job no worker can run holds up no other (ADR 0027)."""
    c = Coordinator(Server())
    able = types_pb2.WorkerCapabilities(programs=["wordcount"])
    req = coordinator_pb2.RegisterWorkerRequest(worker=types_pb2.WorkerInfo(capabilities=able))
    w = c.s.RegisterWorker(req, CTX).worker_id
    submit(c, intermediate_codec="zstd", priority=5)
    job = submit(c)
    assert ask(c, w) == [job]


def test_running_jobs_need_outputs_of_their_own(start, submit, tmp_path):
    """Two running jobs may not write to the same output, however it is
    spelled."""
    out = f"{tmp_path}/out"
    job = submit(start(), output=out)
    (tmp_path / "link").symlink_to(tmp_path)
    c = start()
    for same in (
        f"{tmp_path}/link/out",
        out,
        out + "/",
        "file://" + out,
        f"{tmp_path}/x/../out",
        f"{tmp_path}//out",
        "/" + out,
    ):
        with pytest.raises(Aborted, match=job) as e:
            submit(c, output=same)
        assert e.value.code == grpc.StatusCode.ALREADY_EXISTS
    cancel(c, job)
    submit(c, output=out)


def test_no_output_among_temporary_files(submit, tmp_path):
    """The temporary files of an output go when its job ends, so no other
    output may be among them."""
    c = Coordinator(Server(Config()))
    for name in ("_temporary", "_temporary/x"):
        with pytest.raises(Aborted, match="_temporary") as e:
            submit(c, output=f"{tmp_path}/{name}")
        assert e.value.code == grpc.StatusCode.INVALID_ARGUMENT
    submit(c, output=f"{tmp_path}/my_temporary")


def test_recovery_makes_temporary_directories(start, submit, tmp_path):
    """A job that an older coordinator accepted has no directory of its own for
    its temporary files, and gets one when this coordinator takes over."""
    c = start()
    job = submit(c, output=str(tmp_path / "running"))
    cancel(c, submit(c, output=str(tmp_path / "cancelled")))
    own = tmp_path / "running" / TEMP_DIR / job
    own.rmdir()
    start()
    assert own.is_dir()
    assert not (tmp_path / "cancelled" / TEMP_DIR).exists()


def test_recover_several_jobs(start, submit):
    """A lost worker and a restart stop the attempts of every running job, and
    the log recovers them all."""
    tick = [100.0]
    cfg = {"worker_timeout": 60, "clock": lambda: tick[0]}
    c = start(**cfg)
    w = register(c, 2)
    jobs = [submit(c, 2), submit(c, 2)]
    for _ in range(4):  # each job has a map done and a map running on w[0]
        run = c.next(w[0])
        if run.task.index == 0:
            assert c.succeed(w[0], run, outputs(0, 1))
    tick[0] += 100
    c.heartbeat(w[1])
    assert c.s.expire(tick[0]) == w[:1]
    reset = c.s.status().lost[0].tasks
    assert reset == [JobTask(j, Task(MAP, i)) for j in jobs for i in range(2)]
    run = c.next(w[1])
    before = [c.status(j) for j in jobs]
    c = start(**cfg)
    assert [c.status(j) for j in jobs] == before
    assert [st.map_tasks_completed for st in before] == [0, 0]
    w = register(c, 4)
    assert ask(c, *w) == jobs * 2
    c = start(**cfg)  # with attempts of both running
    w = register(c, 4)
    assert ask(c, *w) == jobs * 2, "a task still counts as running"
    assert c.heartbeat(w[0], run).cancel == [run], "an attempt of before the restart still counts"


def test_keep_jobs_of_a_long_job(start, submit):
    """keep_jobs counts ended jobs, from the last to end. A job that outlasts
    younger ones is kept with its records, whatever the log drops around it,
    also if the coordinator restarts with a lower limit."""

    def kept(c):
        return [j.status.job_id for j in list_jobs(c)]

    c = start(keep_jobs=3)
    w = c.register()
    long = submit(c, 2, priority=-1)
    c.succeed(w, c.next(w), outputs(0, 1))
    for _ in range(5):
        finish(c, w, submit(c))
    assert kept(c) == [long, "job-4", "job-5", "job-6"]
    c = start(keep_jobs=1)
    assert kept(c) == [long, "job-6"]
    st = c.status(long)
    assert (st.map_tasks_completed, st.state) == (1, MAPPING)
    c = start(keep_jobs=1)  # from the log that dropped the others
    w = c.register()
    m = c.next(w)
    assert m.task.job_id == long
    assert c.succeed(w, m, outputs(1, 1)) and c.succeed(w, c.next(w))
    # The last to end, and the newest, whose number the next one follows.
    assert kept(c) == [long, "job-6"]
    assert submit(c) == "job-7"


def test_a_healed_server_keeps_a_job_that_never_ended(start, submit):
    """A job whose end the log refused runs on once the log works again, and
    the healed server does not count it among the ended jobs to forget."""
    c = start(keep_jobs=1)
    w = c.register()
    job = submit(c)
    c.succeed(w, c.next(w), outputs(0, 1))
    last = c.next(w)
    c.s._cfg.log.close()
    with pytest.raises(Aborted, match="log"):
        c.succeed(w, last)
    for _ in range(2):
        cancel(c, submit(c))
    assert c.status(job).state == REDUCING


def test_ids_are_not_reused_after_forgetting(start, submit):
    """No ID is given out twice, even if the newest job is the first to be
    forgotten: a client may still ask for it."""
    c = start(keep_jobs=1)
    jobs = [submit(c) for _ in range(3)]
    for job in reversed(jobs):
        cancel(c, job)
    assert submit(start(keep_jobs=1)) == "job-4"


def test_a_job_keeps_its_failure_limit(start, submit, tmp_path):
    """A job keeps the limit on failures it was submitted under: a restart with
    another neither revives a failed job, beside one that now writes to its
    output, nor ends one that ran on."""

    def fail(c, times):
        w = c.register()
        for _ in range(times):
            req = coordinator_pb2.ReportTaskRequest(
                worker_id=w,
                attempt=c.next(w),
                failure=coordinator_pb2.TaskFailure(message="boom"),
            )
            c.s.ReportTask(req, CTX)

    c, out = start(max_task_failures=2), str(tmp_path / "out")
    failed = submit(c, output=out)
    fail(c, 2)
    submit(c, output=out)
    c = start(max_task_failures=5)
    assert c.status(failed).state == FAILED
    long = submit(c, priority=1)
    fail(c, 4)
    c = start(max_task_failures=2)
    assert c.status(long).state == MAPPING


def test_compact_keeps_losses_of_kept_jobs(start, submit):
    """A compacted log keeps the loss of a worker for each job it applied to."""
    tick = [100.0]
    cfg = {"keep_jobs": 1, "worker_timeout": 60, "clock": lambda: tick[0]}
    c = start(**cfg)
    w = c.register()
    long = submit(c)
    c.succeed(w, c.next(w), outputs(0, 1))
    between = submit(c, priority=1)
    tick[0] += 100
    c.s.expire(tick[0])  # both jobs run; the long one loses its map output
    w = c.register()
    finish(c, w, between)
    finish(c, w, submit(c, priority=1))  # forgets the one between
    want = c.status(long)
    assert want.map_tasks_completed == 0
    assert start(**cfg).status(long) == want


def test_recover_spares_a_running_jobs_files(start, submit, tmp_path):
    """A job cancelled before the coordinator died is cleaned up when it comes
    back, unless a running job writes to the same output by another name."""
    c, out = start(), tmp_path / "out"
    cancel(c, submit(c, output=str(out)))
    submit(c, output=f"{out}/")
    submit(c)
    start()
    assert (out / TEMP_DIR).is_dir()


def test_get_job_attempts(submit):
    """A job's attempts can be read with their errors and the end of their
    logs, which stay out of the coordinator's own log."""
    log = MemLog()
    c = Coordinator(Server(Config(log=log)))
    w = c.register()
    job = submit(c)

    def report(text, **outcome):
        req = coordinator_pb2.ReportTaskRequest(worker_id=w, attempt=c.next(w), log=text, **outcome)
        c.s.ReportTask(req, CTX)

    report("SECRET\n", failure=coordinator_pb2.TaskFailure(message="boom"))
    report("é" * MAX_LOG, success=coordinator_pb2.TaskSuccess(outputs=outputs(0, 1)))
    c.next(w)
    one, two, three = attempts(c, job)
    assert (one.outcome, one.error, one.log) == ("failed", "boom", "SECRET\n")
    assert (one.kind, one.worker_id) == (MAP, w)
    assert one.HasField("started_at") and one.HasField("ended_at")
    assert (two.outcome, two.error, two.attempt) == ("completed", "", 1)
    assert two.log == "é" * (MAX_LOG // 2)
    assert (three.kind, three.outcome, three.HasField("ended_at")) == (REDUCE, "", False)
    assert not any("SECRET" in str(b) for b in log.records)

    get = c.s.GetJobAttempts
    unknown = coordinator_pb2.GetJobAttemptsRequest(job_id="job-9")
    assert code(get, unknown) == grpc.StatusCode.NOT_FOUND
    log.err = OSError("disk full")
    with pytest.raises(Aborted):
        cancel(c, job)
    req = coordinator_pb2.GetJobAttemptsRequest(job_id=job)
    assert code(get, req) == grpc.StatusCode.UNAVAILABLE


def test_get_job_attempts_of_an_ended_job(submit):
    """An attempt that was running when its job ended is not running any
    more: it was abandoned when the job ended."""
    c = Coordinator(Server())
    w = c.register()
    job = submit(c)
    c.next(w)
    st = cancel(c, job)
    (a,) = attempts(c, job)
    assert (a.outcome, a.ended_at) == ("abandoned", st.finished_at)


def test_attempt_logs_are_bounded(submit):
    """A job keeps its most recent logs, up to MAX_JOB_LOGS bytes."""
    s = Server()
    j = s._jobs[submit(Coordinator(s))]
    n = MAX_JOB_LOGS // MAX_LOG + 3
    for i in range(n):
        s._attempt(j, Task(MAP, i), 0, "w1", 1.0, False)
        j.reported(Task(MAP, i), 0, "w1", "", "x" * 2 * MAX_LOG)
    assert [bool(a.log) for a in j.attempts] == [False] * 3 + [True] * (n - 3)
    assert sum(len(a.log) for a in j.attempts) == MAX_JOB_LOGS
    j.reported(Task(MAP, 5), 0, "another", "", "y")
    assert j.attempts[5].log.startswith("x"), "took a log from another worker than the attempt's"
    for i in range(MAX_ATTEMPTS):  # attempts that drop off take their logs along
        s._attempt(j, Task(REDUCE, i), 0, "w1", 1.0, False)
    assert j.log_bytes == 0
    # So that the attempts of a job that fails a lot fit in one gRPC reply.
    j.reported(Task(REDUCE, 0), 0, "w1", "x" + "é" * MAX_LOG, "")
    assert j.attempts[0].error == "x" + "é" * (MAX_LOG // 2 - 1)
