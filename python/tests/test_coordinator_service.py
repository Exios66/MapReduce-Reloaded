"""Tests for cancelling and listing jobs, worker capabilities, and map output
in shared storage, ported from go/internal/coordinator/service_test.go."""

import grpc
import pytest
from test_coordinator_server import (
    CTX,
    FAILED,
    MAP,
    MAPPING,
    PENDING,
    REDUCE,
    SUCCEEDED,
    Coordinator,
    MemLog,
    code,
    outputs,
)
from test_coordinator_state import shared_outputs

from mapreduce_reloaded import wire
from mapreduce_reloaded.coordinator.recover import recover
from mapreduce_reloaded.coordinator.server import TEMP_DIR, Config, Server, missing
from mapreduce_reloaded.gen.mapreduce.v1 import coordinator_pb2, log_pb2, types_pb2

CANCELLED = coordinator_pb2.JOB_STATE_CANCELLED


@pytest.fixture
def one_line(tmp_path):
    p = tmp_path / "in.txt"
    p.write_bytes(b"a b\n")
    return str(p)


@pytest.fixture
def start(tmp_path):
    """Returns a function that starts, or restarts, a coordinator from the log."""
    logs = []

    def make(cfg=None):
        if logs:
            logs.pop().close()
        s, _ = recover(cfg or Config(), str(tmp_path / "coordinator.log"))
        logs.append(s)
        return Coordinator(s)

    yield make
    for s in logs:
        s.close()


def submit(c, one_line, output, r=1, **job):
    job = {"program": "wordcount", **job}
    return c.submit(inputs=[one_line], output=str(output), num_reduce_tasks=r, **job)


def cancel(c, job):
    return c.s.CancelJob(coordinator_pb2.CancelJobRequest(job_id=job), CTX).status


def list_jobs(c):
    return c.s.ListJobs(coordinator_pb2.ListJobsRequest(), CTX).jobs


def test_cancel_job(start, one_line, tmp_path):
    """Cancelling a job stops its attempts, removes its temporary files, makes
    room for the next job, and survives a restart. A repeated cancel succeeds,
    and an ended job's outcome cannot change."""
    c = start()
    w, out = c.register(), tmp_path / "out"
    job = submit(c, one_line, out, 2)
    attempt = c.next(w)

    st = cancel(c, job)
    assert st.state == CANCELLED and not st.error and st.HasField("finished_at")
    assert not (out / TEMP_DIR).exists()
    hb = c.heartbeat(w, attempt)
    assert list(hb.cancel) == [attempt] and not hb.active_jobs.job_ids
    assert not c.succeed(w, attempt, outputs(0, 2))
    assert cancel(c, job) == st
    unknown = coordinator_pb2.CancelJobRequest(job_id="job-99")
    assert code(c.s.CancelJob, unknown) == grpc.StatusCode.NOT_FOUND

    # The next job runs, and once it has succeeded it cannot be cancelled.
    other = submit(c, one_line, tmp_path / "other")
    c.succeed(w, c.next(w), outputs(0, 1))
    c.succeed(w, c.next(w))
    ended = coordinator_pb2.CancelJobRequest(job_id=other)
    assert code(c.s.CancelJob, ended) == grpc.StatusCode.FAILED_PRECONDITION

    (out / TEMP_DIR).mkdir()  # as if it died before cleaning up
    c = start()
    assert c.status(job) == st
    assert not (out / TEMP_DIR).exists()
    assert c.status(other).state == SUCCEEDED


def test_cancel_job_log_fails(one_line, tmp_path):
    """A cancel that cannot be logged is refused, and changes nothing."""
    log = MemLog()
    c = Coordinator(Server(Config(log=log)))
    job = submit(c, one_line, tmp_path / "out")
    log.err = OSError("disk full")
    req = coordinator_pb2.CancelJobRequest(job_id=job)
    assert code(c.s.CancelJob, req) == grpc.StatusCode.UNAVAILABLE
    assert c.s._running and (tmp_path / "out" / TEMP_DIR).exists()
    assert code(c.s.ListJobs, coordinator_pb2.ListJobsRequest()) == grpc.StatusCode.UNAVAILABLE


def test_list_jobs(start, one_line, tmp_path):
    """ListJobs lists the jobs still kept, oldest first, without their
    counters, and a compacted log holds the same jobs."""
    c = start(Config(keep_jobs=2))
    assert not list_jobs(c)
    w = c.register()
    outs = [str(tmp_path / f"out-{i}") for i in range(4)]
    for i, out in enumerate(outs):
        job = submit(c, one_line, out)
        if i in (0, 2):
            c.succeed(w, c.next(w), outputs(0, 1))
            c.succeed(w, c.next(w))
        elif i == 1:
            cancel(c, job)
    for _ in range(2):
        got = [(j.status.job_id, j.status.state, j.program, j.output) for j in list_jobs(c)]
        assert got == [
            ("job-2", CANCELLED, "wordcount", outs[1]),
            ("job-3", SUCCEEDED, "wordcount", outs[2]),
            ("job-4", PENDING, "wordcount", outs[3]),
        ]
        assert not any(j.status.HasField("counters") for j in list_jobs(c))
        c = start(Config(keep_jobs=2))


def test_job_ends_without_redoing_maps(start, one_line, tmp_path):
    """A job ends with its last reduce task even if a worker's map output was
    lost while it ran, and its status says that every map task was done."""
    tick = [0.0]
    cfg = Config(worker_timeout=60, clock=lambda: tick[0])
    c = start(cfg)
    w1, w2 = c.register(), c.register()
    job = submit(c, one_line, tmp_path / "out")
    c.succeed(
        w1, c.next(w1), [types_pb2.PartitionLocation(worker_address="w1:7070")], counters={"n": 1}
    )
    reduce = c.next(w2)
    tick[0] = 50
    c.heartbeat(w2)
    tick[0] = 61
    assert c.s.expire(tick[0]) == [w1]
    st = c.status(job)
    assert st.state == MAPPING and st.map_tasks_completed == 0
    c.succeed(w2, reduce)
    want = c.status(job)
    assert want.state == SUCCEEDED and want.map_tasks_completed == 1
    assert want.counters.values["n"] == 2
    assert start(cfg).status(job) == want


def legacy_log(rules):
    """The log of one job as a coordinator wrote it before the rules changed:
    it ran lost map tasks again even when their output was in shared storage
    or every reduce task was done."""

    def id(kind, attempt):
        return types_pb2.TaskAttemptId(
            task=types_pb2.TaskId(job_id="job-1", kind=kind), attempt=attempt
        )

    def assigned(a, w):
        return log_pb2.LogRecord(task_assigned=log_pb2.TaskAssigned(attempt=a, worker_id=w))

    def done(a, w, outs=()):
        success = coordinator_pb2.TaskSuccess(outputs=outs)
        return log_pb2.LogRecord(
            task_reported=coordinator_pb2.ReportTaskRequest(worker_id=w, attempt=a, success=success)
        )

    return [
        log_pb2.LogRecord(
            job_submitted=log_pb2.JobSubmitted(
                job_id="job-1",
                job=types_pb2.JobSpec(num_reduce_tasks=1),
                splits=[types_pb2.InputSplit()],
                rules=rules,
            )
        ),
        assigned(id(MAP, 0), "w1"),
        done(id(MAP, 0), "w1", shared_outputs(0, 1, 0)),
        assigned(id(REDUCE, 0), "w2"),
        log_pb2.LogRecord(worker_lost=log_pb2.WorkerLost(worker_id="w1")),
        done(id(REDUCE, 0), "w2"),
        assigned(id(MAP, 1), "w2"),
        done(id(MAP, 1), "w2", shared_outputs(0, 1, 1)),
    ]


def test_replay_legacy_rules():
    """A log written before the rules changed replays by the rules it was
    written by. One with rules this coordinator does not know is refused."""
    c = Coordinator(Server())
    for i, rec in enumerate(legacy_log(0)):
        assert i == 0 or c.status("job-1").state != SUCCEEDED, i
        c.s._replay(rec)
    assert c.status("job-1").state == SUCCEEDED
    with pytest.raises(ValueError, match="newer"):
        Server()._replay(legacy_log(99)[0])
    with pytest.raises(ValueError, match="not a running job"):
        Server()._replay(log_pb2.LogRecord(job_cancelled=log_pb2.JobCancelled(job_id="job-9")))


def test_lost_shared_output_fails_the_job(one_line, tmp_path):
    """Shared storage that keeps losing a map task's output fails the job once
    the losses reach max_task_failures."""
    c = Coordinator(Server(Config(max_task_failures=3)))
    w = c.register()
    job = submit(c, one_line, tmp_path / "out")
    for _ in range(3):
        assert c.status(job).state != FAILED
        m = c.next(w)
        c.succeed(w, m, shared_outputs(0, 1, m.attempt))
        gone = shared_outputs(0, 1, m.attempt)[0]
        c.fail(w, c.next(w), message="no such file", lost_output=gone)
    st = c.status(job)
    assert st.state == FAILED
    assert st.error == (
        "TASK_KIND_MAP 0 failed, or its output was lost from shared storage, 3 times; "
        "the last error: no such file"
    )


CAPS = types_pb2.WorkerCapabilities(
    programs=["wordcount"], job_file_languages=["go"], codecs=["zstd"], storage_schemes=["s3"]
)
PYTHON = types_pb2.WorkerCapabilities(job_file_languages=["python"])
WORDCOUNT = types_pb2.WorkerCapabilities(programs=["wordcount"])


@pytest.mark.parametrize(
    "caps, job, want",
    [
        (None, {"program": "grep", "intermediate_codec": "zstd", "output": "s3://b/o"}, ""),
        (None, {"program_source": "package job", "program_language": "go"}, ""),
        (None, {"program_source": "x", "program_language": "python"}, "python job files"),
        (
            CAPS,
            {
                "program": "wordcount",
                "intermediate_codec": "zstd",
                "output_codec": "none",
                "inputs": ["s3://b/i", "/in"],
                "output": "s3://b/o",
            },
            "",
        ),
        (CAPS, {"program": "grep"}, 'program "grep"'),
        (CAPS, {"program": "x.go", "program_source": "package job"}, ""),
        (WORDCOUNT, {"program": "x.go", "program_source": "package job"}, "go job files"),
        (CAPS, {"program_source": "package job", "program_language": "go"}, ""),
        (CAPS, {"program_source": "x", "program_language": "python"}, "python job files"),
        (PYTHON, {"program_source": "x", "program_language": "python"}, ""),
        (PYTHON, {"program_source": "package job"}, "go job files"),
        (CAPS, {"program": "wordcount", "intermediate_codec": "snappy"}, 'codec "snappy"'),
        (CAPS, {"program": "wordcount", "output_codec": "snappy"}, 'codec "snappy"'),
        (WORDCOUNT, {"program": "wordcount", "inputs": ["file:///a", "s3://b/i"]}, "s3:// storage"),
        (WORDCOUNT, {"program": "wordcount", "output": "s3://b/o"}, "s3:// storage"),
    ],
)
def test_missing(caps, job, want):
    info = types_pb2.WorkerInfo(capabilities=caps)
    assert missing(info, types_pb2.JobSpec(**job)) == want


def test_worker_capabilities(one_line, tmp_path, caplog):
    """The coordinator gives a worker only tasks of jobs it says it can run,
    and says when no worker can run a job (ADR 0027)."""
    c = Coordinator(Server(Config(backups=True)))
    info = types_pb2.WorkerInfo(capabilities=types_pb2.WorkerCapabilities(programs=["grep"]))
    grep = c.s.RegisterWorker(coordinator_pb2.RegisterWorkerRequest(worker=info), CTX).worker_id
    submit(c, one_line, tmp_path / "out")
    assert "no worker can run" in caplog.text and 'program "wordcount"' in caplog.text
    assert c.request(grep).HasField("wait")
    assert c.request(c.register()).HasField("map_task")
    assert c.request(grep).HasField("wait"), "a backup it cannot run"


@pytest.mark.parametrize("shuffle", ["", "worker", "storage", "disk"])
def test_shuffle_is_validated(shuffle):
    job = types_pb2.JobSpec(
        program="wordcount", inputs=["in"], output="out", num_reduce_tasks=1, shuffle=shuffle
    )
    want = ['wire: unknown shuffle "disk"; it must be worker or storage']
    assert wire.validate(job) == (want if shuffle == "disk" else [])
