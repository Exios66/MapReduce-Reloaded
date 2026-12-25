"""Tests for running job files in a host process, the worker's side (ADR
0029). They use the Python host, which test_udf.py tests, because it needs no
build; tests/test_interop_e2e.py runs Go job files in Go's."""

import logging
import os
import sys
import threading
import time

import pytest

from mapreduce_reloaded import jobfile, task, udfhost
from mapreduce_reloaded.api import Context, JobSpec, TaskID
from mapreduce_reloaded.formats import Split
from mapreduce_reloaded.gen.mapreduce.v1 import types_pb2
from mapreduce_reloaded.scope import Cancelled, Scope

HOST = [sys.executable, "-m", "mapreduce_reloaded.udf"]

# Uses everything a job file can: its own partitioner, a combiner, counters,
# parameters, logs and side files.
JOB = """
import logging
from mapreduce_reloaded.api import Program, mapper, reducer

@mapper
def m(ctx, k, v):
    ctx.count("lines")
    for w in v.split():
        if w == b"poison":
            raise RuntimeError("poison")
        yield w, b"1"

@reducer
def total(ctx, k, vs):
    yield k, b"%d" % sum(map(int, vs))

@reducer
def r(ctx, k, vs):
    ctx.logger.info("group %s", k.decode())
    ctx.side_output(f"keys-{ctx.task.index}").write(k + b"\\n")
    if k == b"bad":
        raise ValueError("bad key")
    yield k + ctx.params["mark"].encode(), b"%d" % sum(map(int, vs))

program = Program(m, r, combiner=total, partitioner=lambda k, r: len(k) % r)
"""


def job(source=JOB, **fields):
    """Returns the job message of a job file."""
    fields = {"num_reduce_tasks": 1, "use_combiner": True, "params": {"mark": "!"}} | fields
    return types_pb2.JobSpec(program="job.py", python_source=source, **fields)


def opened(source=JOB, command=HOST, scope=None, ctx=None, **fields):
    ctx = ctx or Context(TaskID("map", 3, 1), input="/in/a.txt")
    return udfhost.opened(udfhost.program(job(source, **fields), command), ctx, scope or Scope())


def run(program, tmp_path, name, r=4):
    """Runs a small job's tasks, skipping its bad line and its bad key.
    Returns its output files and counters."""
    text = tmp_path / "in.txt"
    if not text.exists():
        lines = [f"w{i % 50} {'x' * (i % 9)} common words" for i in range(20000)]
        lines[8:8] = ["a poison line", "and a bad key"]
        text.write_text("\n".join(lines) + "\n")
    out, work = tmp_path / name, tmp_path / f"{name}-work"
    work.mkdir()
    spec = JobSpec(program, (str(text),), str(out), r, params={"mark": "!"})
    task.setup(str(out))
    split, id = Split(str(text), 0, text.stat().st_size), TaskID("map", 0)
    seen = []
    with pytest.raises(task.CrashError, match="poison") as e:
        task.run_map(spec, id, split, str(work))
    assert e.value.record == 8
    counts = task.run_map(spec, id, split, str(work), skip=[8], progress=seen.append)[1]
    assert seen == sorted(seen) and seen[-1] == 1.0
    for i in range(r):
        id, skip = TaskID("reduce", i), []
        while True:
            try:
                with task.open_sources([task.map_output(str(work), 0, i)]) as sources:
                    got = task.run_reduce(spec, id, sources, skip=skip)
                break
            except task.CrashError as e:
                assert "bad key" in str(e) and not skip
                skip = [e.record]
        counts = {k: counts.get(k, 0) + got.get(k, 0) for k in counts | got}
    task.cleanup(str(out))
    return {p.name: p.read_bytes() for p in out.iterdir()}, counts


def test_hosted_attempts_match(tmp_path, monkeypatch):
    # Small enough for the combiner to run in the middle of a map call.
    monkeypatch.setattr(task, "DEFAULT_BUDGET", 1 << 20)
    want, want_counts = run(jobfile.load(JOB), tmp_path, "native")
    got, counts = run(udfhost.program(job(num_reduce_tasks=4), HOST), tmp_path, "hosted")
    assert got == want and len(got) == 8
    assert counts == want_counts
    assert counts["skipped.records"] == 2 and counts["combine.output.records"] > 100


def test_an_error_that_names_no_record_blames_none(tmp_path):
    bad = JOB.replace("len(k) % r", "open('/no/such/file')")
    with pytest.raises(udfhost.UserError, match="FileNotFoundError"):
        run_map(udfhost.program(job(bad), HOST), tmp_path)


def run_map(program, tmp_path):
    text = tmp_path / "in.txt"
    text.write_text("a line\n")
    spec = JobSpec(program, (str(text),), str(tmp_path / "out"), 1, params={"mark": "!"})
    task.run_map(spec, TaskID("map", 0), Split(str(text), 0, 7), str(tmp_path))


def test_the_worker_partitions_if_the_job_does_not():
    source = JOB.replace(", partitioner=lambda k, r: len(k) % r", "")
    for fields in ({"source": source}, {"partitioner": "hash"}):
        with opened(**fields, num_reduce_tasks=5) as host:
            got = list(host.call(udfhost.MAP, [(b"", b"a b c")]))
        assert [p for p, _, _ in got] == [udfhost.partition(k, 5) for _, k, _ in got]


def test_batches(monkeypatch):
    """Records and groups keep their numbers through batches of any size and
    whatever is skipped, and a group may span batches."""
    monkeypatch.setattr(udfhost, "FLUSH_BYTES", 40)
    source = """
from mapreduce_reloaded.api import Program, mapper, reducer
@mapper
def m(ctx, k, v): yield k, v
@reducer
def r(ctx, k, vs): yield k, b"+".join(vs)
program = Program(m, r)
"""
    pairs = [(b"%d" % (i // 7), b"%d" % i) for i in range(40)]
    with opened(source) as host:
        skip = {0, 5, 6, 39}
        got = [(k, v) for _, k, v in host.call(udfhost.MAP, pairs, skip)]
        assert got == [p for i, p in enumerate(pairs) if i not in skip]
        for skip in ({}, {0}, {1, 2}, {5}, set(range(6))):
            got = [(k, v) for _, k, v in host.call(udfhost.REDUCE, pairs, skip)]
            want = [
                (b"%d" % g, b"+".join(v for k, v in pairs if k == b"%d" % g))
                for g in range(6)
                if g not in skip
            ]
            assert got == want
        assert list(host.call(udfhost.MAP, [])) == []


@pytest.mark.parametrize(
    "old, new, message, record",
    [
        ('"lines"', '"lines" + 1', "TypeError", 0),
        ("len(k) % r", "9", "the partitioner returned 9; there are 1 partitions", 0),
        ("import logging", "import nothing_like_it", "job.py: job file: ModuleNotFound", None),
    ],
)
def test_user_errors(old, new, message, record):
    assert old in JOB
    with pytest.raises(udfhost.UserError, match=message) as e:
        with opened(JOB.replace(old, new)) as host:
            list(host.call(udfhost.MAP, [(b"", b"a")]))
    assert e.value.record == record
    assert e.value.fatal == ("job file" in message)


def test_what_user_code_prints_and_logs_is_logged(caplog):
    caplog.set_level(logging.DEBUG)
    log = logging.getLogger("attempt")
    with opened(
        JOB.replace('ctx.count("lines")', 'print("printed"); ctx.logger.error("said")'),
        ctx=Context(TaskID("map", 0), logger=log),
    ) as host:
        list(host.call(udfhost.MAP, [(b"", b"")]))
    got = {(r.name, r.levelname, r.message) for r in caplog.records}
    assert got == {("attempt", "INFO", "printed"), ("attempt", "ERROR", "said")}


def test_the_host_dies():
    dying = JOB.replace('ctx.count("lines")', "import os; print('last words'); os._exit(7)")
    with pytest.raises(udfhost.HostError, match="ended early: exit status 7: last words"):
        with opened(dying) as host:
            list(host.call(udfhost.MAP, [(b"", b"")]))
    with pytest.raises(udfhost.HostError, match="ended early: exit status 0"):
        with opened(command=["true"]):
            pass
    with pytest.raises(udfhost.HostError, match="/no/such"):
        with opened(command=["/no/such"]):
            pass


# A host that answers each request with the next of REPLIES.
FAKE = """
import struct, sys
from mapreduce_reloaded.gen.mapreduce.v1.udf_pb2 import *
for reply in [REPLIES]:
    sys.stdin.buffer.read(struct.unpack(">I", sys.stdin.buffer.read(4))[0])
    data = reply.SerializeToString()
    sys.stdout.buffer.write(struct.pack(">I", len(data)) + data)
    sys.stdout.buffer.flush()
"""


@pytest.mark.parametrize(
    "replies, error, message",
    [
        ("UdfReply(done=UdfDone())", udfhost.HostError, "did not say that it is ready"),
        (
            "UdfReply(ready=UdfReady()), UdfReply(keys=[b''], values=[b''], partitions=[1])",
            udfhost.UserError,
            "the partitioner returned 1; there are 1 partitions",
        ),
    ],
)
def test_a_host_that_breaks_the_protocol(replies, error, message):
    command = [sys.executable, "-c", FAKE.replace("REPLIES", replies)]
    with pytest.raises(error, match=message):
        with opened(command=command) as host:
            list(host.call(udfhost.MAP, [(b"", b"a")]))


@pytest.mark.parametrize("size", [2**32 - 1, udfhost.MAX_REPLY + 1])
def test_a_reply_has_a_limit(size):
    """The worker does not make room for whatever a host says it will send, and
    does not wait for it."""
    lying = FAKE.replace("[REPLIES]", "[UdfReply(ready=UdfReady())]")
    lying += f"sys.stdout.buffer.write(struct.pack('>I', {size}))\nsys.stdout.buffer.flush()\n"
    lying += "import time; time.sleep(60)\n"
    began = time.monotonic()
    with pytest.raises(udfhost.HostError, match=f"a message of {size} bytes"):
        with opened(command=[sys.executable, "-c", lying]) as host:
            list(host.call(udfhost.MAP, [(b"", b"a")]))
    assert time.monotonic() - began < udfhost.EXIT_GRACE


def test_a_path_need_not_be_utf_8():
    source = JOB.replace('ctx.count("lines")', "import os; yield os.fsencode(ctx.input), b''")
    ctx = Context(TaskID("map", 0), input=os.fsdecode(b"/in/caf\xe9"))
    with opened(source, ctx=ctx) as host:
        assert [k for _, k, _ in host.call(udfhost.MAP, [(b"", b"")])] == [b"/in/caf\xe9"]


def test_a_long_line_is_logged_whole(caplog):
    """In parts, which split no character and lose no space."""
    caplog.set_level(logging.INFO)
    n = udfhost.MAX_LINE
    line = f'b"x" * {n - 1} + b"\\xe2\\x82\\xac and" + b" " * {n} + b".\\xe2"'
    say = f"import sys; sys.stderr.buffer.write({line})"
    with pytest.raises(udfhost.HostError):
        with opened(command=[sys.executable, "-c", say], ctx=logged()):
            pass
    parts = [r.message for r in caplog.records]
    assert len(parts) == 3 and "".join(parts) == eval(line).decode(errors="backslashreplace")


def logged():
    return Context(TaskID("map", 0), logger=logging.getLogger("attempt"))


def test_a_host_that_has_gone_before_the_next_request():
    source = "import os, threading\nthreading.Timer(0.2, os._exit, [3]).start()\n" + JOB
    with pytest.raises(udfhost.HostError, match="ended early: exit status 3"):
        with opened(source) as host:
            assert host._p.wait(30) == 3
            list(host.call(udfhost.MAP, [(b"", b"a")]))


def test_an_input_error_ends_the_call():
    def broken():
        yield b"", b"a"
        raise EOFError("cut short")

    with pytest.raises(EOFError, match="cut short"):
        with opened() as host:
            list(host.call(udfhost.MAP, broken()))


def test_progress_is_of_what_was_mapped(tmp_path):
    """The host reads its input in batches, so progress waits until the job's
    functions have gone through a batch, not until the worker has read it."""
    (tmp_path / "in.txt").write_text("poison\n")
    spec = JobSpec(udfhost.program(job(), HOST), ("in",), "out", 1, params={"mark": "!"})
    args = spec, TaskID("map", 0), Split(str(tmp_path / "in.txt"), 0, 7), str(tmp_path)
    got = []
    with pytest.raises(task.CrashError):
        task.run_map(*args, progress=got.append)
    assert got == []
    task.run_map(*args, progress=got.append, skip=[0])
    assert got[-1] == 1.0


@pytest.mark.parametrize("kind", ["map", "reduce"])
def test_a_cancel_while_the_host_exits_commits_nothing(tmp_path, kind):
    """A host may take a while to exit once the functions are done."""
    (tmp_path / "in.txt").write_text("a\n")
    done, out, work = tmp_path / "done", tmp_path / "out", tmp_path / "work"
    work.mkdir()
    task.setup(str(out))
    command = ["sh", "-c", '"$@"; touch "$0"; exec sleep 20', str(done), *HOST]
    spec = JobSpec(udfhost.program(job(), command), ("in",), str(out), 1, params={"mark": "!"})
    scope = Scope()

    def cancel():
        for _ in range(2000):
            if done.exists():
                break
            time.sleep(0.005)
        scope.cancel()

    threading.Thread(target=cancel).start()
    with pytest.raises(Cancelled):
        if kind == "map":
            split = Split(str(tmp_path / "in.txt"), 0, 2)
            task.run_map(spec, TaskID("map", 0), split, str(work), scope=scope)
        else:
            task.run_reduce(spec, TaskID("reduce", 0), [[(b"a", b"1")]], scope=scope)
    assert os.listdir(work) == [] and os.listdir(out) == [task.TEMP_DIR]


def test_a_cancel_ends_user_code():
    source = JOB.replace('ctx.count("lines")', "import time; time.sleep(60)")
    scope, began = Scope(), time.monotonic()
    with pytest.raises(Cancelled):
        with opened(source, scope=scope) as host:
            threading.Timer(0.1, scope.cancel).start()
            list(host.call(udfhost.MAP, [(b"", b"")]))
    assert time.monotonic() - began < 30


def test_a_cancel_ends_a_host_that_a_script_started(tmp_path):
    """Its end alone would leave the host with the worker's pipes, and the
    worker waiting."""
    pid = tmp_path / "pid"
    source = JOB.replace(
        'ctx.count("lines")', f"import os, time; open({str(pid)!r}, 'w').write(str(os.getpid()))"
    ).replace("for w in", "time.sleep(60)\n    for w in")
    scope, began = Scope(), time.monotonic()
    command = ["sh", "-c", '"$@"; exit $?', "sh", *HOST]

    def cancel():
        while not (pid.exists() and pid.read_text()) and time.monotonic() - began < 30:
            time.sleep(0.005)
        scope.cancel()

    threading.Thread(target=cancel).start()
    with pytest.raises(Cancelled):
        with opened(source, command, scope) as host:
            list(host.call(udfhost.MAP, [(b"", b"")]))
    assert time.monotonic() - began < 30
    for _ in range(200):  # it may take a while to be gone
        try:
            os.kill(int(pid.read_text()), 0)
        except ProcessLookupError:
            return
        time.sleep(0.01)
    pytest.fail("the host still runs")


def test_close_does_not_wait_for_what_user_code_left_running(monkeypatch):
    monkeypatch.setattr(udfhost, "EXIT_GRACE", 0.2)
    left = "import atexit, subprocess, time; atexit.register(time.sleep, 60)"
    left += "; subprocess.Popen(['sleep', '20'])"
    began = time.monotonic()
    with opened(JOB.replace('ctx.count("lines")', left)) as host:
        list(host.call(udfhost.MAP, [(b"", b"")]))
    assert time.monotonic() - began < 15


def test_a_program_in_this_process_needs_no_host():
    with udfhost.opened(jobfile.load(JOB), Context(TaskID("map", 0)), Scope()) as host:
        assert host is None
    p = udfhost.program(job(), HOST)
    with pytest.raises(RuntimeError, match="job.py"):
        list(p.mapper(None, b"", b""))


def test_no_combiner_unless_the_job_asks():
    for use in (False, True):
        with opened(use_combiner=use) as host:
            assert host.has_combiner == use


def test_check():
    udfhost.check(HOST)
    with pytest.raises(ValueError, match="No module named mapreduce_reloadedx"):
        udfhost.check([sys.executable, "-m", "mapreduce_reloadedx"])
    with pytest.raises(ValueError, match="/no/such"):
        udfhost.check(["/no/such"])


def test_command():
    assert udfhost.command("bin/mr") == ["bin/mr", "udf-host"]


def test_side_files_of_a_failed_attempt_are_removed(tmp_path):
    (tmp_path / "in.txt").write_text("bad\n")
    p = udfhost.program(job(params={"mark": "!"}), HOST)
    spec = JobSpec(p, (str(tmp_path / "in.txt"),), str(tmp_path / "out"), 1, params={"mark": "!"})
    task.setup(spec.output)
    task.run_map(spec, TaskID("map", 0), Split(spec.inputs[0], 0, 4), str(tmp_path))
    with pytest.raises(task.CrashError):
        with task.open_sources([task.map_output(str(tmp_path), 0, 0)]) as sources:
            task.run_reduce(spec, TaskID("reduce", 0), sources)
    assert os.listdir(spec.output) == [task.TEMP_DIR]
    assert os.listdir(os.path.join(spec.output, task.TEMP_DIR)) == []


def test_a_long_line_on_stderr_is_logged_in_parts(caplog):
    """User code may write without ever ending a line; the worker must not
    keep it all."""
    caplog.set_level(logging.INFO, "mapreduce_reloaded")
    big = "import os\nos.write(2, b'x' * 1_000_000 + b'\\nend\\n')\n"
    with opened(big + JOB):
        pass
    lines = [r.getMessage() for r in caplog.records if r.getMessage()[:1] in ("x", "e")]
    assert lines[-1] == "end" and "".join(lines[:-1]) == "x" * 1_000_000
    assert max(map(len, lines)) <= udfhost.MAX_LINE
