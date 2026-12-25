"""The host that runs Python job files for a Go worker (ADR 0029): the
messages it answers with, given those a worker sends. The two take turns, so
a test can write down every request in advance."""

import io
import os
import struct
import subprocess
import sys
import time

import pytest

from mapreduce_reloaded import udf
from mapreduce_reloaded.gen.mapreduce.v1 import types_pb2, udf_pb2

HEAD = "from mapreduce_reloaded.api import Program, combiner, mapper, reducer\n"
WORDS = (
    HEAD
    + """
@mapper
def m(ctx, k, v):
    for w in v.split():
        yield w, b"1"

@reducer
def r(ctx, k, vs):
    yield k, b"%d" % sum(int(v) for v in vs)

program = Program(m, r, combiner=r)
"""
)
MAP, COMBINE, REDUCE = (
    udf_pb2.UDF_FUNCTION_MAP,
    udf_pb2.UDF_FUNCTION_COMBINE,
    udf_pb2.UDF_FUNCTION_REDUCE,
)
Records = udf_pb2.UdfRecords


def start(source, kind=types_pb2.TASK_KIND_MAP, input=b"/in/a.txt", **job):
    job = types_pb2.JobSpec(program="job.py", python_source=source, **job)
    id = types_pb2.TaskAttemptId(task=types_pb2.TaskId(job_id="job-1", kind=kind, index=3))
    return udf_pb2.UdfRequest(start=udf_pb2.UdfStart(job=job, attempt=id, input=input))


def call(function):
    return udf_pb2.UdfRequest(call=udf_pb2.UdfCall(function=function))


def records(counts=None, first=0, continues=False, **fields):
    if counts:
        fields["keys"] = [k for k, n in zip(fields["keys"], counts, strict=True) for _ in range(n)]
    return udf_pb2.UdfRequest(records=Records(**fields))


PROCEED = udf_pb2.UdfRequest(proceed=udf_pb2.UdfContinue())


def frames(requests):
    return b"".join(struct.pack(">I", r.ByteSize()) + r.SerializeToString() for r in requests)


def replies(data):
    out, f = [], io.BytesIO(data)
    while head := f.read(4):
        out.append(udf_pb2.UdfReply.FromString(f.read(struct.unpack(">I", head)[0])))
    return out


def host(*requests):
    """Returns the host's replies to requests, and its exit status."""
    out = io.BytesIO()
    status = udf.serve(io.BytesIO(frames(requests)), out)
    return replies(out.getvalue()), status


def pairs(reply):
    return list(zip(reply.keys, reply.values, strict=True))


def test_map_combine_reduce():
    got, status = host(
        start(WORDS, use_combiner=True),
        call(MAP),
        records(keys=[b"0", b"4"], values=[b"a b", b"a"], last=True),
        call(COMBINE),
        records(keys=[b"a", b"b"], values=[b"1", b"1", b"1"], counts=[2, 1], last=True),
        call(REDUCE),
        records(keys=[b"a"], values=[b"2"], counts=[1]),
        records(keys=[b"a", b"c"], values=[b"5", b"6"], counts=[1, 1], continues=True),
        records(last=True),
    )
    assert status == 0
    assert [r.WhichOneof("next") for r in got] == [
        "ready", "more_input", "done", "more_input", "done",
        "more_input", "more_input", "more_input", "done",
    ]  # fmt: skip
    assert got[0].ready.has_combiner
    assert pairs(got[2]) == [(b"a", b"1"), (b"b", b"1"), (b"a", b"1")]
    assert not got[2].partitions  # the worker partitions by hash itself
    assert pairs(got[4]) == [(b"a", b"2"), (b"b", b"1")]
    assert [p for r in got[5:] for p in pairs(r)] == [(b"a", b"7"), (b"c", b"6")]


def test_a_combine_call_runs_inside_a_map_call(monkeypatch):
    """The worker may need the combiner while the mapper is half way through a
    record: it answers the mapper's output with a combine call."""
    monkeypatch.setattr(udf, "FLUSH_BYTES", 1)
    got, status = host(
        start(WORDS, use_combiner=True),
        call(MAP),
        records(keys=[b"0"], values=[b"a a b"], last=True),
        PROCEED,  # to (a, 1)
        call(COMBINE),  # to the second (a, 1)
        records(keys=[b"a"], values=[b"1", b"1"], counts=[2], last=True),
        PROCEED,  # to the combiner's (a, 2)
        PROCEED,  # to the combine call's end, so the map call goes on
        PROCEED,  # to (b, 1)
    )
    assert status == 0
    assert [(pairs(r), r.WhichOneof("next")) for r in got] == [
        ([], "ready"),
        ([], "more_input"),
        ([(b"a", b"1")], None),
        ([(b"a", b"1")], None),
        ([], "more_input"),
        ([(b"a", b"2")], None),
        ([], "done"),
        ([(b"b", b"1")], None),
        ([], "done"),
    ]


def test_ready_says_whether_to_combine():
    assert not host(start(WORDS))[0][0].ready.has_combiner  # not asked for
    without = WORDS.replace(", combiner=r", "")
    assert not host(start(without, use_combiner=True))[0][0].ready.has_combiner


def test_the_jobs_own_partitioner_runs_here_unless_the_job_says_hash():
    own = WORDS.replace("combiner=r", "partitioner=lambda key, r: r - 1")
    rec = records(keys=[b"0"], values=[b"a b"], last=True)
    got, _ = host(start(own, num_reduce_tasks=5), call(MAP), rec)
    assert list(got[-1].partitions) == [4, 4]
    got, _ = host(start(own, num_reduce_tasks=5, partitioner="hash"), call(MAP), rec)
    assert not got[-1].partitions


CONTEXT = (
    HEAD
    + """
@mapper
def m(ctx, k, v):
    ctx.count("seen", 2)
    ctx.logger.warning("at %s of %s", k.decode(), ctx.input)
    with_name = ctx.side_output(f"side-{ctx.task.index}")
    with_name.write(v)
    assert ctx.side_output(f"side-{ctx.task.index}") is with_name
    print("not a frame")
    yield ctx.params["p"].encode(), f"{ctx.task.kind} {ctx.task.attempt}".encode()

@reducer
def r(ctx, k, vs):
    return None

program = Program(m, r)
"""
)


def test_counter_names_that_are_not_text():
    source = WORDS.replace("(ctx, k, v):", "(ctx, k, v):\n    ctx.count('\\udce9')", 1)
    rec = records(keys=[b"0"], values=[b"x"], last=True)
    got, status = host(start(source), call(MAP), rec)
    assert status == 0, got[-1]
    assert got[-1].counters["\\udce9"] == 1


def test_context(capfd):
    got, status = host(
        start(CONTEXT, params={"p": "q"}),
        call(MAP),
        records(keys=[b"0", b"1"], values=[b"x", b"y"], last=True),
    )
    assert status == 0, got[-1]
    done = got[-1]
    assert pairs(done) == [(b"q", b"map 0")] * 2
    assert dict(done.counters) == {"seen": 4}
    assert [(x.level, x.message) for x in done.logs] == [
        ("warn", "at 0 of /in/a.txt"),
        ("warn", "at 1 of /in/a.txt"),
    ]
    assert {s.name for s in done.side_outputs} == {"side-3"}
    assert b"".join(s.data for s in done.side_outputs) == b"xy"


def test_a_side_output_nobody_writes_to_is_still_created_and_big_ones_do_not_pile_up(monkeypatch):
    monkeypatch.setattr(udf, "FLUSH_BYTES", 10)
    src = CONTEXT.replace("with_name.write(v)", "with_name.write(v * 30)")
    src = src.replace(
        "program =", "@reducer\ndef r(ctx, k, vs):\n    ctx.side_output('e')\nprogram ="
    )
    got, status = host(
        start(src, params={"p": "q"}),
        call(MAP),
        records(keys=[b"0", b"1"], values=[b"x", b"y"], last=True),
        *[PROCEED] * 8,  # for each record, its side output in pieces and then its output
        call(REDUCE),
        records(keys=[b"k"], values=[b""], counts=[1], last=True),
    )
    assert status == 0
    assert max(sum(len(s.data) for s in r.side_outputs) for r in got) == 10
    side = b"".join(s.data for r in got for s in r.side_outputs if s.name != "e")
    assert side == b"x" * 30 + b"y" * 30
    assert [(s.name, s.data) for s in got[-1].side_outputs] == [("e", b"")]


@pytest.mark.parametrize("name", ["", "a/b", ".x", "_x", "part-r-00000"])
def test_a_bad_side_output_name_is_the_users_error(name):
    src = CONTEXT.replace('f"side-{ctx.task.index}"', repr(name))
    got, status = host(
        start(src, params={"p": "q"}), call(MAP), records(keys=[b""], values=[b""], last=True)
    )
    assert status == 1 and "bad side output name" in got[-1].failure.message


def test_what_user_code_raises_names_its_record():
    bad = WORDS.replace("for w in v.split():", "for w in v.split():\n        int(v)")
    got, status = host(
        start(bad), call(MAP), records(keys=[b"0", b"1", b"2"], values=[b"1", b"2", b"x"])
    )
    assert status == 1
    assert pairs(got[-1]) == []  # what a failed attempt emitted is no use
    f = got[-1].failure
    assert f.record == 2 and not f.fatal
    assert f.message == "ValueError: invalid literal for int() with base 10: b'x'"


def test_a_reducer_names_its_group_and_a_combiner_nothing():
    bad = [records(keys=[b"a", b"b"], values=[b"1", b"x"], counts=[1, 1], last=True)]
    got, _ = host(start(WORDS), call(REDUCE), *bad)
    assert got[-1].failure.record == 1
    got, _ = host(start(WORDS, use_combiner=True), call(COMBINE), *bad)
    assert got[-1].HasField("failure") and not got[-1].failure.HasField("record")


@pytest.mark.parametrize("error", ["OSError(28, 'disk full')", "MemoryError()"])
def test_the_machines_errors_do_not_name_a_record(error):
    """After a full disk the record must be retried, never skipped (§4.6)."""
    bad = WORDS.replace("for w in", f"raise {error}\n    for w in")
    got, _ = host(start(bad), call(MAP), records(keys=[b""], values=[b""], last=True))
    assert got[-1].HasField("failure") and not got[-1].failure.HasField("record")


def test_a_combiner_may_emit_only_its_key():
    bad = WORDS.replace("yield k, b", "yield k + b'!', b")
    got, _ = host(
        start(bad, use_combiner=True),
        call(COMBINE),
        records(keys=[b"a"], values=[b"1"], counts=[1], last=True),
    )
    assert "combiner emitted key b'a!' while combining b'a'" in got[-1].failure.message


def test_a_reducer_that_stops_early_leaves_the_next_group_whole():
    first = WORDS.replace('b"%d" % sum(int(v) for v in vs)', "next(iter(vs))")
    got, status = host(
        start(first),
        call(REDUCE),
        records(keys=[b"a"], values=[b"1", b"2"], counts=[2]),
        records(keys=[b"a", b"b"], values=[b"3", b"4"], counts=[1, 1], continues=True, last=True),
    )
    assert status == 0
    assert [p for r in got for p in pairs(r)] == [(b"a", b"1"), (b"b", b"4")]


def test_a_job_file_that_does_not_load_is_fatal():
    got, status = host(start("x = 1\n"))
    assert status == 1 and got[0].failure.fatal
    assert got[0].failure.message == "job.py: job file: it has no program"


@pytest.mark.parametrize("error", ["OSError(24, 'too many files')", "MemoryError()"])
def test_a_machines_error_at_load_is_not_fatal(error):
    got, status = host(start(f"raise {error}"))
    assert status == 1 and not got[0].failure.fatal


@pytest.mark.parametrize(
    "code, why, record",
    [
        ("yield w, bytes(1000)", "a key and its value have 1001 bytes; the most is 1000", None),
        ("ctx.logger.info('x' * 3000)", "sent too much at once: a message of 30", None),
        ("ctx.logger.info('x' * 3000); raise KeyError('boom')", "KeyError: 'boom'", 0),
        ("raise KeyError('x' * 10**6)", "KeyError: 'xxx", 0),
    ],
)
def test_what_is_too_much_for_a_reply_fails_the_attempt(monkeypatch, code, why, record):
    """The worker takes no longer a reply: it would have to make room for it.
    The limits blame no record, which would then be skipped, and leave the
    output without it."""
    monkeypatch.setattr(udf, "MAX_PAIR", 1000)
    monkeypatch.setattr(udf, "MAX_REPLY", 2000)
    monkeypatch.setattr(udf, "MAX_FAILURE", 1000)
    source = WORDS.replace('yield w, b"1"', code)
    assert source != WORDS
    got, status = one(source)
    assert status == 1 and why in got.failure.message
    assert len(got.failure.message) <= 1000
    assert (got.failure.record if got.failure.HasField("record") else None) == record


def test_too_long_an_error_at_load_is_cut_short(monkeypatch):
    monkeypatch.setattr(udf, "MAX_REPLY", 2000)
    monkeypatch.setattr(udf, "MAX_FAILURE", 1000)
    got, status = host(start("raise ValueError('x' * 3000)"))
    assert status == 1 and got[0].failure.fatal
    assert got[0].failure.message.startswith("job.py: job file: ValueError: xxx")


def test_a_path_need_not_be_utf_8():
    source = CONTEXT.replace(
        "yield ctx.params", "yield os.fsencode(ctx.input), b''; yield ctx.params"
    )
    got, _ = host(
        start("import os\n" + source, params={"p": "q"}, input=b"/in/caf\xe9"),
        call(MAP),
        records(keys=[b"0"], values=[b"x"], last=True),
    )
    assert pairs(got[-1])[0] == (b"/in/caf\xe9", b"")


def test_a_protocol_error_is_not_the_users():
    with pytest.raises(udf.ProtocolError, match="want start"):
        host(call(MAP))
    with pytest.raises(udf.ProtocolError, match="unknown function 0"):
        host(start(WORDS), call(0))
    with pytest.raises(udf.ProtocolError, match="want records"):
        host(start(WORDS), call(MAP), PROCEED)
    with pytest.raises(udf.ProtocolError):
        udf.serve(io.BytesIO(frames([start(WORDS)])[:-1]), io.BytesIO())
    with pytest.raises(udf.ProtocolError):  # the worker is gone in the middle of a call
        host(start(WORDS), call(MAP))

    with pytest.raises(udf.ProtocolError, match="got proceed; want call"):
        host(start(WORDS), PROCEED)
    gone = io.BufferedWriter(_ClosedPipe())
    with pytest.raises(udf.ProtocolError, match="closed the connection"):
        udf.serve(io.BytesIO(frames([start(WORDS)])), gone)
    with pytest.raises(BrokenPipeError):  # what it could not send
        gone.close()


class _ClosedPipe(io.RawIOBase):
    def writable(self):
        return True

    def write(self, data):
        raise BrokenPipeError("the reader is gone")


def test_a_message_may_hold_no_group():
    got, status = host(
        start(WORDS),
        call(REDUCE),
        records(),
        records(keys=[b"a"], values=[b"1", b"2"], counts=[2]),
        records(last=True),
    )
    assert status == 0 and [p for r in got for p in pairs(r)] == [(b"a", b"3")]


@pytest.fixture
def standard_streams(tmp_path):
    """Returns a function that runs main with data as its standard input, and
    returns its status and what it wrote to its standard output, as the
    process would have them."""

    def run(data):
        (tmp_path / "in").write_bytes(data)
        saved = os.dup(0), os.dup(1)
        try:
            with open(tmp_path / "in", "rb") as i, open(tmp_path / "out", "wb") as o:
                os.dup2(i.fileno(), 0)
                os.dup2(o.fileno(), 1)
                status = udf.main()
        finally:
            for fd, old in enumerate(saved):
                os.dup2(old, fd)
                os.close(old)
        return status, (tmp_path / "out").read_bytes()

    return run


def test_main(standard_streams, monkeypatch, capfd):
    monkeypatch.setattr(sys, "argv", ["udf"])
    job = [start(WORDS), call(MAP), records(keys=[b""], values=[b"a b"], last=True)]
    status, out = standard_streams(frames(job))
    assert status == 0 and pairs(replies(out)[-1]) == [(b"a", b"1"), (b"b", b"1")]
    status, out = standard_streams(frames([call(MAP)]))
    assert (status, out) == (2, b"")
    assert "mapreduce_reloaded.udf: got call; want start" in capfd.readouterr().err
    monkeypatch.setattr(sys, "argv", ["udf", "-check"])
    assert standard_streams(b"") == (0, b"")


def test_as_a_process_user_prints_do_not_reach_the_worker():
    src = CONTEXT.replace('print("not a frame")', "import os; os.system('echo from a child')")
    p = subprocess.run(
        [sys.executable, "-m", "mapreduce_reloaded.udf"],
        input=frames(
            [
                start("print('at load')\n" + src, params={"p": "q"}),
                call(MAP),
                records(keys=[b""], values=[b""], last=True),
            ]
        ),
        capture_output=True,
        timeout=60,
        check=False,
    )
    assert p.returncode == 0, p.stderr
    assert [r.WhichOneof("next") for r in replies(p.stdout)] == ["ready", "more_input", "done"]
    assert p.stderr.split(b"\n") == [b"at load", b"from a child", b""]


def test_check_says_that_the_host_can_start():
    p = subprocess.run(
        [sys.executable, "-m", "mapreduce_reloaded.udf", "-check"],
        input=b"",
        capture_output=True,
        timeout=60,
        check=False,
    )
    assert (p.returncode, p.stdout, p.stderr) == (0, b"", b"")


@pytest.mark.parametrize("bad", ["-1", "r", "2**40"])
def test_a_partition_out_of_range_is_the_users_error(bad):
    source = JOB_WITH_PARTITIONER.replace("PARTITION", bad)
    got, status = host(
        start(source, num_reduce_tasks=3), call(MAP), records(keys=[b""], values=[b"a"], last=True)
    )
    assert status == 1 and "the partitioner returned" in got[-1].failure.message
    assert got[-1].failure.record == 0  # as in a worker's own process


JOB_WITH_PARTITIONER = WORDS + "\nprogram = Program(m, r, partitioner=lambda k, r: PARTITION)\n"


def one(source, function=MAP, **job):
    """Returns the last reply to a call with one record, and the exit status."""
    got, status = host(
        start(source, **job), call(function), records(keys=[b"a"], values=[b"1"], last=True)
    )
    return got[-1], status


@pytest.mark.parametrize("take", ["next(each(vs))", "next(vs) + (vs.close() or b'')"])
def test_a_reducer_may_close_its_values(take):
    """As "yield from" does once it is left."""
    source = WORDS.replace('b"%d" % sum(int(v) for v in vs)', take)
    source += "\ndef each(vs):\n    yield from vs\n"
    got, status = host(
        start(source),
        call(REDUCE),
        records(keys=[b"a", b"b"], values=[b"1", b"2", b"3"], counts=[2, 1], last=True),
    )
    assert status == 0 and pairs(got[-1]) == [(b"a", b"1"), (b"b", b"3")]


def test_user_code_may_close_a_side_output():
    source = WORDS.replace(
        "for w", "with ctx.side_output('s') as f:\n        f.write(v)\n    for w"
    )
    got, status = one(source)
    assert status == 0 and b"".join(s.data for s in got.side_outputs) == b"1"


def test_a_bad_log_call_does_not_fail_the_record(capfd):
    got, status = one(WORDS.replace("for w", "ctx.logger.info('%d', 'x')\n    for w"))
    assert status == 0 and pairs(got) == [(b"1", b"1")]
    assert "TypeError" in capfd.readouterr().err  # as logging's own handlers say it


def test_a_partitioner_may_return_a_bool():
    own = WORDS.replace("(m, r,", "(m, r, partitioner=lambda k, r: k == b'1',")
    got, status = one(own, num_reduce_tasks=2)
    assert status == 0 and list(got.partitions) == [1]


def test_a_partitioner_may_not_return_a_fraction():
    """As in a worker's own process, which has no such partition."""
    own = WORDS.replace("(m, r,", "(m, r, partitioner=lambda k, r: 0.5,")
    got, status = one(own, num_reduce_tasks=2)
    assert status == 1 and got.failure.record == 0 and "TypeError" in got.failure.message


def test_counts_from_many_threads_add_up(monkeypatch):
    monkeypatch.setattr(udf, "FLUSH_BYTES", 1)
    source = WORDS.replace(
        "for w in v.split():",
        "from concurrent.futures import ThreadPoolExecutor\n"
        "    def f(i):\n"
        "        ctx.count('n%d' % i)\n"
        "        return b'w'\n"
        "    for w in ThreadPoolExecutor(8).map(f, range(20000)):",
    )
    before = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        got, status = host(
            start(source),
            call(MAP),
            records(keys=[b"a"], values=[b"1"], last=True),
            *[PROCEED] * 20000,
        )
    finally:
        sys.setswitchinterval(before)
    assert status == 0, got[-1]
    assert sum(n for r in got for n in r.counters.values()) == 20000


def test_the_worker_sees_the_host_die_whatever_it_forked():
    source = WORDS.replace(
        "for w",
        "import os, time\n    if not os.fork():\n        time.sleep(5)\n    os._exit(3)\n    for w",
    )
    p = subprocess.Popen(
        [sys.executable, "-m", "mapreduce_reloaded.udf"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE,
    )  # fmt: skip
    with p:
        p.stdin.write(
            frames([start(source), call(MAP), records(keys=[b"a"], values=[b"1"], last=True)])
        )
        p.stdin.flush()
        began = time.monotonic()
        assert len(replies(p.stdout.read())) == 2  # up to the end of its output
        assert time.monotonic() - began < 4
