"""Tests for the coordinator's status page and metrics, ported from
go/internal/statusweb/statusweb_test.go, and for Server.status."""

import json
import re
import socket
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest
from test_coordinator_server import Aborted, Coordinator, write

from mapreduce_reloaded import net
from mapreduce_reloaded.coordinator import Task, Worker, statusweb
from mapreduce_reloaded.coordinator.server import (
    AttemptRange,
    Config,
    JobTask,
    LostWorker,
    Server,
    Status,
    WorkerStatus,
)
from mapreduce_reloaded.gen.mapreduce.v1 import coordinator_pb2, types_pb2

MAP = types_pb2.TASK_KIND_MAP
M0 = Task(MAP, 0)
J0 = JobTask("job-1", M0)

# When the status was taken: job-1 has run for 2.5 s, and job-2 ran for
# 90 s. job-3 was replayed from a log with no times.
AT = 1_792_843_200.0  # 2026-10-24 12:00:00 UTC


def _job(submitted=None, finished=None, **fields):
    """A job status with the fields the page reads."""
    j = coordinator_pb2.GetJobStatusResponse(**fields)
    if submitted is not None:
        j.submitted_at.FromNanoseconds(round(submitted * 1e9))
    if finished is not None:
        j.finished_at.FromNanoseconds(round(finished * 1e9))
    return j


STATUS = Status(
    at=AT,
    jobs=[
        _job(
            AT - 2.5,
            job_id="job-1",
            state=coordinator_pb2.JOB_STATE_MAPPING,
            map_tasks_total=7,
            map_tasks_completed=3,
            reduce_tasks_total=4,
            counters=types_pb2.Counters(
                values={
                    "map.input_records": 12,
                    "map.input.records": 20,
                    "map.output.records": 8,
                    'odd"name': 1,
                }
            ),
            error="<script>",
        ),
        _job(
            AT - 3600,
            AT - 3600 + 90,
            job_id="job-2",
            state=coordinator_pb2.JOB_STATE_SUCCEEDED,
            backup_attempts=3,
            backup_wins=1,
            map_tasks_host_local=5,
            map_tasks_zone_local=2,
        ),
        _job(job_id="job-3", state=coordinator_pb2.JOB_STATE_SUCCEEDED),
    ],
    workers=[
        WorkerStatus(
            Worker("w2", types_pb2.WorkerInfo(host="host-b", zone="zone-x", slots=4), AT - 3),
            [J0],
            {J0: 0.426},
        ),
        WorkerStatus(Worker("w3", types_pb2.WorkerInfo(), 0.0), [], {}),
    ],
    lost=[LostWorker("w1", AT, [J0])],
    attempts={
        "job-1": [
            AttemptRange(
                kind=types_pb2.TASK_KIND_MAP,
                index=0,
                attempt=0,
                worker="w1",
                started=AT - 2.5,
                ended=AT - 1.0,
                ok=True,
            ),
            AttemptRange(
                kind=types_pb2.TASK_KIND_MAP,
                index=1,
                attempt=0,
                worker="w2",
                started=AT - 2.0,
                ended=None,
                backup=False,
                ok=False,
            ),
            AttemptRange(
                kind=types_pb2.TASK_KIND_REDUCE,
                index=0,
                attempt=0,
                worker="w1",
                started=AT - 1.5,
                ended=AT - 1.2,
                backup=False,
                ok=False,
            ),
        ]
    },
)


@pytest.fixture
def get():
    """Serves STATUS on a free port and returns a function that fetches a
    path, returning the response's status, headers and body."""
    srv = statusweb.serve(("127.0.0.1", 0), lambda: STATUS)

    def fetch(path):
        """GETs a path from the running server."""
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{srv.server_address[1]}{path}") as r:
                return r.status, r.headers, r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, e.headers, ""

    yield fetch
    srv.shutdown()
    srv.server_close()


def test_page(get):
    """The page shows the jobs, their progress, counters and the dark class."""
    code, headers, body = get("/")
    assert code == 200 and headers["Content-Type"] == "text/html; charset=utf-8"
    for want in [
        "job-1",
        "badge state-mapping",
        ">mapping<",
        ">2.5s<",
        ">1m30s<",
        "3 started, 1 won",
        "3/7 &middot; 43%",
        'max="7" value="3"',
        "map in <b>20</b>",
        "map.input_records: 12",
        "host-b",
        "w3",
        "w1",
        str(J0),
        f"{J0}</span> 43%<br>",
        "&lt;script&gt;",
        "prefers-color-scheme: dark",
        'id="job-job-1"',
        'href="#job-job-1"',
        "local maps: host <b>5</b>, zone <b>2</b>",
        "zone-x",
        "1/4",
        "3s ago",
        'id="job-job-1"',
        "task timeline",
        ">map 0 #0 w1<",
        ">map 1 #0 w2<",
        ">reduce 0 #0 w1<",
        'class="trace map"',
        'class="trace map open"',
        'class="trace reduce failed"',
        'style="left:0.00%;width:60.00%"',
        'style="left:20.00%;width:80.00%"',
        'style="left:40.00%;width:12.00%"',
        ">1.5 s<",
        ">2.0 s<",
        ">0.3 s<",
    ]:
        assert want in body, want
    assert body.count("<script") == 1, "only the page's own script, not the job's error"
    assert "<body>" in body
    assert '<body class="dark">' in get("/?theme=dark")[2]
    assert get("/?refresh=1")[0] == 200
    assert get("/nope")[0] == 404


def _style(html_text):
    """The page's <style> block with all whitespace removed."""
    block = re.search(r"<style>(.*?)</style>", html_text, re.S).group(1)
    return re.sub(r"\s+", "", block)


def test_css_matches_go_page(get):
    """Both pages carry the same stylesheet, so they look the same."""
    go = (Path(__file__).parents[2] / "go/internal/statusweb/status.html").read_text()
    assert _style(get("/")[2]) == _style(go)


def test_page_is_self_contained(get):
    """The page loads nothing: its one script is inline, so it works offline."""
    body = get("/")[2].replace("&lt;script&gt;", "")
    for bad in ["http://", "https://", "@import", "<link", "<img", "src="]:
        assert bad not in body, bad
    assert body.count("<script>") == 1 and body.count("<script") == 1
    assert '<noscript><meta http-equiv="refresh"' in body


def test_script_matches_go_page(get):
    """Both pages carry the same script."""
    go = (Path(__file__).parents[2] / "go/internal/statusweb/status.html").read_text()

    def script(text):
        return re.sub(r"\s+", "", re.search(r"<script>(.*?)</script>", text, re.S).group(1))

    assert script(get("/")[2]) == script(go)


JOB_KEYS = (
    "id state error map_completed map_total reduce_completed reduce_total backup_attempts "
    "backup_wins map_host_local map_zone_local counters submitted_at finished_at "
    "duration_seconds attempts"
).split()


@pytest.mark.parametrize(
    "submitted,finished,started,ended,left,width,seconds",
    [
        (None, None, AT - 2, None, 0, 100, "2.0 s"),
        (AT - 10, AT, AT - 2, AT + 1, 80, 20, "3.0 s"),
        (AT - 10, None, AT - 2, AT - 3, 80, 0, "0.0 s"),
        (AT - 10, None, AT + 1, None, 100, 0, "0.0 s"),
    ],
)
def test_timeline_bounds(submitted, finished, started, ended, left, width, seconds):
    """Missing timestamps and clock changes never place bars outside their lane."""
    j = _job(submitted, finished)
    a = AttemptRange(types_pb2.TASK_KIND_MAP, 0, 0, "w", started, ended)
    (bar,) = statusweb._timeline(j, AT, [a])
    assert (bar["left"], bar["width"], bar["seconds"]) == (left, width, seconds)


def test_timeline_unknown_start():
    """An unknown assignment time cannot be placed on the job's time scale."""
    a = AttemptRange(types_pb2.TASK_KIND_MAP, 0, 0, "w", None)
    assert statusweb._timeline(_job(), AT, [a]) == []


@pytest.mark.parametrize(
    "finished,states",
    [
        (None, ["superseded", "completed", "lost", "running"]),
        (AT, ["superseded", "completed", "lost", "abandoned"]),
    ],
)
def test_timeline_outcomes(finished, states):
    """Rows show the coordinator's outcome; a job's end abandons open ones."""
    m = types_pb2.TASK_KIND_MAP
    attempts = [
        AttemptRange(m, 0, 0, "w", AT - 8, AT - 4, outcome="superseded"),
        AttemptRange(m, 0, 1, "w", AT - 6, AT - 4, ok=True, outcome="completed"),
        AttemptRange(m, 1, 0, "w", AT - 8, AT - 4, outcome="lost"),
        AttemptRange(m, 2, 0, "w", AT - 2),
    ]
    bars = statusweb._timeline(_job(AT - 10, finished), AT, attempts)
    assert [b["state"] for b in bars] == states
    assert (bars[0]["width"], bars[0]["seconds"], bars[0]["trace"]) == (40, "4.0 s", "map")
    assert bars[2]["trace"] == "map failed"


def test_timeline_backup_is_text():
    """Backup and outcome labels are readable without colours or generated CSS content."""
    a = STATUS.attempts["job-1"][0]._replace(backup=True)
    st = STATUS._replace(attempts={"job-1": [a]})
    body = statusweb.page(st)
    assert '<span class="backup">backup</span>' in body
    assert '<span class="outcome">completed</span>' in body
    assert 'id="timeline-job-1"' in body and 'id="counters-job-1"' in body


def test_status_json(get):
    """/status.json has the keys the Go server's has, and the page's numbers."""
    code, headers, body = get("/status.json")
    assert code == 200 and headers["Content-Type"] == "application/json"
    doc = json.loads(body)
    assert sorted(doc) == ["at", "jobs", "lost", "workers"]
    assert sorted(doc["jobs"][0]) == sorted(JOB_KEYS)
    # The timeline rides the job: the fixture's three attempts are the labels
    # its Go test's TestTimeline also renders.
    attempts = doc["jobs"][0]["attempts"]
    assert [a["worker"] for a in attempts] == ["w1", "w2", "w1"]
    assert [a["kind"] for a in attempts] == ["map", "map", "reduce"]
    assert attempts[1]["ended"] is None and attempts[0]["ended"] is not None
    assert attempts[2]["ok"] is False
    assert all("outcome" in a for a in attempts) and attempts[1]["outcome"] is None
    assert sorted(doc["workers"][0]) == sorted(
        ["id", "host", "zone", "slots", "last_seen", "running"]
    )
    assert sorted(doc["workers"][0]["running"][0]) == ["job", "progress", "task"]
    assert sorted(doc["lost"][0]) == ["at", "id", "tasks"]
    j1, j2, j3 = doc["jobs"]
    assert (j1["id"], j1["state"], j1["map_completed"], j1["map_total"]) == (
        "job-1",
        "mapping",
        3,
        7,
    )
    assert j1["duration_seconds"] == 2.5 and j2["duration_seconds"] == 90
    assert j3["duration_seconds"] is None and j3["submitted_at"] is None
    assert j2["backup_wins"] == 1 and j2["map_zone_local"] == 2
    run = doc["workers"][0]["running"][0]
    assert (run["job"], run["task"]) == ("job-1", str(M0))
    assert doc["lost"][0]["tasks"] == [f"job-1 {M0}"]
    assert doc["workers"][1]["last_seen"] is None


def _luminance(hex_color):
    """WCAG relative luminance of #rrggbb."""
    if len(hex_color) == 4:
        hex_color = "#" + "".join(c * 2 for c in hex_color[1:])
    chans = [int(hex_color[i : i + 2], 16) / 255 for i in (1, 3, 5)]
    r, g, b = (c / 12.92 if c <= 0.03928 else ((c + 0.055) / 1.055) ** 2.4 for c in chans)
    return 0.2126 * r + 0.7152 * g + 0.0722 * b


@pytest.mark.parametrize("scheme", ["light", "dark"])
def test_text_colours_are_readable(get, scheme):
    """Muted text and the state colours reach WCAG AA (4.5:1) on the panel."""
    css = re.search(r"<style>(.*?)</style>", get("/")[2], re.S).group(1)
    block = (
        re.search(r":root \{(.*?)\}", css, re.S)
        if scheme == "light"
        else re.search(r"prefers-color-scheme: dark\) \{\s*:root \{(.*?)\}", css, re.S)
    ).group(1)
    colours = dict(re.findall(r"--([a-z]+): (#[0-9a-f]{3,6})", block))
    panel = _luminance(colours["panel"])
    for name in ["text", "muted", "blue", "green", "red", "purple"]:
        lum = _luminance(colours[name])
        ratio = (max(lum, panel) + 0.05) / (min(lum, panel) + 0.05)
        assert ratio >= 4.5, f"{scheme} {name}: {ratio:.2f}"


def _fetch(url):
    """GETs a URL and returns its HTTP status."""
    with urllib.request.urlopen(url) as r:
        return r.status


def _ipv6_loopback() -> bool:
    """Says whether this machine has an IPv6 loopback address: a container
    can have IPv6 sockets but no ::1."""
    try:
        with socket.socket(socket.AF_INET6) as s:
            s.bind(("::1", 0))
        return True
    except OSError:
        return False


@pytest.mark.skipif(not _ipv6_loopback(), reason="needs an IPv6 loopback address")
def test_serve_ipv6():
    """An empty host serves IPv6 and IPv4, and an IPv6 host binds, as Go's
    net.Listen."""
    for host, urls in [("", ["127.0.0.1", "[::1]"]), ("::1", ["[::1]"])]:
        srv = statusweb.serve((host, 0), lambda: STATUS)
        try:
            for u in urls:
                assert _fetch(f"http://{u}:{srv.server_address[1]}/") == 200
        finally:
            srv.shutdown()
            srv.server_close()


def test_serve_without_ipv6(monkeypatch):
    """Where the host has no IPv6, an empty host serves IPv4."""

    def no_ipv6(*args):
        """Raises the error a host without IPv6 gives."""
        raise OSError("Address family not supported by protocol")

    monkeypatch.setattr(net, "_Server6", no_ipv6)
    srv = statusweb.serve(("", 0), lambda: STATUS)
    try:
        assert _fetch(f"http://127.0.0.1:{srv.server_address[1]}/") == 200
    finally:
        srv.shutdown()
        srv.server_close()


def test_stalled_client_is_dropped(monkeypatch):
    """A client that never finishes its request is disconnected after the
    read timeout instead of holding a thread forever."""
    monkeypatch.setattr(statusweb, "READ_TIMEOUT", 0.2)
    srv = statusweb.serve(("127.0.0.1", 0), lambda: STATUS)
    try:
        with socket.create_connection(("127.0.0.1", srv.server_address[1])) as c:
            c.sendall(b"GET / HTTP/1.1\r\n")
            c.settimeout(5)
            assert c.recv(1024) == b""
    finally:
        srv.shutdown()
        srv.server_close()


def test_empty_page():
    """The page says there are no jobs or workers."""
    body = statusweb.page(Status(AT, [], [], [], {}))
    for want in ["No jobs yet.", "No workers.", "None."]:
        assert want in body


def test_metrics(get):
    """The metrics match the Go coordinator's names and labels."""
    code, headers, body = get("/metrics")
    assert code == 200 and headers["Content-Type"].startswith("text/plain; version=0.0.4")
    for want in [
        "# TYPE mr_workers gauge\nmr_workers 2\n",
        'mr_job_tasks{job="job-1",kind="map",state="completed"} 3\n',
        'mr_job_tasks{job="job-1",kind="reduce",state="total"} 4\n',
        'mr_job_counter{job="job-1",name="map.input_records"} 12\n',
        'mr_job_counter{job="job-1",name="odd\\"name"} 1\n',
        'mr_job_duration_seconds{job="job-1"} 2.5\n',
        'mr_job_duration_seconds{job="job-2"} 90\n',
        'mr_job_backups{job="job-2",state="started"} 3\n',
        'mr_job_backups{job="job-2",state="won"} 1\n',
        'mr_job_map_tasks_local{job="job-2",level="host"} 5\n',
        'mr_job_map_tasks_local{job="job-2",level="zone"} 2\n',
    ]:
        assert want in body, want
    assert 'mr_job_duration_seconds{job="job-3"}' not in body


def test_label_escapes():
    """A label value escapes quotes, backslashes and newlines."""
    assert statusweb.label('a\\b"c\nd') == '"a\\\\b\\"c\\nd"'


def test_duration_clock_set_back():
    """A job submitted before the clock was set back has run for 0 s, not less."""
    j = _job(AT)
    assert statusweb.duration(j, AT - 1) == 0
    j.finished_at.FromNanoseconds(round((AT - 1) * 1e9))
    assert statusweb.duration(j, AT) == 0


@pytest.mark.parametrize(
    "ns, want",
    [
        (0, "0s"),
        (49_999_999, "0s"),
        (50_000_000, "100ms"),
        (300_000_000, "300ms"),
        (2_450_000_000, "2.5s"),  # half rounds away from zero, as Go
        (90 * 10**9, "1m30s"),
        (3600 * 10**9 + 10**8, "1h0m0.1s"),
        (7322 * 10**9, "2h2m2s"),
    ],
)
def test_go_duration(ns, want):
    """A duration formats as Go's time.Duration does."""
    assert statusweb.go_duration(ns) == want


@pytest.mark.parametrize(
    "x, want",
    [
        (0.0, "0"),
        (2.5, "2.5"),
        (90.0, "90"),
        (123456.5, "123456.5"),
        (1e6, "1e+06"),
        (1234567.0, "1.234567e+06"),
        (0.0001, "0.0001"),
        (0.00001, "1e-05"),
        (0.000123, "0.000123"),
        (-2.5, "-2.5"),
    ],
)
def test_go_float(x, want):
    """A float formats as Go's %g does."""
    assert statusweb.go_float(x) == want


def test_server_status(tmp_path):
    """Server.status shows the jobs, the live workers with their running
    tasks and when they were last seen by the wall clock, and lost workers."""
    wall, tick = [AT], [100.0]
    c = Coordinator(Server(Config(now=lambda: wall[0], clock=lambda: tick[0], worker_timeout=5)))
    assert c.s.status() == Status(AT, [], [], [], {})
    w1, w2 = c.register(host="h1"), c.register(host="h2")
    job = c.submit(
        program="wordcount",
        inputs=[write(tmp_path / "in.txt")],
        output=str(tmp_path / "out"),
        num_reduce_tasks=1,
    )
    c.next(w1)
    wall[0], tick[0] = AT + 2, 102.0
    c.heartbeat(w2)
    wall[0], tick[0] = AT + 3, 103.0
    st = c.s.status()
    assert st.at == AT + 3
    assert [j.job_id for j in st.jobs] == [job]
    seen = [(w.worker.id, w.worker.info.host, w.worker.last_seen, w.running) for w in st.workers]
    assert seen == [(w1, "h1", AT, [JobTask(job, M0)]), (w2, "h2", AT + 2, [])]
    assert st.lost == []
    c.s.expire(106.0)  # w1 has been silent for 6 s
    st = c.s.status()
    assert [w.worker.id for w in st.workers] == [w2]
    assert st.lost == [LostWorker(w1, AT + 3, [JobTask(job, M0)])]


def test_server_status_while_the_log_fails(tmp_path):
    """The status page keeps working while the log refuses records."""

    class Failing:
        def append(self, record):
            """Fails every write, as a full disk does."""
            raise OSError("disk full")

    c = Coordinator(Server(Config(log=Failing())))
    c.register()
    with pytest.raises(Aborted):
        c.submit(
            program="wordcount",
            inputs=[write(tmp_path / "in.txt")],
            output=str(tmp_path / "out"),
            num_reduce_tasks=1,
        )
    assert len(c.s.status().workers) == 1
    assert b"mr_workers 1\n" in statusweb.metrics(c.s.status())
    assert time.time() - c.s.status().at < 60
