"""A worker's Prometheus metrics (§4.8), with the names and labels of
go/internal/worker/metrics.go, so one dashboard reads either."""

import threading
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler

from mapreduce_reloaded import promtext
from mapreduce_reloaded.net import READ_TIMEOUT

_KINDS = ("map", "reduce")

# The counters without labels: mr_worker_<name>_total.
_COUNTERS = {
    "map_input_bytes": "Bytes of input splits mapped, counted when each map task ends.",
    "map_output_bytes": "Bytes of map output written.",
    "shuffle_fetched_bytes": "Bytes of map output fetched from workers.",
    "reduce_output_bytes": "Bytes of keys and values reduced into the output, "
    "counted when each reduce task ends.",
    "registrations": "Registrations with the coordinator.",
    "pruned_jobs": "Ended jobs whose map output was deleted.",
    "pruned_bytes": "Bytes of map output deleted after their job ended.",
    "disk_waits": "Times the worker stopped taking tasks because its disk was nearly full.",
}


class Stats:
    """Counts what a worker has done since it started, across registrations."""

    def __init__(self):
        self._mu = threading.Lock()
        self._counts: Counter[str | tuple[str, str]] = Counter()
        self.disk_free = 0  # at the last check

    def add(self, name: str, n: int = 1) -> None:
        with self._mu:
            self._counts[name] += n

    def get(self, name: str) -> int:
        with self._mu:
            return self._counts[name]

    @contextmanager
    def running(self, kind: str) -> Iterator[None]:
        """Counts a task attempt as running in the block, and then how it
        ended: badly if the block raises."""
        result = "failed"
        self.add((kind, "running"))
        try:
            yield
            result = "ok"
        finally:
            self.add((kind, "running"), -1)
            self.add((kind, result))

    def metrics(self) -> bytes:
        """Renders the counts in the Prometheus text format."""
        with self._mu:
            n = self._counts.copy()
        lines = promtext.family(
            "mr_worker_tasks_total", "counter", "Task attempts finished, by kind and result."
        )
        for kind in _KINDS:
            for result in ("ok", "failed"):
                labels = f'kind="{kind}",result="{result}"'
                lines.append(f"mr_worker_tasks_total{{{labels}}} {n[kind, result]}")
        lines += promtext.family(
            "mr_worker_task_running", "gauge", "Task attempts running, by kind."
        )
        for kind in _KINDS:
            lines.append(f'mr_worker_task_running{{kind="{kind}"}} {n[kind, "running"]}')
        for name, help in _COUNTERS.items():
            name, count = f"mr_worker_{name}_total", n[name]
            lines += [*promtext.family(name, "counter", help), f"{name} {count}"]
        lines += promtext.family(
            "mr_worker_disk_free_bytes",
            "gauge",
            "Free bytes on the work directory's file system, at the last task request.",
        )
        lines.append(f"mr_worker_disk_free_bytes {self.disk_free}")
        return ("\n".join(lines) + "\n").encode()


def handler(stats: Stats) -> type[BaseHTTPRequestHandler]:
    """Returns a request handler that serves stats at /metrics."""

    class Handler(BaseHTTPRequestHandler):
        timeout = READ_TIMEOUT

        def do_GET(self):
            if self.path.partition("?")[0] != "/metrics":
                self.send_error(404)
                return
            body = stats.metrics()
            self.send_response(200)
            self.send_header("Content-Type", promtext.CONTENT_TYPE)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):
            pass  # as the Go worker, which logs no requests

    return Handler
