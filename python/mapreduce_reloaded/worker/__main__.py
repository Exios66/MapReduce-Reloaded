"""Runs tasks for a coordinator until it says to exit, mirroring go/cmd/worker,
with the same flags:

    python -m mapreduce_reloaded.worker -coordinator host:7070 [-listen :7071]
        [-advertise host:7071] [-work-dir dir] [-min-free-mib n] [-http :8081]
        [-mr path] [-log-format text|json] [-log-level debug|info|warn|error]

It keeps map output in its work directory and serves it to reducers on
-listen; other workers reach it at -advertise. It deletes a job's map output
once the coordinator says the job has ended, and takes no task while the work
directory has under -min-free-mib free. Without -work-dir it uses a new
temporary directory and removes it on exit. With -listen "" it serves nothing:
every worker must then share the same -work-dir, and reducers read map output
from there. With -http it serves Prometheus metrics at /metrics (§4.8).

It runs the example programs and Python job files, over local files, on one
core (ADR 0027). With -mr, the path of the Go mr command, it also runs Go job
files (ADR 0029). Files in object storage need Go workers. It exits with
status 2 for bad flags and 1 for any other error.
"""

import argparse
import logging
import signal
import socket
import sys
import tempfile
import threading
from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass

import grpc

from mapreduce_reloaded import examples, udfhost, wire
from mapreduce_reloaded.gen.mapreduce.v1 import coordinator_pb2_grpc, types_pb2
from mapreduce_reloaded.local import raise_open_file_limit
from mapreduce_reloaded.logs import FORMATS, LEVELS, setup_logs
from mapreduce_reloaded.net import grpc_address, http_address, serve_http
from mapreduce_reloaded.scope import Scope
from mapreduce_reloaded.worker import metrics, shuffle
from mapreduce_reloaded.worker.disk import temp_work_dir
from mapreduce_reloaded.worker.worker import Worker, capabilities

log = logging.getLogger("mapreduce_reloaded.worker")

# How long a stopped worker waits for its running attempt, in seconds. The
# attempt ends at its next record; user code that does not get to one is
# abandoned, and ends with the process.
EXIT_GRACE = 5.0


@dataclass
class Options:
    """The worker's flags."""

    coordinator: str = "localhost:7070"
    listen: str = ":7071"
    advertise: str = ""
    work_dir: str = ""
    http: str = ""
    mr: str = ""
    min_free_mib: int = 1024
    log_format: str = "text"
    log_level: str = "info"


_HELP = {
    "coordinator": "coordinator address",
    "listen": 'address to serve map output on; "" to use a shared -work-dir instead',
    "advertise": "address other workers fetch map output from "
    "(default: this host and the -listen port)",
    "work_dir": "directory for map output (default: a temporary directory)",
    "http": "address to serve /metrics on (default: none)",
    "mr": "the mr command, to run Go job files with (default: run none)",
    "min_free_mib": "take no task while the -work-dir file system has less than this free, in MiB",
    "log_format": "log format: text or json",
    "log_level": "lowest level to log: debug, info, warn or error",
}


def parse(args: list[str]) -> Options:
    """Parses the worker's flags, which take one dash or two, as Go's flag
    package. Raises SystemExit with status 2 for bad flags, and 0 for -h, after
    printing to stderr or stdout."""
    p = argparse.ArgumentParser(prog="worker", allow_abbrev=False)
    defaults = Options()
    for field, help in _HELP.items():
        name, default = field.replace("_", "-"), getattr(defaults, field)
        p.add_argument(f"-{name}", f"--{name}", default=default, type=type(default), help=help)
    o = Options(**vars(p.parse_args(args)))
    if not o.listen and not o.work_dir:
        p.error('-listen "" needs a shared -work-dir')
    if o.min_free_mib < 0:
        p.error(f"-min-free-mib is {o.min_free_mib}; it must be 0 (any) or more")
    if o.log_format not in FORMATS:
        p.error(f"log format {o.log_format!r} is not text or json")
    if o.log_level not in LEVELS:
        p.error(f"log level {o.log_level!r} is not debug, info, warn or error")
    return o


def run(
    o: Options,
    stop: threading.Event,
    listening: Callable[[types_pb2.WorkerInfo, int | None], None] = lambda info, metrics: None,
    grace: float = EXIT_GRACE,
) -> None:
    """Serves map output and runs tasks until the coordinator says to exit or
    stop is set, and raises the worker's error, if any. It calls listening with
    the worker's information and its metrics port (None without -http) before
    the worker registers. Once stop is set it waits up to grace seconds for the
    running attempt to end."""
    hosts = {}
    if o.mr:
        hosts[wire.GO] = udfhost.command(wire.GO, o.mr)
        try:
            udfhost.check(hosts[wire.GO])
        except ValueError as e:
            raise ValueError(f"-mr cannot run job files: {e}") from e
    host = socket.gethostname()  # only a hint for locality scheduling (§3.4)
    can = capabilities(examples.programs(), hosts)
    info = types_pb2.WorkerInfo(host=host, slots=1, capabilities=can)
    with ExitStack() as stack:
        work_dir = o.work_dir or stack.enter_context(temp_work_dir(tempfile.gettempdir()))
        if o.listen:
            srv = stack.enter_context(shuffle.Server(work_dir, grpc_address(o.listen)))
            info.shuffle_address = o.advertise or f"{host}:{srv.port}"
        channel = stack.enter_context(grpc.insecure_channel(o.coordinator))
        stub = coordinator_pb2_grpc.CoordinatorServiceStub(channel)
        w = Worker(stub, work_dir, info, hosts=hosts, min_free=o.min_free_mib << 20)
        port = None
        if o.http:
            web = serve_http(http_address(o.http), metrics.handler(w.stats))
            stack.callback(web.server_close)
            stack.callback(web.shutdown)
            port = web.server_address[1]
        listening(info, port)

        scope, ended, errs = Scope(), threading.Event(), []

        def target():
            try:
                w.run(scope)
            except Exception as e:
                errs.append(e)
            finally:
                ended.set()
                stop.set()

        # Not on this thread, which signal handlers interrupt: they may not
        # cancel a scope, and user code that never returns must not hold it.
        thread = threading.Thread(target=target, daemon=True)
        thread.start()
        stop.wait()
        if not ended.is_set():
            scope.cancel()
            thread.join(grace)
            if thread.is_alive():
                log.warning("exiting though the running attempt has not ended")
        elif errs:
            raise errs[0]


def main(argv: list[str] | None = None) -> int:
    """Runs the worker until its coordinator says to exit, or SIGINT or
    SIGTERM. Returns 0, or 1 after printing an error from run to stderr. Raises
    SystemExit with status 2 for bad flags or 0 for help."""
    o = parse(sys.argv[1:] if argv is None else argv)
    setup_logs(o.log_format, level=o.log_level)
    raise_open_file_limit()
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    try:
        run(o, stop)
    except Exception as e:
        print(f"worker: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
