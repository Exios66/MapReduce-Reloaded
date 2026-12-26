# Python reference implementation

The reference for the programming API, the MRKV file format and local mode.
For the same uncompressed job, it writes the same bytes as the Go
implementation. Its coordinator (#36) and its worker (#37) also run in a
cluster, together or with the Go ones
([interoperability](../docs/interop.md)).

```sh
pip install -e ".[dev]"       # the package and the dev tools (from this directory)
python3 -m pytest             # the tests (make py-test runs these)
python3 -m mapreduce_reloaded run --local -m 3 -r 4 wordcount /tmp/wc '../testdata/corpus/*.txt'
```

Usage mirrors `mr run -local`:

```sh
python -m mapreduce_reloaded run --local [-m M] [-r R] [--param NAME=VALUE]...
    [--input-format text|kv] [--output-format text|kv]
    [--intermediate-codec none|zstd|snappy] [--output-codec none|zstd|snappy]
    PROGRAM OUTPUT_DIR INPUT...
```

`PROGRAM` is an example name such as `wordcount`, or `module:attribute` naming
your own `Program`. zstd and Snappy need the optional `zstandard` and
`python-snappy` packages (`pip install -e ".[compression]"`).

## The coordinator

<!-- pyml disable md033 -->
<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:e6395a2c67483670c3c56bd7f266dd5879949909b6073882f12937d81e1b2210 -->

`python -m mapreduce_reloaded.coordinator` serves a coordinator as
`go/cmd/coordinator` does, with the same flags and defaults. Leading-zero
integers parse differently: `-keep-jobs=010` means 10 in Python and 8 in Go.
Workers of either kind and `mr` work with it unchanged:

<!-- /coderabbit-ai-generated:v1 -->
<!-- pyml enable md033 -->

```sh
python -m mapreduce_reloaded.coordinator [-addr :7070] [-http :8080]
    [-api] [-data-dir dir] [-backups=false] [-speculation paper|late|off]
    [-keep-jobs n] [-max-task-failures n]
    [-log-format text|json] [-log-level debug|info|warn|error]
```

With `-data-dir` it logs every decision there and resumes from that log
when restarted. With `-http` it serves the status page at `/` and
Prometheus metrics at `/metrics`, under the Go coordinator's metric names,
so the Grafana dashboard reads either. With `-api` it also takes jobs there
([job service](../docs/explainers/27-job-service.md)). `tests/test_coordinator_e2e.py` runs
the Go end-to-end scenarios against it: word count, every example, a
killed worker and a restarted coordinator.

## The worker

`python -m mapreduce_reloaded.worker` runs tasks for either coordinator, with
the flags of `go/cmd/worker`:

```sh
python -m mapreduce_reloaded.worker [-coordinator localhost:7070]
    [-listen :7071] [-advertise host:7071] [-work-dir dir]
    [-http :8081] [-min-free-mib n] [-mr path]
    [-log-format text|json] [-log-level debug|info|warn|error]
```

It runs the example programs and Python job files over local files, one task
at a time, so start one for each core. With `-mr`, the path of the Go `mr`
command, it runs Go job files too. `s3://` files need Go workers; the
coordinator sends those jobs to them
([explainer](../docs/explainers/26-python-worker.md)).

## The client

`mapreduce_reloaded.client.Client` submits jobs to either coordinator over
HTTP, follows them and cancels them. The coordinator must run with `-api`:

```python
from mapreduce_reloaded.client import Client

jobs = Client("http://127.0.0.1:18780")
job = jobs.submit("wordcount", "/corpus/*.txt", "/data/out/py")
print(jobs.wait(job).counters.values)
```

The first argument may also be the path of a `.py` or `.go` job file, for
workers that run that language's.

## Layout (`mapreduce_reloaded/`)

| Module | Role |
| --- | --- |
| `api.py` | `Program`, `JobSpec`, the `@mapper`, `@reducer` and `@combiner` decorators, and the task context |
| `local.py` | Local mode, with the same counters as Go |
| `task.py`, `scope.py` | One map or reduce attempt, for local mode and the worker, and how to stop one early |
| `split.py`, `extsort.py`, `combine.py` | Input splits, external sort, the combiner |
| `coordinator/` | The coordinator, ported from `go/internal/coordinator` and `go/cmd/coordinator` (#36): task table, worker registry, gRPC service, recovery from its write-ahead log, the status page and `/metrics` (`statusweb.py`), the job API (`restapi.py`), and the entry point (`__main__.py`) |
| `worker/` | The worker, ported from `go/internal/worker`, `go/internal/shuffle` and `go/cmd/worker` (#37): the task loop, the shuffle's server and client, the work directory, `/metrics`, and the entry point (`__main__.py`) |
| `wire.py`, `net.py`, `logs.py`, `promtext.py` | What the coordinator and the worker share: message conversion and job validation, addresses and the HTTP server, logs, the metrics format |
| `client.py` | A client of the job API |
| `jobfile.py`, `udf.py`, `udfhost.py` | Python job files; the process that runs them for Go workers; and the one that runs Go job files for the Python worker (ADR 0029) |
| `wal.py` | The write-ahead log, in the same file format as `go/internal/wal` |
| `formats/` | The text format and the MRKV reader and writer |
| `partition/` | The partition hash, checked against shared test vectors |
| `examples/` | The seven example programs |
| `gen/` | Python code generated from [`proto/`](../proto/); committed, regenerate with `make proto` |

## Writing a program

```python
from mapreduce_reloaded.api import Program, mapper, reducer


@mapper
def count_map(ctx, offset, line):
    for word in line.split():
        yield word, b"1"


@reducer
def count_reduce(ctx, word, counts):
    yield word, str(sum(int(c) for c in counts)).encode()


program = Program(mapper=count_map, reducer=count_reduce)
```

Save it as `mycount.py` and run it with `--local ... mycount:program`. Keys
and values are `bytes`. See
[the programming API](../docs/explainers/07-programming-api.md).
