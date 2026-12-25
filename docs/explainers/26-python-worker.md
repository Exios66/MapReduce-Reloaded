# Explainer — The Python Worker (#37)

`python -m mapreduce_reloaded.worker` runs map and reduce tasks for either
coordinator. It does what `go/cmd/worker` does, with the same flags, and a
cluster can have both kinds: each reads the other's map output
([interoperability](../interop.md)). It exists to check the worker's half of
the contract, as [the Python coordinator](25-python-coordinator.md) checks
the other ([ADR 0027](../design/0027-python-worker.md)).

## The pieces

| Part | Python | Go |
| --- | --- | --- |
| Command and flags | `worker/__main__.py` | `go/cmd/worker` |
| Asking for tasks, reports, heartbeats | `worker/worker.py` | `go/internal/worker` |
| Serving and fetching map output | `worker/shuffle.py` | `go/internal/shuffle` |
| Work directory, free space, clean-up | `worker/disk.py` | `go/internal/worker`, `go/cmd/worker` |
| Metrics | `worker/metrics.py`, `promtext.py` | `go/internal/worker`, `go/internal/promtext` |
| A map or reduce attempt | `task.py` | `go/internal/task` |
| Messages to and from Python objects | `wire.py` | `go/internal/wire` |
| Python job files | `jobfile.py` | the host, `udf.py` |
| Go job files | `udfhost.py` | `go/internal/jobfile` |
| Stopping an attempt early | `scope.py` | `context.Context` |

`task.py` is also what Python's local mode runs, so a task in the cluster and
in the oracle is the same code.

## Three threads

```text
main thread        asks for a task, runs it (user code too), reports, repeats
heartbeat thread   says "alive", how far the task is, and hears what to stop
shuffle loop       one asyncio loop serving map output to every reducer
```

They share Python's one interpreter lock, so a worker keeps about one core
busy. More cores need more workers.

The shuffle uses `asyncio` and not a pool of threads because a reducer opens
every map output before it merges them, and keeps each stream open until the
merge has read it. With a pool, streams that wait for their reader could take
every thread, while the reducers wait for streams that cannot start.

## What it can run

At registration it sends `WorkerInfo.capabilities`: the seven example
programs, Python job files, and the codecs whose packages are installed. With
`-mr PATH`, the Go `mr` command, it lists Go job files too, and runs their
functions in a process of `mr` beside it
([ADR 0029](../design/0029-job-files-in-both-languages.md)). It lists no
storage scheme, because it reads only local files. The coordinator gives it no
task of a job that needs more.

## When something fails

| What | What happens |
| --- | --- |
| User code raises on a record | The report names the record; after two crashes the job skips it ([explainer 19](19-bad-records.md)) |
| `OSError` or `MemoryError` | The attempt fails and is tried again; no record is blamed |
| A fetch breaks | It resumes at the byte it reached, up to four times in a row ([explainer 15](15-shuffle.md)) |
| Map output is gone or damaged | The report says which, and the coordinator runs that map task again |
| The coordinator says the attempt is not needed | It stops at its next record or key, and leaves no output |
| The coordinator restarts or has forgotten the worker | The worker registers again under a new ID |
| Too little free disk | It asks for no task until there is room (`-min-free-mib`) |
| `SIGTERM` | It stops the attempt, removes its temporary directory and exits; user code that does not return is abandoned after 5 s |

## How we know it works

- `python/tests/test_worker.py`, `test_worker_shuffle.py`,
  `test_worker_disk.py` and `test_worker_main.py` cover each part, with a
  floor on coverage in `python/cover-floors.txt`.
- `python/tests/test_interop_e2e.py` runs it as a process with both
  coordinators, alone and beside Go workers, and compares every output with
  local mode's. `make py-e2e` runs it.

## Questions a reviewer may ask

- **Is it as fast as the Go worker?** Nobody has measured it here. The
  interpreter runs every record, so expect it to be much slower. The
  experiments use Go workers only.
- **Can it run my Python program on the cluster?** Yes, if the program is one
  file: `mr submit my_job.py OUT IN`. Go workers started with `-python` run it
  too. [`examples/wordcount.py`](../../examples/wordcount.py) is one.
- **What if user code hangs?** The heartbeats go on, so the worker counts as
  alive. A backup attempt on another worker can finish the task
  ([explainer 20](20-backup-tasks.md)).
