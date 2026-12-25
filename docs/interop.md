# Interoperability: Go and Python in one cluster

The coordinator and the worker each exist in Go and in Python, written from
the same contract ([ADR 0001](design/0001-languages-and-shared-contract.md)):
the messages in `proto/mapreduce/v1`, the [file format](file-format.md) and
the partition hash. Any mix of them runs a job, and the output is
the same bytes as local mode's. The job may be a file in either language, if a
worker can run it: each runs its own language's files, and the other's when it
is [started with the flag for it](#what-each-side-can-run). `make py-e2e` checks
that, and CI's `go` job runs it.

## What is checked

`python/tests/test_interop_e2e.py` starts real processes on localhost and
compares each job's part files with the expected ones in `testdata/`, which the
tests of both local modes compare their output with too.

| Dimension | Values |
| --- | --- |
| Coordinator | Go, Python |
| Workers | two Go, two Python, or one of each |
| Programs | `wordcount`, `invertedindex`, `distsort` |
| Code | built into the workers, a Go job file, a Python job file ([ADR 0029](design/0029-job-files-in-both-languages.md)) |
| Shuffle and codec, built-in code | from the workers with zstd; through shared storage uncompressed ([ADR 0026](design/0026-durable-shuffle.md)) |
| Shuffle and codec, job files | from the workers uncompressed |

Every combination below passes, for all three programs and with the shuffles
and codecs above:

| Coordinator | Code | Go workers | Python workers | Both |
| --- | --- | --- | --- | --- |
| **Go** | built in | pass | pass | pass |
| | Go job file | pass | pass | pass |
| | Python job file | pass | pass | pass |
| **Python** | built in | pass | pass | pass |
| | Go job file | pass | pass | pass |
| | Python job file | pass | pass | pass |

It also checks that:

- a job survives losing a worker of either kind in a mixed cluster;
- without the flags below, a job file runs only on the workers of its own
  language in a mixed cluster;
- a record that crashes a job file is named and skipped, whichever language's
  worker runs it;
- two jobs at once both give the right output and share the workers fairly
  ([ADR 0030](design/0030-job-service.md));
- a coordinator killed mid-job can be replaced by the other kind on the same
  `-data-dir`, which finishes one job, or two, from the first one's log.

`python/tests/test_coordinator_e2e.py` runs the Go end-to-end scenarios
against the Python coordinator with Go workers
([explainer 25](explainers/25-python-coordinator.md)).

## What each side can run

| | Go worker | Python worker |
| --- | --- | --- |
| The seven example programs | yes | yes |
| Go job files | yes | with `-mr PATH`, the Go `mr` command |
| Python job files | with `-python PATH`, a Python that has `mapreduce_reloaded` | yes |
| Files under `/data` or another shared path | yes | yes |
| `s3://` files | yes | no |
| zstd and Snappy | yes | when `zstandard` and `python-snappy` are installed |

Workers send this list when they register, and the coordinator offers each
one only tasks it can run ([ADR 0027](design/0027-python-worker.md)). If no
registered worker can run a job, the job waits, and the coordinator logs what
is missing.

Update the coordinator before you submit Python job files: one from before
[ADR 0029](design/0029-job-files-in-both-languages.md) refuses them as an
unknown program. If you go back to such a coordinator while a Python job runs,
the job waits. Cancel it there, or let it finish under a newer one.

A worker runs the other language's job files in a process beside it, one for
each task attempt, and exchanges batches of records with it. Give `-python` and
`-mr` the program itself, or a script that ends in `exec` of it, so that
stopping the process stops the program.

The Python coordinator refuses `s3://` jobs when they are submitted.

## Run a mixed cluster

First run `make mr data` in the repository root, which builds `bin/mr` and
creates the output directory.

On localhost, from `python/`, with a Go coordinator already on port 7070:

```sh
python -m mapreduce_reloaded.worker -coordinator localhost:7070 -listen :7171 -mr ../bin/mr
```

Under Compose, two Go and two Python workers take the place of the usual four
Go ones. From `deploy/compose/`:

```sh
../../scripts/output-volume.sh   # names this checkout's output volume in .env
docker compose -p mapreduce -f compose.yaml -f python-workers.yaml up -d --build
```

To run Python job files on the usual four Go workers instead, use
`python-udf.yaml`, which gives them an image with Python:

```sh
docker compose -p mapreduce -f compose.yaml -f python-udf.yaml up -d --build
cd ../.. && bin/mr submit -wait examples/wordcount.py /data/out/py '/corpus/*.txt'
```

With both overrides, every worker runs every job file. The tests check the
configuration of both. No test builds their image or runs it, because CI has
no Docker.

## Speed

Python workers are here to check the contract, not to be fast. No experiment
has timed them against the Go ones, and the published results use Go workers
only.

A Python job file on Go workers was timed in one session, in a container with 4
vCPUs and not on the course VM: word count over 64 MiB on four one-CPU workers took
a median of 7.7 s, against 3.8 s for the compiled program and 9.2 s for
[`examples/wordcount.go`](../examples/wordcount.go), interpreted
([ADR 0029](design/0029-job-files-in-both-languages.md)).
