# Interoperability: Go and Python in one cluster

The coordinator and the worker each exist in Go and in Python, written from
the same contract ([ADR 0001](design/0001-languages-and-shared-contract.md)):
the messages in `proto/mapreduce/v1`, the [file format](file-format.md) and
the partition hash. Any mix of them runs a job, and the output is the same
bytes as local mode's. `make py-e2e` checks that, and CI's `go` job runs it.

## What is checked

`python/tests/test_interop_e2e.py` starts real processes on localhost and
compares each job's part files with those `mr run -local` writes.

| Dimension | Values |
| --- | --- |
| Coordinator | Go, Python |
| Workers | two Go, two Python, or one of each |
| Programs | `wordcount`, `invertedindex`, `distsort` |
| Shuffle and codec | from the workers with zstd; through shared storage uncompressed ([ADR 0026](design/0026-durable-shuffle.md)) |

Every combination passes, for all three programs:

| | Go workers | Python workers | Both |
| --- | --- | --- | --- |
| **Go coordinator** | pass | pass | pass |
| **Python coordinator** | pass | pass | pass |

It also checks that:

- a job survives losing a worker of either kind in a mixed cluster;
- a job submitted as a Go job file runs on the Go workers of a mixed cluster
  only;
- a coordinator killed mid-job can be replaced by the other kind on the same
  `-data-dir`, which finishes the job from the first one's log.

`python/tests/test_coordinator_e2e.py` runs the Go end-to-end scenarios
against the Python coordinator with Go workers
([explainer 25](explainers/25-python-coordinator.md)).

## What each side can run

| | Go worker | Python worker |
| --- | --- | --- |
| The seven example programs | yes | yes |
| Go job files | yes | no |
| Files under `/data` or another shared path | yes | yes |
| `s3://` files | yes | no |
| zstd and Snappy | yes | when `zstandard` and `python-snappy` are installed |

Workers send this list when they register, and the coordinator offers each
one only tasks it can run ([ADR 0027](design/0027-python-worker.md)). If no
registered worker can run a job, the job waits, and the coordinator logs what
is missing.

The Python coordinator also refuses `s3://` jobs when they are submitted.
Python map and reduce functions on a Go worker (#38) do not exist; a program
written in Python runs in Python's local mode.

## Run a mixed cluster

On localhost, from `python/`, with a Go coordinator already on port 7070:

```sh
python -m mapreduce_reloaded.worker -coordinator localhost:7070 -listen :7171
```

Under Compose, two Go and two Python workers take the place of the usual four
Go ones. From `deploy/compose/`:

```sh
../../scripts/output-volume.sh   # names this checkout's output volume in .env
docker compose -p mapreduce -f compose.yaml -f python-workers.yaml up -d --build
```

The tests check this override's configuration. No test builds its image or
runs it, because CI has no Docker.

## Speed

Python workers are here to check the contract, not to be fast. No experiment
has timed them against the Go ones, and the published results use Go workers
only.
