# ADR 0026: A job may keep its map output in shared storage

Date: 2026-12-24. Status: accepted. Issue: #43.

## Context

Map output stays on the disk of the worker that wrote it
([ADR 0008](0008-shuffle.md)), so losing a worker also loses its finished
map tasks, and the coordinator runs them again (§3.3). The paper accepts that
because map output is large and GFS writes are replicated. Losing one worker
of four costs this cluster about a quarter of its finished maps, and today
most systems can put the shuffle in storage that outlives a machine instead.

## Decision

1. **The job chooses.** `JobSpec.shuffle` is `worker` (or empty), the paper's
   design and the default, or `storage`. `mr submit -shuffle storage` sets
   it.
2. **With `storage`, a map attempt writes its partitions under the job's
   output directory**, in the job's part of `_temporary`, on whatever holds
   that output: the shared `/data` or an S3 bucket. Only the sort's spills
   use the worker's own disk. The names contain the job, the task and the
   attempt, so two attempts never write one file and there is nothing to
   rename: the coordinator's record of the attempt that finished says which
   files the reducers read.
3. **The location has a URI and no worker address.** Reducers already read
   such locations as files (ADR 0008), so nothing else changes on their side.
4. **Losing a worker resets only what was on its disk.** Its running
   attempts run again; its completed map tasks with output in shared storage
   stay done.
5. **A job ends with its last reduce task**, not when every map task is
   complete too. A map task reset after the last reducer had read its output
   used to run again for nothing.
6. **A lost or damaged output runs its map task again**, for both kinds. For
   shared storage, each loss also counts towards `-max-task-failures`: a
   worker that dies is a bounded cause of losses, but storage that keeps
   losing or corrupting files would otherwise keep the job running for ever.
7. **The log says which rules a job follows.** `JobSubmitted.rules` is 1 for
   new jobs. A log written before this change has 0, and its jobs are
   replayed under the old rules, so a coordinator can be upgraded while a job
   runs.

The files are removed with the job's `_temporary` directory when the job
ends, however it ends.

## Consequences

- A worker lost late in a job costs one attempt, not its share of the map
  phase. `test_storage_shuffle_worker_killed` and the seeded chaos runs check
  that the output is the same and that no finished map task runs again.
- Every map output byte is written to the shared storage and read back from
  it. On the course VM that is the same disk; with S3 it is two network
  transfers and the requests for M × R objects. No experiment has measured
  the cost yet, so the default stays as it was.
- Bytes read this way are not in `mr_worker_shuffle_fetched_bytes_total`,
  which counts what the shuffle service sent.
- An attempt that loses to a backup leaves its files until the job ends.

## Alternatives rejected

- **A shuffle daemon on each machine**, as Spark and YARN have. It survives a
  worker process, not a machine, and here a worker is the machine.
- **Workers copying map output to each other.** It needs placement and
  repair logic that shared storage already has.
- **A coordinator flag for every job.** The right choice depends on the job:
  its map output size and how long its maps run.
