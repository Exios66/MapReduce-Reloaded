# ADR 0027: A Python worker, and workers that say what they can run

Date: 2026-12-24. Status: accepted. Issues: #35, #37, #39.

## Context

[ADR 0001](0001-languages-and-shared-contract.md) shares one contract between
Go and Python, and the Python coordinator (#36) showed that its coordinator
half is enough to build from. No Python worker existed, so nothing checked
the other half: the shuffle, task attempts, commits and heartbeats.

A Python worker cannot run every job. Job files are Go source
([ADR 0015](0015-user-job-files.md)), and Python stores only local files. A
coordinator that hands it such a task gets a failure, and eight of those end
the job.

## Decision

1. **`python -m mapreduce_reloaded.worker` mirrors `go/cmd/worker`**: the
   same flags, metric names, heartbeats, disk pause and work-directory
   layout. Local mode and the worker run the same task attempts
   (`mapreduce_reloaded/task.py`).
2. **User code runs in the worker process, on one thread.** Another thread
   sends heartbeats, and the shuffle is served by one `asyncio` loop. A
   reducer holds a stream open to every map output while it merges, so a
   server with a thread for each stream could run out of threads with every
   reducer waiting.
3. **Python runs one task at a time on one core**, as each Go worker in the
   Compose cluster does. More cores need more workers.
4. **Workers say what they can run.** `WorkerInfo.capabilities` lists the
   built-in programs, job-file languages, codecs and storage schemes. The
   coordinator offers a worker no task of a job that needs something else,
   and logs a warning when no registered worker can run a new job. A worker
   that sends no capabilities, as before this change, is offered every job
   except Python job files, which came later
   ([ADR 0029](0029-job-files-in-both-languages.md)).
5. **A Python worker given a job file anyway fails the attempt but not the
   job**, so that a Go worker can still run it under a coordinator that does
   not know capabilities.

An `OSError` or `MemoryError` from user code is taken as the machine's fault
and the attempt is retried. Any other exception is a crash on that record,
which is skipped after two (§4.6, [ADR 0011](0011-bad-records.md)), as a
panic is in Go.

## Consequences

- Clusters of either coordinator with Go, Python or both kinds of workers
  give the same bytes ([interoperability](../interop.md)).
  [`python-workers.yaml`](../../deploy/compose/python-workers.yaml) runs two
  of each under Compose.
- A stuck user function cannot be stopped inside the process. A cancelled
  attempt ends at its next record or key, and a worker told to exit abandons
  a stuck attempt after five seconds.
- User code that holds the interpreter lock for longer than the worker
  timeout, in a C extension for example, stops the heartbeats, and the
  coordinator takes the worker for dead. The task then runs elsewhere (§3.3).
- A crash of the interpreter takes the worker with it. That is the paper's
  worker failure, so the job survives.

## Alternatives rejected

- **`multiprocessing` for user functions**, as #37 first asked, or a child
  process for each attempt. A worker is already a process, so one for each
  core gets round the interpreter lock without a second level of processes. A
  child would isolate user code and could be killed, but every record or file would cross a process boundary, and
  the coordinator already handles the loss of a whole worker.
- **Several tasks at a time in threads.** They would share one core.
- **Letting unsuitable tasks fail and move on.** Each failure counts towards
  the job's limit, so a mixed cluster would end jobs that its Go workers can
  run.
- **Python map and reduce functions on Go workers (#38).** They came later,
  with Python job files ([ADR 0029](0029-job-files-in-both-languages.md)). They
  need a protocol between the two processes and an answer to which Python
  packages a worker has.
