# ADR 0029: Job files in Go and Python, on workers of either language

Date: 2026-12-24. Status: accepted. Issues: #38, #39, and the artifacts part
of #52.

## Context

A job file was Go source ([ADR 0015](0015-user-job-files.md)), which only Go
workers can load. A program written in Python ran in local mode alone, though
Python has a coordinator and a worker ([ADR 0027](0027-python-worker.md)).
#38 asks for Python map and reduce functions on Go workers, with batches,
back-pressure, and exceptions that name their record. #52 asks how a job's
code reaches the workers: source inline, a container image, or a wheel or
binary.

## Decision

1. **A job file is one source file in Go or Python, sent inside the
   `JobSpec`**, at most 1 MiB: Go in `program_source`, Python in
   `python_source`. `mr` takes the language from the file's name, or from
   `-udf`. A Python job file is a module that defines a `Program` named
   `program`, as the example programs do. Python has a field of its own, and
   its job a name that ends in `.py`, so that a coordinator from before this
   decision sees a program it does not know, and not Go code.
2. **A worker runs its own language's files in its own process.** Go is
   interpreted by Yaegi, and Python is imported.
3. **It runs the other language's in a host**, a child process for each task
   attempt: `python -m mapreduce_reloaded.udf` or `mr udf-host`. The worker
   needs `-python PATH` or `-mr PATH`, checks at start that the host runs, and
   then lists the language in its capabilities. Without the flag it gets no
   such task.
4. **The host runs only the user's functions.** Input, sorting, spills, the
   shuffle, files and commits stay in the worker, so the output is the same
   bytes whichever way the functions ran.
5. **The two talk over the host's standard input and output**, with the
   messages of `proto/mapreduce/v1/udf.proto`, each preceded by its length.
   They take turns, and a message carries up to about 256 KiB of records. So
   there is no deadlock to design around, and a slow side holds back the
   other: at most one batch waits. A reply is at most 96 MiB, so that what
   user code emits can fail its own attempt but not use up the worker's
   memory. That leaves room for a key and a value of 64 MiB together, the
   most that map output holds anyway.
6. **An error names the record it is for**, so a bad record is skipped as in
   the worker's own language ([ADR 0011](0011-bad-records.md)). A host that
   dies without a word fails the attempt, with the last lines it printed.

Counters, side files and log lines travel in the same messages.

## Consequences

- `mr submit examples/wordcount.py` on the Go cluster gives the bytes of the
  compiled word count. `make py-e2e` checks every mix of coordinator, worker
  and job-file language ([interoperability](../interop.md)).
- The Go image has no Python.
  [`python-udf.yaml`](../../deploy/compose/python-udf.yaml) runs the Go
  workers in an image that has.
- A host can be killed, so a stuck function in one stops when its attempt is
  cancelled, which one inside a worker does not. For that, `-python` must name
  the interpreter itself, or a script that replaces itself with it (`exec`): a
  Go worker kills only the process it started.
- An older coordinator refuses Python job files, and one that finds such a job
  in its log keeps it waiting. It can be cancelled there, and goes on under a
  newer coordinator. But a worker from before
  [ADR 0027](0027-python-worker.md) may be given the job there, and fail
  it for good. So let Python jobs finish, or cancel them, before going back,
  and upgrade the coordinator and the workers before submitting one: an older
  Python cluster whose own programs include one named like the job file would
  run that program instead.
- A reducer in a host cannot write one record of more than 64 MiB, which one
  inside a worker can with text output. The job fails and says so. The record
  is not skipped as a bad one.
- A host shares its worker's memory limit. The limits on a record and on a
  reply bound one message, which takes several times its size in the two
  processes together, so very large records need workers with memory to spare.
- A job file may import only what its worker has: the standard library, and
  for Python also the packages installed beside `mapreduce_reloaded`.
- It costs time. In one container with 4 vCPUs, word count over 64 MiB (13.7
  million words, 8 map and 4 reduce tasks, four one-CPU Go workers) took a
  median of 3.8 s (3.5 to 4.2) compiled, 7.7 s (7.4 to 8.8) as a Python job
  file and 9.2 s (7.4 to 9.7) as an interpreted Go one, over five interleaved
  runs. This was not measured on the course VM, so do not compare it with the
  published experiments. The messages have since become simpler: a key goes
  with each of its values, and the host does the grouping. That took a local
  Python word count over 32 MiB from 12.8 s of CPU time to 14.3 s with the
  combiner, and from 13.5 s to 14.9 s without it (medians of three runs).
- Tasks may share a process or not, so functions must not rely on variables
  that they change. A worker loads a Python file afresh for each attempt, but
  keeps a compiled Go one. Local mode runs all tasks of a Go job file on one
  copy, but each task of a Python one in a host of its own. Python's `hash()` differs between processes, so a partitioner must not
  use it.
- What user code logs reaches the worker with the host's next message, so the
  last lines of a host that is killed can be lost.
- A host has the worker's rights and is no sandbox
  ([ADR 0018](0018-trust-model.md)).

## Alternatives rejected

- **A container image, wheel or binary for each job.** Each needs a registry
  or a store that every worker reaches, a build step for the user, and rules
  for when to delete it. One file in the job needs none of these, and the
  coordinator's log then holds everything needed to run the job again. The
  cost is that a program of several files, or with its own dependencies, does
  not fit.
- **gRPC to a long-lived host.** Attempts would share a process, so one that
  crashes or hangs would take others with it, and a port would have to be
  found and protected.
- **Lines of text, as Hadoop Streaming.** Keys and values are bytes, which
  may contain newlines and tabs.
- **Embedding Python in the Go worker.** It needs cgo, which the static image
  does without.
