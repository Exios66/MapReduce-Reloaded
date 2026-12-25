# Examples

This directory holds the files the documentation runs, not the compiled
example programs (those live in `go/examples/`).

- [`wordcount.go`](wordcount.go): word count as a job file, `package job`
  with `Map`, `Reduce` and `Combine`. Its source is sent with the job and
  interpreted by the workers (ADR 0015); no compiled binary is uploaded.
  Submit it on the cluster with `bin/mr submit`, or run it in one process
  with `bin/mr run -local`; the file's header comment shows the submit command.
  Its output is the compiled-in `wordcount` program's, byte for byte. The
  quick start in the [README](../README.md#quick-start) and the
  [demo](../docs/demo.md) both use it.
- [`wordcount.py`](wordcount.py): the same job as a Python file, with the same
  output. It needs workers that run Python job files (ADR 0029,
  [`python-udf.yaml`](../deploy/compose/python-udf.yaml)).
- [`invertedindex.go`](invertedindex.go), [`distsort.go`](distsort.go): two more
  of the example programs as job files, which `make py-e2e` runs on every mix
  of workers. The Python ones are
  `python/mapreduce_reloaded/examples/invertedindex.py` and `distsort.py`,
  which are job files as they are.
- [`demo.ipynb`](demo.ipynb): the demo walkthrough from the runbook (§5),
  cell by cell ([`docs/runbook.md`](../docs/runbook.md)). It needs the
  running cluster (`make cluster-up mr`), the example data (`make
  upload-example`) and the `notebook` extra (`pip install -e
  'python[notebook]'`). It submits the compiled `wordcount` and `urlfreq`
  programs by name and this directory's job file, with the combiner on and
  off; kills a worker during a 1 GiB sort and crashes the coordinator during
  another (`KILL_WORKER = False` and `RESTART_COORDINATOR = False` skip
  them); checks local mode, the cluster and `testdata/corpus/expected`
  against each other, byte for byte; shows the evaluation figures, each
  numbered and captioned; and ends with a scorecard of every claim the run
  checked. The text before each section's code tells the story as it runs:
  what the cell does, what to point at in its output, and how it leads to
  the next. It runs from a clone's `examples/` directory in about two
  minutes on the course VM; a copy it cannot confirm is a clone of `main`
  current with `origin/main` (a zip download, another branch, no network)
  gets a warning and runs anyway. The
  [demo](../docs/demo.md) is the script for a live review, with timings.

- [`features.ipynb`](features.ipynb): a tour of the features on one
  machine, the demo's companion. It needs no cluster and no Docker: it runs
  every job in its own process with the Python library's local mode, and
  writes only to a temporary directory it removes, so it is safe to run
  beside the demo. It writes word count in two functions and checks it
  against `testdata/corpus/expected`; shows that the output does not depend
  on M, how keys are partitioned and sorted, the combiner's saving, user
  counters, parameters and side outputs; runs all seven example programs
  against their golden output; and shows the MRKV format's codecs and
  checksums, the external sort, the write-ahead log's recovery rules, and
  Go and Python agreeing byte for byte. It ends with a scorecard. It is
  committed with the outputs of a full run, so it reads complete on GitHub;
  rerun it with `jupyter nbconvert --to notebook --execute --inplace
  examples/features.ipynb` and the `compression` and `notebook` extras.

To run any of them, start with the commands in the README's
[quick start](../README.md#quick-start).

The compiled example programs — `grep`, `distsort`, `wordcount`,
`invertedindex`, `reverselinks`, `termvector`, `urlfreq` — are registered
programs in `go/examples/` and run with `mr run` or on the cluster by name.
