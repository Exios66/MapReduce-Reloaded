# MapReduce-Reloaded

[![CircleCI](https://dl.circleci.com/status-badge/img/circleci/G3QnJG4kdzGF2XeRsnRapm/SfxKxSQXX24QadG7WkAKAa/tree/main.svg?style=svg)](https://dl.circleci.com/status-badge/redirect/circleci/G3QnJG4kdzGF2XeRsnRapm/SfxKxSQXX24QadG7WkAKAa/tree/main)
![Go 1.26](https://img.shields.io/badge/Go-1.26-00ADD8)
![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB)

A from-scratch re-implementation of Google's MapReduce, as described in
Dean & Ghemawat, [*MapReduce: Simplified Data Processing on Large Clusters*](https://research.google.com/archive/mapreduce-osdi04.pdf)
(OSDI 2004), extended for modern infrastructure: object storage, compression,
containers, gRPC, observability and user job files. Go runs the cluster;
Python is the reference implementation of the API, the file format and local
mode and a coordinator server, and gives the same bytes for the same uncompressed job.

## Quick start

Needs Docker with Compose, GNU `make`, and Python 3.11+ (for the example
data). Go is optional: `make mr` builds the client in Docker without it.
The cluster needs 4 vCPUs, about 3.3 GB of memory and a few GB of disk;
[Cluster VM](docs/cluster-vm.md) has the budgets and the setup.

```sh
git clone https://github.com/Exios66/MapReduce-Reloaded.git
cd MapReduce-Reloaded
make cluster-up            # build the image; start the coordinator and 4 workers
make mr                    # build the host client into bin/mr
make upload-example        # the 4-book corpus and a 10 MB web log
bin/mr submit -m 8 -r 4 -wait examples/wordcount.go /data/out/wc '/data/input/corpus/*.txt'
bin/mr cat /data/out/wc | sort -t$'\t' -k2 -nr | head -5
```

With `-m` set, `mr submit` prints the map task count to stderr; `-wait` then prints the job's status and counters. The first lines are:

```text
mr: 8 map tasks (-m 8)
job-1   SUCCEEDED
map     8/8
reduce  4/4
```

While a job runs, <http://127.0.0.1:18780/> shows the same status, the
workers and their running tasks; `bin/mr status <id>` prints it again.
`make e2e` runs the whole job and compares the output with the golden files;
`make monitoring-up` adds Prometheus and Grafana; `make cluster-down`
removes the containers and network and keeps `data/` and the named
volumes.

<picture>
  <source srcset="docs/assets/status-wordcount-1g-dark.gif" media="(prefers-color-scheme: dark)">
  <img src="docs/assets/status-wordcount-1g-light.gif" alt="The status page during a whole 1 GiB word count (32 map tasks, 4 reduce tasks, four workers): each job's map and reduce progress bars filling with a percentage, backup attempts, key counters, and every worker's running tasks with its progress. The frames are 9 seconds of real time apart, so the loop is a time-lapse of the unchanged page.">
</picture>

<sub>The status page during one whole 1 GiB word count, M = 32, R = 4, in the reader's light or dark color scheme, from its first map task to the final state (job complete, counters, workers idle), which holds at the loop's end. The page refreshes every two seconds and the recording kept its own refresh frames. It shows each job's map and reduce progress with a percentage, backup attempts, key counters, and every worker's running tasks; consecutive frames are 9 seconds of real time apart, and the page's duration clock is the job's elapsed time. `docs/assets/status-wordcount-1g-provenance.json` records the commit, machine, job and capture settings.</sub>

## Capabilities

| Area | What is implemented |
| --- | --- |
| Paper model | Map, reduce, combiner, partitioning, ordering, counters, side outputs, local mode — F1–F23, each with its test in the [paper mapping](docs/paper-mapping.md) |
| Fault tolerance | Worker loss (tasks re-run elsewhere), coordinator crash (write-ahead log replay), backup tasks for stragglers, bad-record skipping, disk-full pause |
| Storage | The host's shared `data/` directory, or an S3-compatible store; commit-on-object-storage |
| Data | Text and key/value formats; zstd and Snappy for intermediate and output data |
| Jobs | A job is one Go or Python file; nothing to compile or upload. Several jobs run at once and share the workers by priority ([job service](docs/explainers/27-job-service.md)) |
| Operations | A job API over HTTP with a Python client, status page, Prometheus metrics, Grafana dashboard, chaos test with seeded worker kills and coordinator crashes |
| Languages | Go cluster; Python reference implementation, with a coordinator and a worker that mix with the Go ones and run the same job files ([interoperability](docs/interop.md)); the same bytes for the same uncompressed job |

Phases 0–4 and 7, and the first part of Phase 6 (#41, #42, #43, #52 and LATE speculation, #284), are done. In Phase 5, Python has a
coordinator and a worker, tested in every mix with the Go ones and with job
files in both languages (`make py-e2e`). See the [roadmap](docs/roadmap.md)
and the [final report](docs/report.md).

## Results

The paper's experiments, rerun on the course VM (4 vCPUs, four one-CPU
workers) on 1 GiB inputs with M = 32 and R = 4, at commit `8f0ddb9` (E0 at
`3a907de`, which adds only input isolation); each
number is the median of five runs, the settings taking turns within each
repeat, and every run's output matched the normal run's.

| Experiment | Result | Figure |
| --- | --- | --- |
| E0: scaling over workers | Word count runs 3.7× faster on 4 workers than on 1, distributed sort 3.1×, grep 2.0× | [E0](#e0-scaling-over-workers) |
| E1: the combiner | 15× to 78× fewer bytes shuffled, 16–42% less job time, more as the keys get more skewed | [E1](#e1-the-combiner) |
| E2: backup tasks | With one worker at 0.2 CPU, backups cut 17.9 s to 11.4 s; with no straggler they cost nothing measurable | [E2](#e2-backup-tasks), [E2–E4](#e2-to-e4-together-what-each-fault-costs) |
| E3: losing a worker | Every job finishes with the undisturbed run's output; it adds +8 s to +26 s in all; lost work is retried after failed fetches or the worker timeout | [E3](#e3-losing-a-worker), [E2–E4](#e2-to-e4-together-what-each-fault-costs) |
| E4: a coordinator restart | Recovery from the log costs 1.2 s (15%) and keeps every finished task | [E4](#e4-a-coordinator-restart), [E2–E4](#e2-to-e4-together-what-each-fault-costs) |
| E5: an interpreted job file | 2.3× slower than compiled with the helpers `api.Words`/`api.Sum`, 10.2× without them | [E5](#e5-an-interpreted-job-file) |
| E6: the combiner on real text | 5.2× fewer bytes and 11% less job time on crawled English, 3.2×/8% in every language, 33×/24% on the book (a best case) | [E6](#e6-the-combiner-on-real-text) |
| E7: the paper's backups against LATE | On four workers of mixed speeds, either rule cuts a sort by 32% (25.2 s to about 17 s); LATE needs fewer backups (1 against 5), and the two times overlap | [E7](#e7-the-papers-backups-against-late) |

In paired comparisons, blue is the system as it ships or undisturbed and
orange the changed or disturbed setting. E0 colors the three workloads;
every bar in the faults summary is a disturbance, so every bar is orange.
E1 and E6 are dumbbells: each
row joins the combiner-on and combiner-off medians, and bytes use a log
axis, so a row's length is the factor the combiner saves. Each figure's
table, the raw CSVs, the machine and the commands are in
[`bench/README.md`](bench/README.md#evaluation-e0e7), in the same order.

### E0: scaling over workers

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="bench/evaluation/E0-dark.png">
  <img alt="E0: speed-up over one worker for grep, distsort and word count on 1, 2 and 4 workers" src="bench/evaluation/E0.png">
</picture>

### E1: the combiner

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="bench/evaluation/E1-dark.png">
  <img alt="E1: bytes shuffled (log scale) and job time with the combiner on and off, one row per Zipf exponent, each pair of medians joined by a line labeled with the saving" src="bench/evaluation/E1.png">
</picture>

### E2: backup tasks

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="bench/evaluation/E2-dark.png">
  <img alt="E2: job time with backups on and off, without and with a straggler, and the straggler runs' tasks completed over time" src="bench/evaluation/E2.png">
</picture>

### E3: losing a worker

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="bench/evaluation/E3-dark.png">
  <img alt="E3: job time with a worker killed at 25, 50 and 75% of the calibration time, each a dumbbell from the no-failure median, and the data rate of the median run killed at 50%" src="bench/evaluation/E3.png">
</picture>

### E4: a coordinator restart

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="bench/evaluation/E4-dark.png">
  <img alt="E4: job time with and without a coordinator restart, and tasks completed over time across the restart" src="bench/evaluation/E4.png">
</picture>

### E2 to E4 together: what each fault costs

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="bench/evaluation/faults-dark.png">
  <img alt="Fault tolerance: the job time added by a straggler with backups on and off, a worker killed at 25%, 50% and 75% of calibration time, and a coordinator restart; every run's output matched an undisturbed run's" src="bench/evaluation/faults.png">
</picture>

### E5: an interpreted job file

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="bench/evaluation/E5-dark.png">
  <img alt="E5: job time and map-phase time for word count compiled, as a job file using the compiled helpers, and as a job file with its own word test" src="bench/evaluation/E5.png">
</picture>

### E6: the combiner on real text

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="bench/evaluation/E6-dark.png">
  <img alt="E6: bytes shuffled (log scale) and job time with the combiner on and off, one row each for crawled English, crawled pages in every language, and the book, each pair joined by a line labeled with the saving" src="bench/evaluation/E6.png">
</picture>

### E7: the paper's backups against LATE

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="bench/evaluation/E7-dark.png">
  <img alt="E7: job time of a sort on four workers of mixed speeds with no backups, the paper's backup rule and LATE, each median on a bar spanning its runs" src="bench/evaluation/E7.png">
</picture>

## How a job runs

```text
                 mr submit
                     │  SubmitJob
                     ▼
              ┌─────────────┐   heartbeats, RequestTask, ReportTask
              │ coordinator │◄─────────────────────────────┐
              └─────────────┘                              │
      task table · worker registry · write-ahead log       │
      status page · /metrics                               │
                     │ tasks, handed out on request        │
        ┌────────────┼────────────┐                        │
        ▼            ▼            ▼                        │
    ┌────────┐   ┌────────┐   ┌────────┐                   │
    │ worker │   │ worker │   │ worker │ ──────────────────┘
    └────────┘   └────────┘   └────────┘
     map task: read a split, map, combine, sort, spill one
               sorted file for each reduce task
        ▲   FetchPartition: reduce tasks pull map output
        └────────────────────────────────────────────┐
     reduce task: fetch, merge, group, reduce, write part-r-NNNNN
```

The coordinator splits the input and hands tasks to workers that ask for
them; map output stays on the worker that made it, and reducers fetch it
from there. With `-data-dir` (as the Compose cluster sets it) every decision
is logged before the reply, so a restarted coordinator resumes its jobs.
[Design](design.md) follows one job end to end.

## The `mr` command

```text
mr run -local [-python path] [job flags] <program | job.go | job.py> <output-dir> <inputs>
mr submit [-coordinator addr] [-max-skipped N] [-priority N] [-shuffle worker|storage] [-wait] [job flags] <program | job.go | job.py> <output-dir> <inputs>
mr status [-coordinator addr] <job-id>
mr cancel [-coordinator addr] <job-id>
mr logs [-coordinator addr] <job-id>
mr list [-coordinator addr]
mr upload <local files, dirs or globs...> </data/dir>
mr cat </data/output-dir>
```

| Flag | Meaning |
| --- | --- |
| `-m M` | The number of map tasks to ask for. The input is cut into M splits by size, but each non-empty file gets at least one (more files than M means one task per file), and a file too small to split that finely gets fewer; `mr submit` prints the resulting count. Default: one per 64 MiB |
| `-r R` | Number of reduce tasks and output files. Default: 2 per worker |
| `-wait` | Wait for the job and print its status and counters |
| `-shuffle storage` | Keep map output with the job's output instead of on the worker that made it, so a lost worker costs no finished map task ([ADR 0026](docs/design/0026-durable-shuffle.md)). Default: `worker` |
| `-priority N` | Jobs with a higher priority get workers first; those with the same one share them equally ([ADR 0030](docs/design/0030-job-service.md)). Default: 0 |
| `-udf go\|python` | The job file's language, if its name does not end in `.go` or `.py` |
| `-python PATH` | The Python that `mr run -local` runs a Python job file with. It needs the `mapreduce_reloaded` package, as the one `make venv` creates in `python/.venv` has. Default: `python3` |
| `-combiner=false` | Do not run the job's `Combine` |
| `-param name=value` | A parameter for the job's code; repeatable |

`mr list` prints one line per job the coordinator still knows,
`mr cancel` stops a running one, and `mr logs` prints the errors of a job's
attempts and the last lines its code logged. The coordinator also takes jobs
over HTTP ([job service](docs/explainers/27-job-service.md)).

Inputs are files or quoted globs, or `s3://` URIs on a cluster with an
object store. `-input-format text|kv`, `-output-format text|kv` and
`-intermediate-codec`/`-output-codec none|zstd|snappy` choose formats and
compression. `mr upload` and `mr cat` resolve `/data/...` to `$MR_DATA_DIR`
(default `./data`). A job file is one Go file, `package job`, with `Map` and
`Reduce` functions, which can import only the standard library and
`mapreduce/api`; or one Python file that defines a `Program` named `program`.
[`examples/wordcount.go`](examples/wordcount.go) and
[`examples/wordcount.py`](examples/wordcount.py) are complete ones. Python
files need workers that have Python: under Compose, add
[`python-udf.yaml`](deploy/compose/python-udf.yaml) or
[`python-workers.yaml`](deploy/compose/python-workers.yaml)
([interoperability](docs/interop.md)).

## Example programs

| Program | Paper | Input | Output |
| --- | --- | --- | --- |
| `wordcount` | §2 | Any text | Each word and its count |
| `grep` | §2.3 | Any text; `-param pattern=STRING` | Each line that contains the string |
| `invertedindex` | §2.3 | Any text | Each word and the files it occurs in |
| `urlfreq` | §2.3 | A web log in the Common Log Format | Each URL and its request count |
| `reverselinks` | §2.3 | `source<TAB>target` links | Each target and the pages that link to it |
| `termvector` | §2.3 | `url<TAB>text` documents; `-param min=N` | Each host and its term vector |
| `distsort` | §5.3 | Any text | All lines in byte order, across all output files |

## Benchmarks

`make bench SCENARIO=grep` (also `sort`, `zipf` and `book`, which needs `scripts/fetch-data.sh warpeace` first) runs one of the paper's
benchmarks and writes the input, shuffle and output rates over time, the
counters and the machine to `bench/results/`. `make bench-codecs` compares
the compression codecs; `make soak` runs 1 GiB with the combiner off on two
workers limited to 256 MB, which must finish with no OOM kill; `make perf`
compares the Go benchmarks with the baseline. See
[`bench/README.md`](bench/README.md).

## Local mode

Local mode runs every task in one process (§4.7); it is the oracle that
cluster runs are checked against.

```sh
cd go
go run ./cmd/mr run -local -m 3 -r 4 ../examples/wordcount.go /tmp/wc '../testdata/corpus/*.txt'
head -3 /tmp/wc/part-r-00000

cd ../python
python3 -m venv .venv && . .venv/bin/activate   # Ubuntu's Python refuses pip outside a venv
pip install -e .
python3 -m mapreduce_reloaded run --local -m 3 -r 4 wordcount /tmp/wc-py '../testdata/corpus/*.txt'
diff -r /tmp/wc /tmp/wc-py && echo identical
```

## Repository layout

```text
proto/     gRPC/protobuf contract shared by Go and Python
go/        Go implementation: coordinator, worker, mr, example programs
python/    Python reference implementation: API, file format, local mode, coordinator, worker
deploy/    Dockerfile, Compose cluster, Prometheus and Grafana
bench/     data generators, benchmark harness and the evaluation
scripts/   code generation, the end-to-end test, test-data generators
testdata/  test corpus, golden files and format vectors
docs/      design, roadmap, paper mapping, file format, ADRs, explainers
```

## Development

```sh
make venv                      # python/.venv with the package and dev tools; make uses it automatically
make tools                     # pinned code generators into .tools/bin
make hooks                     # once per clone: run `make check` before every push
make check                     # all linters and tests (the quality gate)
make fmt                       # auto-format both languages
make proto                     # regenerate code after editing proto/
```

`make check` checks the generated code, runs the linters and every test,
including a short chaos run that kills workers and restarts the coordinator.
CI runs the same targets in six jobs (`proto`, `go`, `python-3.11`,
`python-3.13`, `lint`, `mapping-coverage`); work reaches `main` only through pull requests. See
[CI](docs/ci.md) and [ADR 0014](docs/design/0014-ci-on-pull-requests.md).
`make` runs Python from `python/.venv` when `make venv` has created it, and as
`python3` otherwise; pass `PYTHON=...` to use another interpreter.

## Documentation

[`docs/README.md`](docs/README.md) is the index. The short list:

- [Reviewing the code](docs/reviewing.md): where to start, where each part
  lives, and how to check each claim.
- [Final report](docs/report.md): what was built, the comparison with the
  paper, the demo and what was learned.
- [Design](design.md) and the [design records](docs/design/): how it works
  and why.
- [Paper mapping](docs/paper-mapping.md): every paper feature, where it is
  and how it is tested.
- [Evaluation](docs/evaluation.md) and [bench/README.md](bench/README.md#evaluation-e0e7):
  the results against the paper's §5.
- [Runbook](docs/runbook.md) and [demo](docs/demo.md): from SSH to a demo.
- [`examples/demo.ipynb`](examples/demo.ipynb): the demo in Jupyter.
- [`examples/features.ipynb`](examples/features.ipynb): a tour of the
  features on one machine, with no cluster.
- [Changelog](CHANGELOG.md): every release and what changed in it.
- [Security policy](SECURITY.md): the trust model and how to report a
  vulnerability.

## License

[MIT](LICENSE). The texts in [`testdata/corpus/`](testdata/corpus/README.md)
are public-domain works in the United States, and the datasets that `scripts/` fetches keep their
own terms ([data sources](docs/data.md#sources-and-terms)).
