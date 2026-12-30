# Changelog
<!-- pyml disable md024 -->

Every notable change to MapReduce-Reloaded, newest first. The format follows
[Keep a Changelog 1.1.0](https://keepachangelog.com/en/1.1.0/), and versions
follow [Semantic Versioning 2.0.0](https://semver.org/spec/v2.0.0.html).
Numbers like (#227) are the pull requests that made each change.

While the version is 0.y.z, the minor version goes up for any release that
adds or changes behavior, and the patch version for a release that only
fixes bugs or changes docs. AGENTS.md says how to add an entry and how to
cut a release.

## [Unreleased]

### Added

- Job files: a job can be one Python file, `mr submit my_job.py OUT IN`, as well
  as one Go file. Go workers started with `-python PATH` run Python files and
  Python workers started with `-mr PATH` run Go ones, in a process beside the
  worker, with the same output, counters and bad-record skipping.
  `examples/wordcount.py` is one, and `mr run -local` takes them too (ADR 0029)
  (#381).
- Deploy: `deploy/compose/python-udf.yaml` runs the four Go workers in an image
  with Python, so that they run Python job files (#381).
- Tests: `make py-e2e` runs job files in both languages on every mix of
  coordinators and workers (`docs/interop.md`) (#381).
- Coordinators: several jobs run at once. A free worker goes to the job with the
  highest `mr submit -priority N`, and jobs of the same priority share the
  workers equally, or take turns if there are more jobs than workers (ADR
  0030) (#380).
- Coordinators: with `-api`, a job API over HTTP beside the status page, to
  submit, list, inspect and cancel jobs and read their attempts' errors and
  logs. `proto/openapi.json` describes it. It has no authentication, so it is
  off by default; `deploy/compose/compose.yaml` turns it on, on `127.0.0.1` only
  (ADR 0030, `docs/explainers/27-job-service.md`) (#380).
- Python client: `mapreduce_reloaded.client.Client` submits a program or a job
  file over that API, waits for it, lists and cancels jobs (#380).
- Client: `mr logs JOB` prints the errors of a job's last 512 task attempts and
  the last 4 KiB that the code of each logged, as far as the coordinator has
  heard them since it started. It keeps up to 256 KiB of logs for a job, the
  newest ones (#380).
- Tests: `make py-e2e` runs two jobs at once, and replaces a coordinator by the
  other language's with two jobs running (`docs/interop.md`) (#380).
- Python worker: `python -m mapreduce_reloaded.worker` runs map and reduce
  tasks for either coordinator, with the flags, metrics and file layout of the
  Go worker. It runs the example programs over local files, one task at a time;
  `s3://` files still need Go workers (ADR 0027,
  `docs/explainers/26-python-worker.md`) (#379).
- Coordinators: a worker says which programs, job files, codecs and storage it
  can use, and gets only tasks it can run. A job that no worker can run waits,
  and the coordinator logs what is missing. Older workers, which say nothing,
  are offered every job (ADR 0027) (#379).
- Client: `mr submit -shuffle storage` keeps a job's map output with its
  output, in the shared directory or S3, so that losing a worker costs no
  finished map task. The default is still the paper's design. Both coordinators
  and both workers support it, though Python ones on local files only (ADR
  0026) (#379).
- Client: `mr cancel JOB` stops the running job, and `mr list` prints every job
  the coordinator remembers. Cancelled jobs show as `CANCELLED` in `mr status`
  and on the status page, and stay cancelled after a coordinator restart (ADR
  0028) (#379).
- Tests: `make py-e2e` also runs clusters of each coordinator with Go, Python
  and mixed workers, and compares their output with local mode's. It loses a
  worker of either kind, and replaces a coordinator mid-job with the other
  language's on the same log (`docs/interop.md`) (#379).
- Deploy: `deploy/compose/python-workers.yaml` runs two Go and two Python
  workers in place of four Go ones, with the image
  `deploy/docker/python-worker.Dockerfile` (#379).
- Python local mode: `--intermediate-codec` and `--output-codec` choose `none`,
  `zstd` or `snappy` (#379).
- Python coordinator: `-log-level debug|info|warn|error`, as the Go one has
  (#379).
- Agent tooling: a `run-mapreduce-reloaded` skill in `.claude/skills/`. Its
  `drive.sh` starts and stops the Compose cluster, runs a word count,
  writes a Zipf input, prints the status page as text, and kills a worker
  or restarts the coordinator mid-job, comparing the disturbed run's
  output with an undisturbed one. It refuses to start, disturb or tear
  down while a bench script runs or another clone started the cluster,
  since every clone on a host shares the Compose project and its volumes.
  `SKILL.md` records the times and gotchas found on the course VM (#375).
- Notebook: `examples/features.ipynb` tours the system's features on one
  machine, as a companion to the demo: word count in two functions, output
  independent of M, partitioning, the combiner, counters, parameters and
  side outputs, all seven example programs against their golden output,
  the MRKV codecs and checksums, the external sort, the write-ahead log's
  recovery, and Go and Python agreeing byte for byte, with a scorecard. It
  needs no cluster, writes only to a temporary directory, and is committed
  with a full run's outputs. `python/tests/test_features_notebook.py`
  checks its layout and outputs and runs its cells (#374).
- Docs: `docs/report.md` shows the evaluation's eleven figures (E0 to E7,
  the fault summary, and the archived grep and sort rate plots), each
  captioned with its finding and in both color schemes, and cites its
  sources: a numbered References section lists the MapReduce and LATE
  papers, the tools the system builds on (Yaegi, gRPC, Protocol Buffers,
  zstd, Snappy, Prometheus) and the four real datasets, cited in the
  text. Its demo section describes the notebook's story, scorecard and
  figures (#374).
- Notebook: `examples/demo.ipynb` tells its story as it runs, for a
  presenter to talk through. An opening says what the demo sets out to
  show, text before each section's code (§1 to §14) says what the cell
  does, what to point at in its output and how it leads to the next, with
  the numbers a fresh cluster gives, and a closing sums up what held.
  `python/tests/test_notebook.py` checks that every section keeps its
  text (#374).
- Notebook: `examples/demo.ipynb` is laid out for presenting. Its figures
  are numbered and captioned (Figures 1 and 2 drawn live in §6 and §8, the
  evaluation's from Figure 3) and drawn at high resolution; results show as
  tables and one-line summaries instead of raw Python values; each section
  opens after a rule; and a scorecard after §14 lists every claim the run
  checked, marking a fault section switched off as skipped rather than
  held (#374).
- Notebook: section 2 of `examples/demo.ipynb` renders a link that opens
  the coordinator's status page in a browser beside the demo, so the
  workers' heartbeats, running tasks and every job's progress bars can be
  watched while the sections run; the page refreshes itself every few
  seconds (#372).
- CI: the `go` and `python` jobs store JUnit test results (`gotestsum` for
  Go, `pytest --junitxml` for Python, enabled by `JUNIT_DIR` in the
  `Makefile`, one report per test pass) with `store_test_results`, in the
  go job's narrow mode too, so CircleCI shows each test, its time and its
  failures, and keep them as artifacts; `docs/ci.md` lists the reports
  (#314).
- Agent tooling: a `drawing-figures` skill in `.claude/skills/`, for any
  new or redrawn figure. It gives the project's values for the `dataviz`
  method (themes, series slots and the fourth slot's limits, type sizes,
  file names) and the mistakes made drawing figures here. Its
  `figkit.py` loads the evaluation figures' style from
  `bench/plot-experiments.py` without redrawing anything, and refuses to
  save a figure whose labels overlap, cover a marker or run off the image.
  Drawn through it, the published figures are pixel for pixel the same,
  and none is refused (#364).
- Demo: `make demo-check` (`scripts/demo-check.py`) checks the running
  cluster against what `docs/demo.md` needs, one `OK`, `WARN` or `FAIL`
  line each: four running workers at one CPU and 768 MB, the coordinator
  at 256 MB with its write-ahead log, every worker heartbeating on the
  status page, 6 GB free both in the repository and in Docker's data
  directory, `bin/mr`, and the uploaded and sort inputs. Each `FAIL`
  says what to run (#359).
- Tests: `TestWorkerKilled` (`go/internal/e2e`) also checks what a worker
  killed with SIGKILL leaves behind: its work directory stays until the
  next worker starts there, which removes it and keeps the directories of
  the workers still running (#358).
- Tests: `TestCompressedBlockShapes` (`go/internal/formats/kv`) and
  `python/tests/test_kv_block_shapes.py` read the same hand-written
  compressed MRKV blocks: Snappy copies with a 1-, 2- and 4-byte offset and
  zstd run-length and raw blocks must read back, and their damaged forms
  must be refused as `bad_block`, in both languages (#358).
- CI: two more narrow parts of the `go` job (ADR 0025). A PR whose Go-side
  files are only `README.md` or `docs/paper-mapping.md` runs
  `make go-python-test` (`run-go-docs`), and one whose files are only shell
  scripts or `.githooks/` runs `make sh-lint` (`run-sh-lint`), instead of
  the whole Go suite. Guard tests in `go/internal/papermap/cimodes_test.go`
  fail if another Go test starts to read those files (#358).
- Lint: the documentation tests moved from `python/tests` to `docs/tests`
  and run in the lint job with `make docs-test` (also part of `make lint`
  and `make check`), so a guide-only PR no longer runs the Python jobs (#358).
- Docs tests: `docs/tests/test_references.py` fails when a guide names, in
  code, a `make` target the Makefile lacks, a repository path that is
  neither tracked nor git-ignored output, or an ADR that does not exist; when
  an ADR's title lacks its number or a status, or `docs/README.md` does not
  index it; when `scripts/README.md` misses a script; and when a skill's
  `name` differs from its directory or AGENTS.md misses its script. It found
  and this PR fixes two stale `bench/evaluation/` paths in
  `docs/evaluation.md`, an unlisted `scripts/golangci-lint.sh` and an
  un-ignored `bench/plots/` (#358).
- Docs tests: `test_changelog.py` moved to `docs/tests` and also checks that
  every entry ends with its PR number, or with its commit when it reached
  `main` without a PR; four entries that lacked one now cite it. A PR's own
  CHANGELOG bullet no longer runs the Python jobs (#358).

- Status page (Go and Python): each job card shows a task timeline, one
  row for each of the job's latest 512 attempts the coordinator saw, to
  scale over the job's run, with a bar for map (blue) and reduce (purple),
  a red outline for attempts that failed or whose worker was lost and an
  outline for the ones still running; `/status.json` carries the same data
  as each job's `attempts`, with each attempt's `outcome` (`completed`,
  `failed`, `superseded` when another attempt of its task won, `lost` when
  its worker was declared lost, or null while it runs) and a null
  `started` when its start is unknown. Each row says in words whether the
  attempt was a backup and how it ended, or that it is running or was
  abandoned when its job ended, and open timelines and keyboard focus
  survive the page's refreshes. Attempts with no known start time are left
  out of the drawing rather than placed at a guess. The history lives in
  memory: a coordinator restart does not rebuild it from the write-ahead
  log (#332).
- Bench: `make figures-check` (`scripts/check-figures.py`) checks the
  evaluation archives against their `SHA256SUMS`, unpacks only the archives
  it lists, redraws every figure in `bench/evaluation/` from them in a
  temporary directory, and compares each
  with the committed PNG pixel by pixel. It needs matplotlib, so it runs on
  the experiment VM with `PLOT_PYTHON`, not in `make check` (#357).
- Lint: `make md-lint` runs `scripts/check-dark-charts.py`, which fails if
  a Markdown page shows a bench chart without its dark variant. It runs in
  the lint job, not the Python tests, so a Markdown-only change still runs
  only the lint job (#349).
- Bench figures: E7 (`E7.png` and `E7-dark.png`): job time on workers of
  mixed speeds with no backups, the paper's backup rule and LATE, each
  run's ring beside its median, the backups each rule launched and won, and
  the time each saves in the title (#343, #349).
- Agent tooling: four skills in `.claude/skills/`, listed in AGENTS.md:
  `saving-ci-credits` (`preflight.sh` checks identity, CHANGELOG and
  `[skip ci]` before a push), `interpreting-bench-results` (`summarize.py`
  reports medians, ranges, slow and invalid runs, and overlaps),
  `analyzing-bench-results` (`compare.py` compares a run with a published
  one) and `checking-campaign-status` (`status.sh` snapshots a running
  campaign) (`eb83a5b`, pushed to `main` without a PR).
- Bench: E0 starts every run with only its own program's input in the page
  cache. Before each warm-up and measured run, `bench/experiments.sh` drops
  every other input in the output volume, the other two E0 inputs and any
  word count inputs E1 and E6 left, with the new `bench/drop-cache.py`
  (`posix_fadvise`, run in a container, no root needed) and reads the
  run's own input. `E0_ISOLATE=0` restores the old order. In the reruns at
  `8f0ddb9`, E0's sort runs read 0.75–1.84 GiB (803–1,971 MB) from disk,
  machine-wide, against about 0.1 GiB for the same job in E2–E4 (#347,
  #349).
- Bench: `bench/evaluation/faults.png` (and `-dark`), the job time each
  disturbance in E2, E3 and E4 added, on one axis; its title says every
  disturbed run gave an undisturbed run's output only when every one was
  valid. The README's results lead with it (#342).
- Notebook: `examples/demo.ipynb` shows the combiner (the same output with
  `-combiner=false`, and the bytes shuffled), the 1 GiB sort surviving a
  coordinator restart with output identical to the worker-kill run, and the
  evaluation figures (#342).
- Docs: `docs/reviewing.md`, a reviewer's path through the code: a reading
  order, where each part lives, how to check each claim, and the known
  limits (#342).
- Docs/scripts: `scripts/capture-status-gifs.py` regenerates the README
  status-page GIFs from one real job's whole run, in the page's dark and
  light variants, with a provenance sidecar (commit, machine, job, input,
  timings) and honest time-lapse support for minutes-long jobs (#279).
- Status page (Go and Python): `/status.json` serves the status as data,
  and the page updates itself every two seconds from an inline script, with
  a pause button and a notice when the coordinator stops answering. Without
  scripts it still reloads with `<noscript>`. ADR 0022 records the change
  (#312).
- Status page (Go and Python): job cards link to themselves (`#job-<id>`),
  show host- and zone-local map counts, and the workers table shows zone,
  slots in use and heartbeat age. Badges carry a symbol as well as a color,
  the tables scroll on narrow screens, and tests check that both pages share
  one stylesheet, load nothing external, and keep text at WCAG AA contrast
  (#311).
- Python and Go coordinators: LATE speculation (Zaharia et al., ADR 0019) as
  an alternative to the paper's backups, selected with `-speculation=late`
  on the Go coordinator; the Python coordinator reports task progress in
  heartbeats (#284).
- Job and task event logging in the coordinator and worker, with a
  `-log-level` flag (#302).
- Bench: `bench/experiments.sh` saves the cluster's logs, one file per
  setting, program and run, as `bench/results/EXPERIMENT/logs-SETTING-PROGRAM-N.log`,
  and a registration timeout saves `logs-registration-timeout.log` (#301).
- Bench: `bench/run.sh` saves what the coordinator and workers logged during
  the run as `cluster.log` in its results directory (#301).
- The demo notebook, `examples/demo.ipynb`, and a test that every cell
  compiles (#252); the five-minute demo script and README badges (#255).
- The soak run, `make soak`: 1 GiB with the combiner off at a 256 MB worker
  limit, with a bounded heap (#251).
- Python coordinator tests for backups, bad-record skipping and counters
  (#256); e2e checks of the image and the job label (#249), and of
  `e2e.sh` with fakes and the local-mode quick start (#250).
- Regression tests for documentation claims and guide navigation (#283).
- The MIT license and a security policy, `SECURITY.md` (#291).
- Docs: the language-choice report and the Docker topology guide (#290); the
  Python coordinator explainer and the VM specification's source (#289); the
  status page during a chaos run (#258); test helper docs (#264).
- AGENTS.md, imported by CLAUDE.md: rules for coding agents on one CI run
  per PR (#296), commits as the owner only (#297) and when to open a PR
  (#298).
- `CHANGELOG.md`, backfilled for v0.1.0 to v0.3.0, with the workflow for
  adding entries and cutting releases in AGENTS.md and a layout test,
  `python/tests/test_changelog.py` (#305).

### Changed

- Coordinators: a submission while another job runs is accepted. It is refused
  only if both jobs write to the same output directory, and a job is `PENDING`
  until its first task starts. An older coordinator cannot read the log once
  this one has accepted a job: to go back, start it with an empty `-data-dir`
  (ADR 0030) (#380).
- Coordinators: an output inside a `_temporary` directory is refused, because
  the job that writes above it deletes that directory when it ends (#380).
- Coordinators: a job ends with its last reduce task. It used to wait as well
  for map tasks that a lost worker had sent back, whose output nothing needed.
  Jobs in a log written before this change are replayed by the old rule (ADR
  0026) (#379).
- Client: `mr status` and `mr submit -wait` print why a job failed (#379).
- Notebook: §1 of `examples/demo.ipynb` stops only on a bare copy. A copy
  it cannot confirm is a clone of `main` current with GitHub's (a zip
  download, no `git`, another branch, no network, or a clone behind) now prints a
  warning and runs, and "How to open this notebook" works from any clone,
  not only the course VM's `~/mr-checkout` (#378).
- Tooling: editors show the same lint warnings the build does, and none
  today. A new `.markdownlint.jsonc` mirrors `.pymarkdown.json` for
  markdownlint (as VS Code's extension runs it), lets `CHANGELOG.md` repeat
  its release headings, and sets tables to the compact style, one space
  inside each pipe; every table in the docs now uses it, and
  `docs/tests/test_markdown_tables.py` keeps it so. The pull request
  templates may start at a second-level heading. Every `subprocess.run`
  call in the Python code, scripts and tests now says `check=False` or
  `check=True`, and ruff checks this (PLW1510) in `make py-lint` (#374).
- Docs: `AGENTS.md` has a Branches section that agents follow along with
  the repository's GitHub settings: one branch per PR, a merged PR's branch
  deleted (GitHub's "Automatically delete head branches"), empty branches
  deleted, and a branch with unmerged work or an open PR kept. Commit
  messages, PR descriptions and comments carry no session links or
  attribution footers. `CLAUDE.md`'s summary says the same (#374).
- Compose: each checkout has its own output volume,
  `mapreduce_output_<directory>_<hash>`, instead of one named after the
  project. Every checkout on a machine shares the project `mapreduce`, so
  each one's `make cluster-up` mounted the same `mapreduce_output` volume,
  replaying another checkout's write-ahead log, and `make cluster-down` in
  any of them deleted it. `scripts/output-volume.sh` derives the name and
  writes it to `deploy/compose/.env`, which every `docker compose` command
  on `deploy/compose/compose.yaml` reads; the Makefile, bench scripts and
  `scripts/{chaos,e2e,soak}.sh` run it. Compose stops if the name is unset
  rather than share a volume. Containers are still shared, so one
  checkout's cluster runs at a time, and the old `mapreduce_output` is left
  for its owner to remove (`docs/docker-topology.md`). `make cluster-down`
  now keeps the volumes, so the write-ahead log and the demo's and
  experiments' data survive a shutdown; the new `make cluster-clean` also
  deletes them, as `cluster-down` used to (#365).
- Notebook: `examples/demo.ipynb` explains more as it runs, for the demo.
  The introduction sketches how the client, coordinator and workers fit
  together. Section 2 lists the workers as the coordinator sees them, with
  their containers and last heartbeats. Section 10 checks that the worker
  the coordinator lost is the one it killed, and says what was rerun.
  Section 12 tabulates every job the run submitted, and section 14 heads
  each evaluation figure with its finding from the README. A new section
  15 says what to run when a cell fails. Every cell now has the `id`
  nbformat 4.5 requires (#363).
- Docs: `testdata/corpus/README.md` gives each book's bytes, words and
  distinct words, explains what `expected/` holds (the word rule, which
  part each word goes to, and why part 0 has the most occurrences), and
  lists every test checked against it. A new test,
  `python/tests/test_corpus_readme.py`, recomputes each number on the page
  from the files (#363).
- Bench: `bench/evaluation/` now holds only the current results, the rerun
  of 11 November 2026 at `8f0ddb9` (E0 at `3a907de`): `E0/` to `E7/` and
  `E2-pairs/` with each experiment's CSVs, `raw/` with the archives the
  figures are drawn from, `logs/` with the harness logs, and a new
  `README.md` listing each experiment's data, run count and figure. The
  rerun's isolated E0 is now `E0/`. Everything older moved to
  `bench/evaluation/archive/`, labeled by commit and date: the results
  published before the rerun, the rerun's first E0
  (`archive/8f0ddb9-E0-first/`) and the single grep and sort runs of
  28 October (`archive/paper-2707160/`, formerly `paper/`).
  `scripts/check-figures.py` reads `bench/evaluation/raw` by default, and
  every figure redraws unchanged from it (#361).
- Docs: the evaluation figures run E0 to E7 on every page, with the E2–E4
  fault recap after E4. `README.md`'s Results table links each row to its
  figure and now shows E2, E3 and E4 too; `bench/README.md` cites the A/B
  in `bench/evaluation/ab/`; `docs/report.md` lists E0 to E7 in order and
  labels its grep and sort rows, and `docs/evaluation.md` its rates plots,
  as archived runs at `2707160`; `examples/demo.ipynb` shows every figure
  in that order (#361).
- Docs: `README.md`'s local mode creates `python/.venv` before
  `pip install -e .`, which the course VM's Ubuntu Python refuses outside a
  virtual environment (#361).
- Bench figures: clarify the speed-up ranges, elapsed-time savings and
  example traces in `bench/evaluation/`; E3 labels kill times against
  calibration, and E4 no longer places a restart on an unaligned clock
  (#360).

- CI: `go/internal/e2e` writes the 48 MB input of its kill and restart
  tests once, with `strconv`, instead of once per test with `fmt`; the bytes
  are the same. Under the race detector on two CPUs the package takes about
  29 s instead of 55 s, on the `go` job's slowest node (#358).
- CI: `make py-test` measures coverage through `sys.monitoring`
  (`COVERAGE_CORE=sysmon`) on Python 3.12 and later, which records the same
  lines; the Python tests take about 36 s instead of 51 s on one CPU.
  On Python 3.11 `COVERAGE_CORE` stays unset, so coverage still picks its
  own tracer, and a `COVERAGE_CORE` already set wins. The `dev` extra now needs `coverage` 7.4 or later, the first with
  `sys.monitoring` support (#358).
- Go coverage: `go/cover-floors.txt` raises the floor of the 14 packages
  that had risen two points or more over it, to one point under the
  coverage measured on 2026-11-12, for example `cmd/coordinator` from 85 to
  90 and `internal/split` from 87 to 93 (#358).
- Tests: `TestSortMemoryBounded` and `TestReduceMemoryBounded` skip under
  the race detector and run in the coverage pass; they measure one
  goroutine's heap, and under `-race` took ten times as long. The race node
  of the `go` job takes about 140 s instead of 190 s on two CPUs (#358).

- Bench figures: every figure in `bench/evaluation/` is redrawn for
  reading at a glance. Each has a bold title stating its finding, a
  subtitle with the setup, a rule, then its legend; panel titles name what
  they measure and whether lower or higher is better. Blue is the system
  as it ships or undisturbed, orange the changed or disturbed setting.
  E1, E6 and E2 to E4 compare two medians per row as dumbbells labeled with
  the saving or the time added, or "no clear difference" when the run
  ranges overlap, and nudge two dots apart vertically when their medians
  are too close to show both. E2 and E4 pair that with tasks finished over
  time, and E3 with the cluster's data rate, the lost worker shaded. E5 is
  one bar per setting, labeled with how many times slower than compiled
  it is and its map phase. The faults summary heads each experiment's
  group of bars. E0 draws whiskers right of each dot and none at the
  one-worker baseline. No figure marks single runs any more, and none
  draws a whisker too short to see: E0 and E5 say so in their subtitles.
  The titles also give the range of job time added and say outputs were
  unchanged (faults), that E3 and E4 time from when `mr submit` returned,
  and that E7's backup counts are medians. E1 and E6's titles claim a
  saving only when no pair's run ranges overlap (#357).
- Bench figures: every figure, including the paper's rate plots in
  `bench/evaluation/paper/`, is set in Atkinson Hyperlegible, shipped in
  `bench/fonts/` under the SIL Open Font License in place of Inter. The
  rate plots' titles, and those `bench/run.sh` draws, no longer name the
  commit, which `result.json` records (#357).
- Agent tooling: the `interpreting-bench-results` skill states which
  experiments report wall time, which commit the reported E0 ran at, how
  each experiment orders its runs, and that `valid` is the only record of
  an output check; its `summarize.py` also flags a group whose bytes
  shuffled differ between runs and a setting with fewer valid runs than the
  rest, and reports `wall_seconds` for E3 and E4 in its medians, ranges,
  slow runs and overlaps. `analyzing-bench-results` documents `make figures-check`;
  `saving-ci-credits` describes the three-node `go` job and cold cache runs,
  and its `preflight.sh` names the PR's likely number so the CHANGELOG can
  cite it before the PR opens, as `AGENTS.md` now allows. `scripts/README.md`
  lists `check-dark-charts.py`, `check-figures.py`, `ci-go-job.sh` and
  `install-tool.sh`. `preflight.sh` counts discussions, which share the
  number sequence, when it predicts the PR's number, and gives no prediction
  when a lookup fails (#357).
- CI: the `go` job runs on three nodes at once (`parallelism: 3`), still
  one `go` check: `scripts/ci-go-job.sh` gives the race tests, the coverage
  tests, and sh-lint, go-lint and py-e2e a node each, the same make targets
  as before (`make go-test` is now `go-test-race` then `go-test-cover`).
  `make tools` keeps a cached generator that `scripts/install-tool.sh`
  finds was built from its pin, so `proto` no longer rebuilds buf on every
  run. The full pipeline should drop from about 400 s to about 220 s with
  no check removed; see docs/ci.md, Pipeline time, and ADR 0024 (#354).
- Bench: E7 records its workers' CPU limits in `cpus.txt`, which
  `bench/plot-experiments.py` names in the E7 subtitle; `DROP_CACHES=1`
  turns E0's input isolation off by default, and E0 refuses an explicit
  `E0_ISOLATE=1` with it, which the cache drop would undo;
  `bench/drop-cache.py` flushes each input before dropping it. The
  QUALITY tables label their columns `bk med` and `won sum` (#349).
- Bench: E3 (`bench/experiments.sh E3`) takes its kill times from
  `E3_CALIBRATE` runs (default 3) of a separate `calibrate` setting, which
  the figures leave out, then runs `normal`, `kill-25`, `kill-50` and
  `kill-75` in turn within each repeat, reversed on even repeats, as E2 and
  E7 do. Before, it ran each setting as a block, so drift in the machine
  could fall on one setting (#282, #348).
- Bench: E4 (`bench/experiments.sh E4`) does the same: `E4_CALIBRATE`
  runs (default 3) of a `calibrate` setting set the restart time, then
  `normal` and `restart` take turns. Every E4 run now starts with a fresh
  write-ahead log, so each restart replays only its own job instead of
  every job before it. Its restart cost is therefore a new measurement, not
  comparable with the published 1.6 s, which replayed three to five earlier
  jobs (#282, #348).
- Bench: E0 (`bench/experiments.sh E0`) first runs each program
  `E0_WARMUP` times (default 1) as a `warmup` setting, which the E0 figure
  leaves out, so no measured run is the first to read its input. Then all
  nine program and worker-count settings take turns within each repeat,
  reversed on even repeats; before, each ran as a block (#282, #348).
- Bench figures: E0 draws a run as a cross instead of a ring when the
  machine read at least a quarter of the input more from disk during it
  than during the median run of its program and worker count. The caption
  states only that measurement, not a cause: the counter in `cache.jsonl`
  counts the whole machine's reads, and sort's re-reads under the worker
  memory limit are one cause besides a cold input (#347, #349).
- Bench figures: one look across all of them. The fault-tolerance summary
  (`faults.png`) groups its bars by experiment, as each has its own
  undisturbed baseline, gives each bar its range, and colors backups on
  and off as E2 does instead of hatching. E0's legend is a row above the
  plot; E0, E1 and E6 draw each run's ring beside its median instead of
  behind it; E1 and E6's log axes drop their minor ticks. E2's job-time
  bars set the no-straggler runs apart with a gap instead of hatching, bars
  are thinner, text is at least 9 points and figures at most 10 inches wide
  so they stay legible scaled into a page, and the fault summary says which
  clock each experiment uses. Every figure is set in Inter, shipped in
  `bench/fonts/` under the SIL Open Font License, so they look the same
  whichever machine draws them (#349).
- Docs: every result in `README.md`, `bench/README.md` (now "Evaluation
  (E0–E7)"), `docs/evaluation.md`, `docs/report.md`, `docs/demo.md`,
  `design.md`, `docs/language-choice.md`, `docs/reviewing.md` and the demo
  notebook comes from the rerun at `8f0ddb9`: five runs per setting, taken
  in turn. E7's results replace "not yet run", the README and notebook show
  the E5 and E7 figures, and `docs/evaluation.md` records the isolated E0
  rerun and the worker memory limit's share of sort's disk reads (#343,
  #344, #346, #347, #349).
- Bench results: every figure in `bench/evaluation/` is drawn from the
  rerun at `8f0ddb9` in `bench/evaluation/rerun-8f0ddb9/`: E0–E7 at one
  commit, five interleaved repeats each, with their archives and harness
  logs. E0 comes from `E0-isolated/`, rerun so each program runs with only
  its own input in the page cache; `bench/plot-experiments.py` reads it in
  place of the first E0, which a `NOTE.md` marks superseded. The E0–E6
  results published before move to
  `bench/evaluation/superseded/before-8f0ddb9/` (#344, #347, #349).
- Bench figures: `bench/plot-rates.py OUT.png` also writes `OUT-dark.png`,
  and `docs/evaluation.md` shows the dark variant of the grep and sort rate
  plots and of E3. A test checks that every chart a page shows has a dark
  variant (#349).
- Bench figures: every title states its finding in one short line,
  computed from the CSVs (for example "E2: backups cut a straggler's job
  from 17.6 s to 11.2 s"), and every figure uses one scheme: blue is the system
  as it ships, orange the changed or disturbed setting. E0 draws each run
  as a ring instead of a range bar that one cold grep run stretched to
  0.35×, and names that run (#342).
- Bench figures: E1 and E6 are dumbbells instead of grouped bars, one row
  per group joining the combiner-on and combiner-off medians, with bytes on
  a log axis so a row's length is the factor saved; E3 draws each kill point
  as a stem from the no-failure baseline instead of a line joining separate
  settings. `bench/README.md` gives the reason for each figure's chart type
  (#342).
- Docs: `docs/demo.md` restarts the coordinator live, shows the combiner,
  maps each moment to the requirement it meets, and adds a checklist for
  the day and answers for questions; `docs/report.md` gains a "Process and
  review" section and follows the new demo (#342).
- Docs: the README's status-page GIFs (`docs/assets/status-*.gif`) show one
  whole 1 GiB word count, M = 32, R = 4, on four workers, from its first map
  task to the end state, replacing the 8-second seeded chaos loop; a
  provenance sidecar next to them records the commit, machine, job, input
  and capture settings, and the caption describes the recording honestly as
  a time-lapse (#277).
- CI: CircleCI runs only the jobs a PR implicates, through a setup config
  and a continuation config (#288, ADR 0020), selected by our own script
  with the mapping gaps closed (#293). Pushes to `main` run no jobs (#295,
  ADR 0021). Markdown lint runs in CI (#285), and the PR template requires
  green checks on the latest commit (#286). `docs/ci.md` records the single
  CircleCI trigger (#299).
- Evaluation graphs: E2-comparison regenerated with a disclosure and a dark
  variant; E5 labels, rate-plot titles and a runbook path fixed (#292).
- Docs: the README streamlined for a reviewer (#263), the status page and
  its README GIFs modernized (#262), coverage numbers refreshed (#257), and
  corpus and dataset descriptions corrected (#253).
- The demo notebook runs from any directory, with a job file and a worker
  kill step (#303).
- Docs: the chaos explainer says what `make chaos` covers and that dropped
  packets are out of scope (#287).
- Go coverage: each package's coverage counts every test in the module
  and the runs of the commands that `internal/e2e` builds, through
  `-coverpkg` and `GOCOVERDIR` in `make go-test` (#245).
- Docs: a stale-claim sweep. CI is described as six jobs with no run on
  pushes to `main`, the pull-request count and coverage floors are current,
  LATE speculation cites #284, and E0 to E7 ranges are corrected (#308).
- Bench: each trial records the page cache's state in `cache.jsonl`, an
  optional `DROP_CACHES=1` makes trials cold, and `begin` says which older
  results it deletes (#310).
- `.gitignore` covers local secrets, scratch files and tool caches (#300).

### Removed

- The generated coverage counters and profiles under `go/.cover/` are no
  longer tracked in the repository; `make go-test` regenerates them locally
  and `.gitignore` already keeps the directory ignored (#331).
- The GitHub Actions workflow; CircleCI is the only CI, and a test fails if
  `.github/workflows/` comes back (#294).
- Docs: the pre-freeze audit's working plan,
  `docs/superpowers/plans/2026-11-12-freeze-docs-audit.md`. Its work
  landed in #352, #362, #363 and #364, its checkboxes no longer tracked
  what remained, and the steps still open are tracked in #269 and #272
  (#374).

### Fixed

- Coordinators and workers: a cancelled or failed job can no longer write to the
  output of the next job in the same directory. Its tasks run on until their
  workers' next heartbeats, and could still add or replace files there. Each
  job now has a directory of its own in `_temporary`, which goes when the job
  ends. If the coordinator logs that it could not remove it, or on S3 for a
  commit already under way, a late file is still possible. Upgrade the coordinator
  before the workers, or with them: a new worker's tasks that write output fail
  under an older coordinator, which does not make that directory (ADR 0028)
  (#382).
- Storage: a file that reaches S3 after its job's temporary files were deleted is
  no longer committed to the job's output (ADR 0013) (#382).
- Coordinators: a job keeps the `-max-task-failures` it was submitted under.
  Before, a restart with a higher limit ran a failed job again, and one with a
  lower limit could refuse to start on its own log (#380).
- Coordinator: while it asks a slow S3 store whether a new job's output is free,
  it goes on answering workers and other clients (#380).
- Python worker: a counter whose name is not valid Unicode no longer fails the
  task. The name is reported with the bad characters escaped (#381).
- Workers: a task whose error message or counter name is not valid UTF-8 is
  reported like any other, and one whose error or counters are over gRPC's 4 MiB
  fails before it writes any output. Before, the worker could register again for
  ever, or exit, and the job never ended (#381).
- Python local mode and worker: a partitioner that returns a number out of range
  fails the record, as in Go. Before, -1 meant the last partition (#381).
- Client: `mr submit -wait` goes on waiting while the coordinator restarts,
  instead of ending with a connection error while the job survives (#379).
- Workers: a Go worker no longer exits when a Python coordinator cancels its
  call while stopping. It registers again, as after any other lost
  connection (#379).
- Workers: a reducer that finds map output damaged, or missing from shared
  storage, says so, and that map task runs again. Before, every retry read the
  same bad file until the job failed (#379).
- Storage: committing an S3 object whose key has a `+` copies that object, not
  one with a space in its name (#379).
- Client: `mr cat` reads a directory whose name has glob characters such as `[`
  (#379).
- Python coordinator: it retries for 10 s when a worker is still writing in a
  directory it removes, as the Go one does (#379).
- Local mode, Go and Python: a failed run removes its `_temporary` directory
  (#379).
- Docs: the runbook's one-time VM setup runs plain `make check`, which
  already uses the Python venv, instead of `make check
  PYTHON=python/.venv/bin/python`, which failed in the Python lint step
  with `python/.venv/bin/python: not found` (#378).
- Notebook: the setup steps in `examples/demo.ipynb` (its opening and "How
  to open this notebook") run `make venv` before installing the `notebook`
  extra, so they work in a fresh clone, which has no `python/.venv`, and say
  to pass `BASE_PYTHON=python3.13` when `python3` is newer than 3.13 (#378).
- Agent tooling: an interrupted `drive.sh` restores the four workers before
  it exits, so Ctrl-C during a disturbance no longer leaves the cluster a
  worker short (#377).
- Agent tooling: `drive.sh` finds a running benchmark however it was started,
  so `bash -e bench/run.sh` no longer slips past the guard that protects a
  running experiment's cluster; `SKILL.md` now says that clones share the
  Compose project but not the per-checkout output volume (#376).
- Tests: `make check` no longer fails 15 tests on macOS for reasons
  unrelated to the change being pushed (#373).
  `bench/experiments.sh` reads the worker IDs without `mapfile`, which
  macOS's bash 3.2 lacks. `test_bench_run.py` checks the data directory's
  owner and mode with `find` rather than GNU-only `stat -c`. The two tests
  that create a file name that is not UTF-8 skip, with the reason, on a
  filesystem that refuses one, as Apple's APFS does (#374).
- Notebook: §1's `git fetch origin main` gives up after 60 s with the
  reason, instead of hanging the first cell on a network that does not
  answer (#374).
- Docs: `examples/README.md`, the runbook (§5.7) and `docs/demo.md`
  describe the notebook as it runs now: the combiner on and off, the
  coordinator crash, the evaluation figures and the story text, in about two
  minutes from a checkout on `main`. `design.md` reports E7's measurement
  of LATE instead of "not evaluated yet", says `-m` asks for M rather than
  setting it exactly, and lists the ADRs to 0025; `docs/report.md` counts
  24 ADRs and 223 merged pull requests by 16 November 2026 (#374).
- Docs: `docs/testing.md` gives the Python coverage measured now (99.7% of
  2,288 statements, 99.9% on a host with IPv6) and names the lines missed;
  `docs/demo.md` puts the killed-worker sort at 25 to 40 s, as the notebook
  does; `design.md`'s testing table and roadmap item 5 say `-m` asks for M,
  as the README does, and the roadmap adds that every non-empty input file
  gets at least one map task, so a job can run more than `-m` (#374).
- Docs: the runbook's one-time VM setup and session start use `~/mr-checkout`,
  the checkout every demo document and the prepared VM already use, instead
  of cloning into `~/MapReduce-Reloaded` (#371).
- Tests: the notebook tests' cleanup check removes its temporary directory
  after the run instead of leaving it in the system temp directory (#371).
- Docs: `docs/demo.md`'s checklist now gives the laptop's port-forward
  command (Jupyter 8888, status page 18780, Grafana 13000) instead of only
  mentioning the forward (#370).
- Docs: the demo notebook's last cell removes only the paths earlier
  sections defined, so running it after a skipped section no longer raises
  `NameError`; §1 refuses a bare or out-of-date checkout (a stale clone
  fails fast with the reason), and the notebook tells the presenter how to
  open it on the course VM (launch from `~/mr-checkout`, the three-port
  SSH tunnel, the token URL), and the runbook forwards Jupyter's port with
  the others (#369).
- Docs: `docs/demo.md`'s notebook step now says to install the `notebook`
  pip extra into a venv `make venv` creates if absent (`make venv` leaves
  out matplotlib), the README states that `make cluster-down` also removes
  the network, and the freeze audit plan records that
  its checklist landed in #352, #362, #363 and #364 and that the VM runbook
  had its first run (#368).
- Agent tooling: `.claude/skills/saving-ci-credits/preflight.sh` knows the
  owner by email (`exios4@protonmail.com` or the owner's GitHub no-reply
  address), not by the exact name `Jack J Burleson`, so commits signed
  `Jack J Burleson // LJM` and other spellings, and merges GitHub commits
  from its web interface, no longer fail the identity check; an agent's
  identity still does. It no longer prints the identity line as `ok` after
  failing it. `AGENTS.md` states the rule, and `test_preflight.py` checks
  it (#367).
- Tests: `TestClusterBackupTasks`, `TestClusterLateBackupTasks`,
  `TestClusterStopsLosingAttempt` and `TestClusterCountersMatchLocal`
  (`go/internal/worker`) no longer fail on a loaded machine. There a
  late heartbeat let the coordinator's 100ms timeout declare a live worker
  dead and run its slow attempt again as an ordinary one, so no backup
  won. These tests kill no worker, so they now use a 5s worker timeout and
  still require the stuck task to be won by a backup while the slow
  attempt runs (§3.6); the tests that kill workers keep 100ms (#364).
- Docs: the demo notebook's introduction no longer says every section's
  claim is asserted; it names the sections that assert theirs (7, 8, 10, 11
  and 13; section 9 checks only that its job succeeds), and says to run one
  copy at a time, since setup removes earlier runs' directories.
  `testdata/corpus/README.md` names the S3 test by its full path,
  `go/internal/local/s3_test.go`, since `go/internal/task/` has one too
  (#364).
- Docs: stale status lines now match the finished evaluation.
  `docs/roadmap.md` says E0–E6 were rerun and E7 run for the first time
  at `8f0ddb9`, not that E7 was "wired but not run";
  `docs/language-choice.md` and the PR template name E0–E7; and
  `docs/evaluation.md` says E1 was not rerun with its input isolated,
  rather than not rerun at all (#362).
- Hooks: `.githooks/pre-push` clears Git's local environment variables
  (`GIT_DIR` and the rest) before `make check`, so a test's git command in a
  temporary repository no longer acts on the repository being pushed;
  `python/tests/test_pre_push.py` checks it, and that a failed check still
  blocks the push. A change to the hook now also runs the Python jobs
  (#361).
- Docs: the E0-E7 rerun write-ups name `3a907de` wherever they say every
  experiment ran at `8f0ddb9`, say E5's settings rotate rather than reverse,
  compare E0's sort with E2-E4 on one clock, describe E3's cost and E1's
  disk reads as measured, and say that `runs.csv`'s `valid` column, not a
  stored checksum, records each output check (`README.md`, `design.md`,
  `docs/evaluation.md`, `bench/README.md`) (#355).
- Bench figures: the fault summary keeps zero in view when every
  disturbance sped its job up, and E7's title claims a cut only when no
  backup rule was slower (#349).
- Tests: `TestClusterReregistersOnHeartbeat` uses a 1 s worker timeout, so
  a heartbeat delayed on a loaded CI runner no longer costs the worker a
  third registration (#349).
- CI: `.circleci/mapping.txt` maps `.claude/` to the lint job, so the
  agent skills' Python scripts no longer fail `mapping-coverage` and
  `make check` with "unmapped file" (#352).
- CI: `make py-lint` and `make fmt` run ruff on the agent skills' Python
  scripts under `.claude/` too, and `.circleci/mapping.txt` maps a change
  to them to the Python jobs, which run `py-lint`. Before, a syntax error
  in one of them passed CI, as #351 reports (#352).
- Go coordinator: deleting a job's `_temporary` directory no longer gives
  up after 100 quick retries while attempts keep creating files in it. It
  now retries for up to 10 seconds, pausing a millisecond between tries
  after the first ten. On a loaded CI machine the old limit made
  `TestLocalDeleteAllConcurrentCreates` fail now and then (#352).
- Go coordinator: a succeeded job's output no longer keeps a stray
  `_temporary` directory when a losing backup reduce attempt creates its
  file while the job is cleaning up. The local file system's delete now
  retries until the directory is gone, after which no attempt can create
  it again (#345, #348).
- Tooling: `make go-lint`, and so `make check` and the pre-push hook, no
  longer fail when the `golangci-lint` on `PATH` was built by an older Go
  than `go/go.mod` needs. `scripts/golangci-lint.sh` uses the pinned version
  from `PATH` only if a new enough Go built it, and otherwise builds it into
  `.tools/bin` once, as CI does. The pre-push hook also finds Go and the
  tools in their usual install directories when a git client runs it
  without a login shell's `PATH` (#342).
- Notebook: the worker-kill cell no longer reads an unset reply when the
  kill fails; it stops the client and restores the worker (#342).
- Notebook: the setup cell removes the outputs and corpus that an earlier,
  interrupted run left in `data/out` and `data/input`, so retries after a
  failing cell no longer fill the disk (#342).
- Bench figures: E0's title names the largest worker count measured instead
  of always "four"; E1 and E6 label a combiner that costs time "slower", not
  "faster"; and `faults.png` draws a disturbance that sped a job up left of
  zero instead of clipping it (#342).

<!-- pyml disable md033 -->
<!-- coderabbit-ai-generated:v1 -->

<!-- coderabbit-ai-generated-section:v1:799b81130e48f9cd94b0adbbd0a0a99101cebc306996bb54bbae62494551351d -->

- Docs: `python/README.md` explains that `-keep-jobs=010` means 10 in
  Python and 8 in Go (#341).

<!-- /coderabbit-ai-generated:v1 -->
<!-- pyml enable md033 -->

- Docs: a second stale-claim sweep of the numbers. `bench/README.md` gave the
  E6 crawled-English bytes ratio as 5.2% (it is 19.3%; 5.2 is the factor);
  `docs/testing.md` now has today's coverage figures and mutation scores
  (`tasktable.go` 91.9%, `task.go` 91.2%, down from 96.3% and 93.2% as
  LATE speculation and progress reports were added) and says that a Go
  package's coverage counts every test in the module and the e2e commands;
  `docs/report.md` counts 22 ADRs and 198 merged pull requests;
  `docs/evaluation.md` says E0 to E6 are the course evaluation; `design.md`
  no longer promises items marked "planned" (#341).
- Docs: commands and lists that no longer matched the code. `make bench`
  also takes `SCENARIO=book`; the Python coordinator has no `-log-level`;
  `scripts/README.md`, `go/README.md` and the roadmap's layout list the
  scripts and Go packages they omitted; the capture-GIF commands in
  `docs/demo.md` create the input directory; `README.md` shows what
  `mr submit -wait` prints and counts Phase 7 as done; `AGENTS.md`'s heading
  levels pass `make md-lint` again (#341).
- Build: `make` uses `python/.venv` when it exists, `make venv` creates it
  with the package and every dev tool, and `scripts/gen-proto.sh` says how to
  fix a Python that lacks `grpcio-tools`, instead of failing in
  `make check` on a system `python3` without the dev tools. `make ci-report`
  builds the clean copy's own venv when `python3` lacks them (#335).
- Go tests: the cluster tests that run a whole job (`runJob`) give workers a
  5 s timeout, not 100 ms, so a late heartbeat on a loaded CI runner no
  longer makes a worker re-register and fail `TestClusterWorkerMetrics`
  (#310).
- CI: the repository's second CircleCI project, made by the GitHub App, no
  longer runs the suite. Both projects built every push, doubling credit use
  and posting statuses that could disagree; the setup job now continues
  with the empty config when `pipeline.project.type` is `circleci`, so only
  `gh/Exios66/MapReduce-Reloaded` runs it (#318).
- CI: a push to `main` no longer ends in a config error. The continuation
  orb's `finish` command sends `version: 2`, which CircleCI no longer
  accepts, so `.circleci/config.yml` continues with the empty 2.1
  `.circleci/empty-continue-config.yml` instead (#313).
- The CircleCI badge URL (#261).
- Worker: a starting worker's sweep could delete a new worker's temporary
  directory, which made it fail with "already locked" (and flaked
  `internal/e2e`); the lock is now on the directory itself (#309).
- Bench: `wait_workers` retries when the coordinator is unreachable, instead of
  exiting silently, and saves the logs on a registration timeout (#307).

## [0.3.0] - 2026-10-29

The Python coordinator reaches parity with Go: gRPC service, write-ahead log
and status page. Both coordinators survive log failures, and real datasets
and experiment E6 join the evaluation.

### Added

- Python coordinator: the gRPC service (#228), the write-ahead log and
  recovery (#229), and the status page, `/metrics` and command (#240).
- Python `split.py`: `plan_m` and `allocate`, as in `go/internal/split`
  (#227).
- Go coordinator: lock `-data-dir` against a second coordinator (#241).
- Real datasets for the example programs, fetched by `make real-data` and
  checked against an independent oracle (#246).
- The corpus gains *Die Verwandlung*, German in UTF-8 with LF line endings
  (#248).
- Experiment E6: the combiner on real text at 1 GiB (#247).
- Lint: shellcheck on every shell script (#243), and a check of every
  Markdown link and anchor (#244).
- CodeRabbit and CodeAnt reviewer configuration (#239).

### Changed

- CI: the go job runs the Python coordinator with the Go commands (#242).
- Docs brought up to date with the code (#231).

### Fixed

- Both coordinators stop while their log fails, and heal from the log
  (Python #235, Go #234).
- A coordinator served without a log gives each run its own IDs (Python
  #237, Go #236).
- Worker: survive a report for an unknown job; `TestCache` isolated (#233).
- Python matches Go on hidden inputs, split limits, open files and
  `termvector` (#232).
- `TestClusterMapOutputMatchesLocal` deflaked (#230).

## [0.2.0] - 2026-10-28

The paper's full system: the Compose cluster, backup tasks, locality, every
example program from the paper, monitoring, S3 storage, compression, job
files, the evaluation against §5, and the final report.

### Added

- Cluster: the Docker Compose cluster and e2e test (#83); the host client
  with `/data` shared storage, `mr upload` and `mr cat`, and an exact `-m`
  (#188); workers limited to one CPU each (#164).
- Scheduling: backup attempts of a phase's last tasks (#93), the
  longest-running task backed up first (#133); map tasks preferred near
  their split, with delay scheduling and a locality acceptance test (#102,
  #104), and host- and zone-local counts (#146).
- Fault handling: fail a job that would skip more records than its limit
  (#92), or after a fatal task failure or 8 failures of one task (#198);
  the write-ahead log on by default in Compose, compacted to the kept jobs
  (#189).
- Counters: byte and reduce-input counters whose totals match local mode
  under backups (#94); each job's duration from the coordinator (#132).
- Programs: `-param` job parameters (#109); distributed grep (#110), URL
  access frequency and the reverse web-link graph (#111), distributed sort
  (#112), the inverted index with `Context.Input` (#113) and term vector per
  host (#114); golden outputs for every example, Go and Python byte for
  byte (#203).
- Job files: `mr submit` of user Go job files interpreted by the workers
  (#171, ADR 0015), with compiled helpers `api.Words` and `api.Sum` (#199).
- `mr` flags: `-combiner=false` (#170) and `-input-format` (#142).
- Monitoring: the status page and `/metrics` (#106, #107), worker metrics
  with `-http` (#116, #139), a shared Prometheus text format (#115), attempt
  logs tagged with job and task and `-log-format json` (#117), and
  Prometheus and Grafana behind a monitoring profile (#118, #144).
- Storage: a storage backend interface (#125), an S3 backend (#126) that
  keeps late attempts out of S3 output (#127, ADR 0013), an S3 store in the
  Compose `s3` profile with `make e2e-s3` (#128), and one storage contract
  for every backend (#207).
- Compression: zstd and Snappy blocks in MRKV (#129) and per-job
  intermediate and output codecs (#130).
- Benchmarks: the codec benchmark (#131); grep, sort, Zipf, web-log and
  link-graph generators (#134, #148); `make bench` scenarios with rates over
  time (#140, #141, #143); benchmarks, memory and compression limits and
  `make perf` (#210).
- Evaluation: E0–E4 results from the course VM (#184), E1 (#170), E5
  compiled against job-file word count (#197), and the evaluation against
  the paper's §5 (#224), shown in the README with light and dark charts
  (#187, #192).
- Testing: the seeded chaos test in process (#101, #103, #105) and against the
  Compose cluster (#205), over every example and job option (#209), with
  storage faults and corrupted map output (#218); fuzzing, `make fuzz`
  (#202); a multi-process e2e test in `make check` (#206); a model-based
  test of the coordinator's RPCs with restarts (#208); goroutine leak
  checks and shuffled test order (#194); coverage floors per package (#211);
  mutation testing in Go (#220, #221) and Python (#222); command and
  deployment contract tests (#193, #196); cluster-vs-local checks for every
  example (#147); CodeRabbit's generated tests (#213, #217).
- Python coordinator: the task table and worker registry (#226).
- Docs: a checked paper-to-code table (#108); design walkthrough and ADRs
  0008–0012 (#122); the quick start, architecture and directory READMEs
  (#149); the assignment's design questions (#166) in `design.md` at the
  root (#168); the VM runbook (#169); `docs/testing.md` (#211); the final
  report (#225); GitHub templates (#215).
- CI: the quality gate on CircleCI Free (#216), after checks ran again on
  every PR (#165); ADR 0014 on locked GitHub Actions billing (#201).

### Changed

- Job input and output go through the storage backend (#125).
- Workers delete ended jobs' map output and bound disk, memory and logs
  (#172), delete dead workers' directories (#186), and keep disk room for
  each other in Compose (#204).
- A job's output is cleaned up only once the log holds its end (#191).
- The roadmap, proto comments and docs describe what was built (#120, #124,
  #136, #138, #223).

### Removed

- The `mr` binary is no longer tracked in git (#119).

### Fixed

- Lost and forgotten attempts stopped through the heartbeat reply (#123).
- A failed map attempt leaves none of its partitions (#200).
- Panics in gRPC handlers are recovered instead of stopping the process
  (#190).
- The coordinator rejects a task report with no outcome (#137).
- MRKV rejects S2 extensions in Snappy blocks (#135).
- Examples: a host ends at `?` or `#`, files in a set are deduped, and
  non-UTF-8 names are accepted (#145).
- Review findings applied (#84, #100, #195).

### Security

- CodeRabbit security findings F-001 to F-009 patched (#214).

## [0.1.0] - 2026-10-23

The first working MapReduce: the job API, file formats, external sort,
combiner, local mode, and a coordinator with workers that run map and
reduce tasks over gRPC and detect failed workers.

### Added

- Process: roadmap with project context (#61), a local pre-push quality
  gate in place of automatic GitHub Actions runs (#62), VM setup (#65).
- Design: ADR 0003 on the RPC contract (#63).
- Foundations: the file format (#64), the partition hash (#66), the job API
  (#67), the MRKV key-value format (#68), input and output formats (#69).
- Execution: external sort (#70), the combiner (#71) and local mode (#72).
- Distribution: input splits (#73), the task table and worker registry
  (#74), task execution (#75), wire conversions (#76), the coordinator
  server, workers and CLI (#77), map output that matches local mode (#78),
  and the shuffle server (#79).
- Fault tolerance: worker failure detection (#80).

### Fixed

- Review and CodeAnt findings (#81, #82).

[Unreleased]: https://github.com/Exios66/MapReduce-Reloaded/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/Exios66/MapReduce-Reloaded/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/Exios66/MapReduce-Reloaded/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/Exios66/MapReduce-Reloaded/releases/tag/v0.1.0
