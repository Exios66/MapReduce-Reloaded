# Top-level entry points. `make check` is the project's quality gate: it runs
# every linter and test, and the pre-push hook runs it before each push.
# (See docs/design/0002-local-quality-gate.md.)

.PHONY: all check venv flaky fuzz mutate mutate-py hooks vm-check demo-check data mr upload-example cluster-up cluster-down cluster-clean clean-output monitoring-up e2e e2e-s3 soak chaos bench bench-codecs perf cover tools proto proto-lint proto-breaking proto-check test lint fmt ci-report go-test go-test-race go-test-cover go-python-test go-lint py-test py-lint py-e2e sh-lint md-lint docs-test figures-check real-data

# Python interpreter. Use the project venv (make venv) when it exists, since
# the system python3 usually lacks the dev tools (grpcio-tools, ruff, pytest).
# The path is absolute because some recipes run from python/. Override with
# PYTHON=...
VENV := $(CURDIR)/python/.venv
PYTHON ?= $(if $(wildcard $(VENV)/bin/python),$(VENV)/bin/python,python3)
# The interpreter make venv builds the venv from; it must be 3.11 to 3.13
# until grpcio-tools ships wheels for newer Pythons, e.g. BASE_PYTHON=python3.13.
BASE_PYTHON ?= python3

# When JUNIT_DIR is set (CI sets it), the Go and Python tests also write JUnit
# XML there, for CircleCI's test results: gotestsum runs `go test`, one report
# per pass, and pytest gets --junitxml. Left unset, they run as before.
# JUNIT_ABS is JUNIT_DIR made absolute once, before any recipe changes
# directory; recipes quote it, so a directory name may contain spaces.
JUNIT_DIR ?=
JUNIT_ABS = $(if $(filter /%,$(firstword $(JUNIT_DIR))),$(JUNIT_DIR),$(CURDIR)/$(JUNIT_DIR))
GOTEST = $(if $(JUNIT_DIR),gotestsum --junitfile "$(JUNIT_ABS)/go/$@$(if $(1),-$(1)).xml" --format standard-quiet --,go test)
PYTEST_JUNIT = $(if $(JUNIT_DIR),"--junitxml=$(JUNIT_ABS)/python/$@.xml")
JUNIT_MKDIR = $(if $(JUNIT_DIR),mkdir -p "$(JUNIT_ABS)/$(1)")

all: check

# Run the three stages one after another, even under `make -j`: code
# generation rewrites go/gen and python/.../gen, which lint and test read.
check:
	$(MAKE) proto-check
	$(MAKE) lint
	$(MAKE) test

# Run `make check` on a clean copy of HEAD and post the result as a GitHub
# commit status (needs GITHUB_TOKEN; docs/design/0014-ci-on-pull-requests.md).
ci-report:
	scripts/ci-report.sh

# One-time setup per clone: create python/.venv with the package and every
# dev tool make check runs. The other targets then use it automatically.
# --clear rebuilds an existing venv, so BASE_PYTHON always takes effect.
venv:
	$(BASE_PYTHON) -m venv --clear $(VENV)
	$(VENV)/bin/python -m pip install --upgrade pip
	$(VENV)/bin/python -m pip install -e "python[dev]"

# One-time setup per clone: tell git to use the hooks in .githooks/.
hooks:
	git config core.hooksPath .githooks

# Report whether this machine can build and run the cluster (docs/cluster-vm.md).
vm-check:
	scripts/vm-setup.sh --check

# Check the running cluster against what docs/demo.md needs: one OK, WARN or
# FAIL line per check (scripts/demo-check.py). The system python3 runs it,
# since it needs only the standard library.
demo-check:
	python3 scripts/demo-check.py

# The Compose cluster (deploy/compose, docs/cluster-vm.md). Its project is
# named mapreduce, so cluster-down removes only this project's containers.
COMPOSE = docker compose -p mapreduce -f deploy/compose/compose.yaml
# This checkout's output volume (scripts/output-volume.sh), exported to every
# recipe; the script also writes deploy/compose/.env for direct Compose calls.
export MR_OUTPUT_VOLUME := $(shell scripts/output-volume.sh)

# The shared storage mounted at /data in every container (ADR 0016).
# Distroless workers run as UID 65532 and need to write output here.
data:
	mkdir -p data/input data/out
	chmod a+rwx data/out

# Real datasets for the example programs, fetched into data/input/ and
# checked in Go and Python against an independent oracle (docs/data.md).
# Not in make check: they are 300 MB and take minutes.
real-data: mr
	scripts/fetch-data.sh
	$(PYTHON) scripts/check-real-data.py

# The host client, bin/mr (ADR 0016), built with the host's Go if it has
# one, otherwise in the same golang image the cluster's image is built from.
mr:
	@mkdir -p bin
	if command -v go >/dev/null; then cd go && go build -o ../bin/mr ./cmd/mr; \
	else docker run --rm -u "$$(id -u):$$(id -g)" -e HOME=/tmp -e CGO_ENABLED=0 \
		-v "$(CURDIR)/go:/src:ro" -v "$(CURDIR)/bin:/bin-out" -w /src \
		golang:1.26-alpine go build -buildvcs=false -o /bin-out/mr ./cmd/mr; fi

# Example input in shared storage: the test corpus at /data/input/corpus and
# a 10 MB web log at /data/input/weblog/access.log.
upload-example: data mr
	bin/mr upload 'testdata/corpus/*.txt' /data/input/corpus
	tmp=$$(mktemp -d) && $(PYTHON) bench/gen-weblog.py 10000000 > $$tmp/access.log && \
		bin/mr upload $$tmp/access.log /data/input/weblog; status=$$?; rm -rf $$tmp; exit $$status

cluster-up: data
	$(COMPOSE) up -d --build

# cluster-down keeps the volumes: this checkout's output volume (the
# write-ahead log and the experiments' data) and s3-output. The next
# cluster-up replays the log. cluster-clean deletes them as well.
cluster-down:
	$(COMPOSE) --profile monitoring --profile s3 down --remove-orphans

cluster-clean:
	$(COMPOSE) --profile monitoring --profile s3 down -v --remove-orphans

# Select completed job directory names explicitly, e.g.
# make clean-output CLEAN_OUTPUTS='sort-kill-123 exp-E0-w4-1'
# Never select an active job. Inputs, the log, and unselected outputs stay.
export CLEAN_OUTPUTS
clean-output:
	@test -n "$$CLEAN_OUTPUTS" || { echo 'select completed output directories with CLEAN_OUTPUTS' >&2; exit 1; }
	set -f; docker run --rm -v "$$MR_OUTPUT_VOLUME":/out golang:1.26-alpine \
		sh -eu -c 'for name do case "$$name" in \
			wal|exp-input-*|sort-1g.txt|*[!a-zA-Z0-9_.-]*|""|.|..|[-_]*) echo "invalid output directory: $$name" >&2; exit 1;; \
		esac; done; for name do find /out -mindepth 1 -maxdepth 1 -type d -name "$$name" -exec rm -rf {} +; done' \
		sh $$CLEAN_OUTPUTS
	@df -h /
	@docker system df

# Prometheus at 127.0.0.1:19090 and Grafana at 127.0.0.1:13000.
monitoring-up:
	$(COMPOSE) --profile monitoring up -d prometheus grafana

e2e: cluster-up mr
	scripts/e2e.sh

# The soak run of #160: 1 GiB with the combiner off on two workers limited
# to 256 MB, which must finish with no out-of-memory kill (the acceptance
# criterion of #47). Needs the cluster and a few minutes; not in make check.
soak: data
	scripts/soak.sh

# Seeded chaos on the cluster (#29): worker kills and pauses and coordinator
# restarts during word count jobs, which must all give the same output.
# RUNS (default 5) runs from SEED (default 1); see scripts/chaos.sh.
chaos: cluster-up mr
	scripts/chaos.sh $(or $(RUNS),5) $(or $(SEED),1)

# The same job with input and output in the s3 profile's store.
e2e-s3: cluster-up
	$(COMPOSE) --profile s3 up -d --wait s3
	scripts/e2e.sh s3
	cd go && go test -count=1 ./internal/storage -run TestGatewayContract -s3.endpoint=http://127.0.0.1:18790

# One of the paper's benchmarks, with its data rates over time
# (bench/README.md): make bench SCENARIO=grep|sort|zipf|book.
SCENARIO ?= grep
bench:
	bench/run.sh $(SCENARIO)

# Bytes shuffled and job time per intermediate codec (bench/README.md).
bench-codecs: cluster-up
	bench/codecs.sh

# The Go benchmarks against bench/baseline.txt, failing on a slowdown of
# more than THRESHOLD percent (default 20); PERF_UPDATE=1 rewrites the
# baseline (#160). See scripts/perf.sh.
perf:
	PYTHON=$(PYTHON) scripts/perf.sh

test: go-test py-test

lint: go-lint py-lint sh-lint md-lint docs-test

# shellcheck on every tracked shell script and the git hook (#159). Where it
# is not installed, it says so and passes, unless MR_REQUIRE_SHELLCHECK is
# set, as CI's go job sets it. scripts/vm-setup.sh --install (or
# --shellcheck) puts it in ~/.local/bin.
SH_FILES = $(shell git ls-files '*.sh') .githooks/pre-push
sh-lint:
	@if command -v shellcheck >/dev/null 2>&1; then \
		shellcheck $(SH_FILES) && echo "sh-lint: shellcheck passed on $(words $(SH_FILES)) scripts"; \
	elif [ -n "$$MR_REQUIRE_SHELLCHECK" ]; then \
		echo "sh-lint: shellcheck is not installed, and MR_REQUIRE_SHELLCHECK is set" >&2; exit 1; \
	else \
		echo "sh-lint: shellcheck is not installed; skipping (scripts/vm-setup.sh installs it)"; \
	fi

# Every relative link and anchor in the tracked Markdown files resolves
# (scripts/check-links.py, #159), every bench chart a page shows has its
# dark variant (scripts/check-dark-charts.py, #349), and the Markdown style
# passes pymarkdown (.pymarkdown.json: line length off, picture/sub HTML
# allowed). CI's Python jobs run it; pymarkdown comes with python[dev]. Where it is not
# installed, the style check is skipped unless MR_REQUIRE_PYMARKDOWN is set,
# mirroring sh-lint's shellcheck handling.
# PR templates live under .github and use HTML comments by design, so the
# style scan skips them; the link check above still covers them.
MD_FILES = $(shell git ls-files '*.md' | grep -v '^\.github/')
md-lint:
	$(PYTHON) scripts/check-links.py
	$(PYTHON) scripts/check-dark-charts.py
	@if $(PYTHON) -m pymarkdown --help >/dev/null 2>&1; then \
		$(PYTHON) -m pymarkdown --config .pymarkdown.json scan $(MD_FILES); \
	elif [ -n "$$MR_REQUIRE_PYMARKDOWN" ]; then \
		echo "md-lint: pymarkdown is not installed" >&2; exit 1; \
	else \
		echo "md-lint: pymarkdown is not installed; skipping style check (install python[dev])"; \
	fi

# The documentation tests (docs/tests): the guides against the configuration
# they describe, such as the Compose guide's memory limits against
# compose.yaml and docs/ci.md's job table against the CircleCI config. They
# import nothing from the package, so they need only pytest and PyYAML, and
# CI's lint job runs them: a PR that changes only a guide then runs lint,
# not the Python jobs (docs/ci.md, ADR 0025).
docs-test:
	$(PYTHON) -m pytest -q -p no:cacheprovider docs/tests

# Redraws the evaluation figures from the archives in bench/evaluation/raw
# and compares each with the committed PNG (scripts/check-figures.py). It
# needs matplotlib, which make venv does not install, so make check does not
# run it: PLOT_PYTHON names a Python that has it, on the experiment VM.
PLOT_PYTHON ?= python3
figures-check:
	$(PLOT_PYTHON) scripts/check-figures.py

fmt:
	cd go && gofmt -w .
	cd python && $(PYTHON) -m ruff format . ../scripts ../bench ../.claude ../docs/tests && $(PYTHON) -m ruff check --fix . ../scripts ../bench ../.claude ../docs/tests

# Pinned code-generation tools, installed into .tools/bin (git-ignored).
TOOLS := $(CURDIR)/.tools/bin
# scripts/install-tool.sh keeps a binary that `go version -m` shows was built
# from the pin, and go installs any other, so CI's cached .tools/bin skips
# the build.
tools:
	GOBIN=$(TOOLS) scripts/install-tool.sh google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
	GOBIN=$(TOOLS) scripts/install-tool.sh google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.1
	GOBIN=$(TOOLS) scripts/install-tool.sh github.com/bufbuild/buf/cmd/buf@v1.74.0

# Regenerate Go and Python code from proto/.
proto:
	PYTHON=$(PYTHON) scripts/gen-proto.sh

proto-lint:
	$(TOOLS)/buf lint

# Fail if a .proto change would break existing clients, compared with main on
# GitHub. We fetch it first so a missing or stale local main cannot hide a
# break. Skipped only while main has no .proto files yet.
PROTO_BASE := origin/main
# CI's full checkout already fetched main before removing credentials.
PROTO_FETCH ?= true
proto-breaking:
ifeq ($(PROTO_FETCH),true)
	@git fetch --quiet origin main
endif
	@files=$$(git ls-tree -r --name-only $(PROTO_BASE) -- proto) || exit 1; \
	if echo "$$files" | grep -q '\.proto$$'; then \
		$(TOOLS)/buf breaking --against '.git#ref=$(PROTO_BASE)'; \
	else echo "proto-breaking: $(PROTO_BASE) has no .proto files yet, skipping"; fi

# Fail if regenerating changes anything, i.e. the generated code in git (or
# staged for commit) is out of date with proto/.
proto-check: proto-lint proto-breaking proto
	@git diff --exit-code --stat -- go/gen python/mapreduce_reloaded/gen || \
		(echo "generated code is stale: run 'make proto' and commit the result" && exit 1)
	@test -z "$$(git ls-files --others --exclude-standard -- go/gen python/mapreduce_reloaded/gen)" || \
		(echo "generated code has new files: git add them" && exit 1)

# papermap and statusweb read docs, Python tests and deployment files outside
# the Go module, which the test cache does not track; -count=1 runs them every
# time. -shuffle=on runs each package's tests in a random order, so that no
# test depends on another; a failure prints the seed, and -shuffle=SEED
# repeats the order.
# MR_PYTHON lets go/cmd/mr compare the Go examples with Python's (#153); a
# relative PYTHON is a command name, looked up on the PATH.
# Each package's coverage must stay at or over its floor in go/cover-floors.txt
# and python/cover-floors.txt (scripts/cover.py, #161). A Go package's
# coverage counts every test in the module (-coverpkg), and the runs of the
# commands that internal/e2e builds, which write their counters to
# GO_COVERDIR; go/cover.out holds both. The race detector runs in a pass of
# its own: with -coverpkg it makes every package's counters atomic, which
# slows the cluster tests past their deadlines on a 2-CPU runner.
# go-test runs the two passes in turn, go-test-race then go-test-cover; CI's
# go job runs them on separate nodes at the same time (docs/ci.md).
GO_COVERDIR = $(CURDIR)/go/.cover
go-test:
	$(MAKE) go-test-race
	$(MAKE) go-test-cover

go-test-race:
	$(call JUNIT_MKDIR,go)
	cd go && MR_PYTHON=$(PYTHON) $(GOTEST) -race -shuffle=on ./...

go-test-cover:
	$(call JUNIT_MKDIR,go)
	rm -rf "$(GO_COVERDIR)" && mkdir -p "$(GO_COVERDIR)"
	cd go && MR_E2E_GOCOVERDIR="$(GO_COVERDIR)" MR_PYTHON=$(PYTHON) $(GOTEST) -shuffle=on -coverpkg=./... -coverprofile=cover.out ./... && $(call GOTEST,uncached) -count=1 ./internal/papermap ./internal/statusweb
	if ls "$(GO_COVERDIR)"/covcounters.* >/dev/null 2>&1; then \
		cd go && go tool covdata textfmt -i="$(GO_COVERDIR)" -o "$(GO_COVERDIR)/e2e.out" && tail -n +2 "$(GO_COVERDIR)/e2e.out" >> cover.out; \
	fi
	$(PYTHON) scripts/cover.py go go/cover.out go/cover-floors.txt

# The Go tests that read outside go/ what no other Go test does: cmd/mr's
# golden comparison with the Python examples and its usage text against
# README.md, and papermap's checks of docs/paper-mapping.md and the Python
# test names. CI's go job runs only these (with py-e2e) when a PR changes
# python/ alone, and only these when it changes README.md or
# docs/paper-mapping.md alone; every other Go package passes with python/
# and both files removed (docs/ci.md).
go-python-test:
	$(call JUNIT_MKDIR,go)
	cd go && MR_PYTHON=$(PYTHON) $(call GOTEST,mr) -race -shuffle=on ./cmd/mr && $(call GOTEST,papermap) -count=1 ./internal/papermap

# Run the coordinator, worker and command tests 20 times in random orders,
# by hand before a release, to find flaky tests (#157). It takes a while.
flaky:
	cd go && go test -race -shuffle=on -count=20 -timeout 90m ./internal/coordinator ./internal/worker ./internal/shuffle ./cmd/...

# Run every Go fuzz target for FUZZTIME (default 20s) each, by hand: make
# check runs only their stored seeds (#152). See scripts/fuzz.sh.
fuzz:
	scripts/fuzz.sh

# Mutation testing of the critical packages, by hand (#161): each change to
# the code that the tests miss, and each package's score. It takes a while.
# See go/tools/mutate.
mutate:
	cd go && go run ./tools/mutate ./internal/partition hash.go
	cd go && go run ./tools/mutate ./internal/extsort merge.go sorter.go
	cd go && go run ./tools/mutate ./internal/coordinator tasktable.go
	cd go && go run ./tools/mutate ./internal/task task.go

# The same for the Python MRKV format and partition function, with mutmut
# (pip install -e 'python[dev,mutation]'); the files and tests are set in
# python/pyproject.toml. It needs fork, so Linux or macOS.
mutate-py:
	cd python && $(PYTHON) -m mutmut run && $(PYTHON) -m mutmut results

# golangci-lint at the pinned version, built by this module's Go release;
# scripts/golangci-lint.sh builds it into .tools/bin when PATH has no such
# binary, as CI does, so the pre-push hook needs no PATH setup.
go-lint:
	cd go && test -z "$$(gofmt -l .)" && go vet ./... && ../scripts/golangci-lint.sh run ./...

# On Python 3.12 and later, coverage measures through sys.monitoring
# (COVERAGE_CORE=sysmon), which records the same lines as the default tracer
# in about a quarter less test time. 3.11 has no sys.monitoring, so there
# COVERAGE_CORE stays unset and coverage picks its own core (its C tracer,
# or the Python one where that is not built). A COVERAGE_CORE already in
# the environment wins.
py-test:
	$(call JUNIT_MKDIR,python)
	cd python && if [ -z "$${COVERAGE_CORE:-}" ] && $(PYTHON) -c 'import sys; sys.exit(sys.version_info < (3, 12))'; then \
		COVERAGE_CORE=sysmon; export COVERAGE_CORE; fi && \
		$(PYTHON) -m coverage run -m pytest -q $(PYTEST_JUNIT) && $(PYTHON) -m coverage json -q -o cover.json
	$(PYTHON) scripts/cover.py python python/cover.json python/cover-floors.txt

# The tests, then each package's coverage against its floor.
cover: test
	$(PYTHON) scripts/cover.py go go/cover.out go/cover-floors.txt --report
	$(PYTHON) scripts/cover.py python python/cover.json python/cover-floors.txt --report

# The Python coordinator and worker with the Go ones and mr (#36, #39). py-test
# runs these too, but skips them where Go is missing, as in CI's Python
# jobs; CI's go job runs them here, and MR_REQUIRE_GO makes a skip a
# failure, so the integration is checked on every pull request.
py-e2e:
	$(call JUNIT_MKDIR,python)
	cd python && MR_REQUIRE_GO=1 $(PYTHON) -m pytest -q $(PYTEST_JUNIT) tests/test_coordinator_e2e.py tests/test_interop_e2e.py

py-lint:
	cd python && $(PYTHON) -m ruff format --check . ../scripts ../bench ../.claude ../docs/tests && $(PYTHON) -m ruff check . ../scripts ../bench ../.claude ../docs/tests
