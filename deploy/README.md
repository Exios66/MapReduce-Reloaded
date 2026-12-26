# Deployment

How the cluster is built and run. See [cluster VM](../docs/cluster-vm.md) for
the CPU and memory budgets and the setup of the course VM, and [Docker
topology](../docs/docker-topology.md) for what each container does, the ports
and volumes, and the reasons, written for a reader new to Docker.

| Path | Contents |
| --- | --- |
| [`docker/Dockerfile`](docker/Dockerfile) | A multi-stage build of one small, static, distroless image with the `coordinator`, `worker` and `mr` binaries |
| [`docker/python-worker.Dockerfile`](docker/python-worker.Dockerfile), [`compose/python-workers.yaml`](compose/python-workers.yaml) | An image with Python and both languages' workers, and an override that runs two Go and two Python workers ([ADR 0027](../docs/design/0027-python-worker.md)) |
| [`compose/python-udf.yaml`](compose/python-udf.yaml) | An override that runs the four Go workers in that image, so that they run Python job files ([ADR 0029](../docs/design/0029-job-files-in-both-languages.md)) |
| [`compose/compose.yaml`](compose/compose.yaml) | The Compose project `mapreduce`; [`compose/README.md`](compose/README.md) says what each file in `compose/` is for |
| [`compose/backups-off.yaml`](compose/backups-off.yaml), [`compose/speculation-late.yaml`](compose/speculation-late.yaml) | Overrides of the coordinator's backup policy for the experiments in [`bench/experiments.sh`](../bench/experiments.sh): no backups (E2, E7), and LATE (E7, [ADR 0019](../docs/design/0019-late-speculation.md)) |
| [`compose/soak.yaml`](compose/soak.yaml) | An override for `make soak`: each worker limited to 256 MB, to check that a job larger than that spills to disk and is not killed (#160) |
| [`compose/monitoring/`](compose/monitoring/) | Prometheus's scrape config, and the Grafana provisioning and dashboard |

## Services

| Service | Profile | `mem_limit` | `cpus` | Notes |
| --- | --- | --- | --- | --- |
| `coordinator` | default | 256 MB | — | gRPC on 18770, and the status page and the job API on 18780, both on loopback |
| `worker` | default | 768 MB | 1 | 4 replicas, one per vCPU; scale with `--scale worker=N`; serves `/metrics` on 8081 inside the network |
| `mr` | `tools` | 128 MB | — | Runs one CLI command, e.g. `docker compose ... run --rm mr submit ...` |
| `s3` | `s3` | 256 MB | — | An S3-compatible store (VersityGW) that serves the corpus and keeps output |
| `prometheus`, `grafana` | `monitoring` | 256 MB each | — | At `127.0.0.1:19090` and `127.0.0.1:13000` |

The coordinator, the workers and `mr` see the test corpus at `/corpus` and
job output in the `output` volume at `/out`; `s3` mounts the corpus at
`/data/corpus` and its own output volume, and `prometheus` and `grafana`
mount neither. A container that goes over its limit is killed, and
`make e2e` fails if any was.

## Commands

```sh
make cluster-up       # build and start the coordinator and 4 workers
make e2e              # word count on the cluster, compared with the golden output
make e2e-s3           # the same, with input and output in the s3 profile's store
make monitoring-up    # add Prometheus and Grafana
make cluster-down     # remove this project's containers; keep its volumes
make cluster-clean    # the same, and delete this checkout's volumes
```

The project name `mapreduce` keeps `cluster-down` from touching other
containers on a shared machine.

## Regression checks

`make test` (and therefore `make check`) checks the Compose memory limits
and replica-weighted totals against the VM documentation, Prometheus's
preservation of MapReduce job labels and worker DNS discovery, and Grafana's
provisioned datasources. Go tests also compare dashboard metric names and
legend labels with metrics emitted by the coordinator and worker, including
labels retained by the dashboard's `sum by` aggregations.

Python's development dependencies include PyYAML for these checks. To run
just the deployment checks, use `cd python && python3 -m pytest -q -rs
tests/test_deploy.py`. When Docker Compose is installed, the tests also run
`docker compose config` for the default, `s3`, `monitoring`, `tools` and all
profiles together, plus the backups-off, speculation-late, soak, python-workers and python-udf overrides. These commands do not
start containers or require a Docker daemon. When `promtool` is installed,
its `check config` validates the Prometheus configuration too. Missing
external tools produce explicit pytest skips; the static contract checks
always run. Image builds, non-root runtime checks and a live query through
Prometheus are part of `make e2e`.
