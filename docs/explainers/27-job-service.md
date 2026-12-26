# Explainer — The Job Service (#52)

The coordinator runs any number of jobs at once and shares the workers
between them. Clients talk to it with `mr`, with a Python class, or with any
program that can send JSON over HTTP
([ADR 0030](../design/0030-job-service.md)).

## Which job gets the next worker

Workers ask for work, one task at a time. The coordinator looks at the jobs
that have a task this worker can run, and picks:

1. the highest `-priority` (default 0);
2. among those, the job with the fewest attempts running;
3. among those, the one that has waited longest since it was given a worker.

So two jobs of the same priority each get half of the workers, or take turns
with a single one, and when one runs out of tasks the other gets them all. A task that has started is never
stopped for another job. A job is `PENDING` until its first task starts.

| Part | Go | Python |
| --- | --- | --- |
| The choice of a job | `pick` in `go/internal/coordinator/server.go` | `_pick` in `coordinator/server.py` |
| The HTTP API | `go/internal/restapi` | `coordinator/restapi.py` |
| The end of an attempt's log | `go/internal/logs/tail.go` | `logs.py` |
| A client | `go/cmd/mr` (gRPC) | `client.py` (HTTP) |

## The HTTP API

`coordinator -api` serves it at the `-http` address, beside the status page.
Compose does, at `127.0.0.1:18780`.
[`proto/openapi.json`](../../proto/openapi.json) describes every field.

| Request | What it does |
| --- | --- |
| `POST /api/v1/jobs` | Submit a job; the body is a `JobSpec` |
| `GET /api/v1/jobs` | List the jobs |
| `GET /api/v1/jobs/{job_id}` | One job's state, progress and counters |
| `GET /api/v1/jobs/{job_id}/attempts` | Its task attempts, with their errors and logs |
| `POST /api/v1/jobs/{job_id}/cancel` | Cancel it |

```sh
curl -s -H 'Content-Type: application/json' http://127.0.0.1:18780/api/v1/jobs -d '{
  "program": "wordcount", "inputs": ["/corpus/*.txt"], "output": "/data/out/api",
  "num_reduce_tasks": 4, "use_combiner": true, "priority": 1}'
curl -s http://127.0.0.1:18780/api/v1/jobs/job-1
```

An error is `{"error": {"code": "NOT_FOUND", "message": "..."}}`, with the
HTTP status that fits.

From Python:

```python
from mapreduce_reloaded.client import Client

jobs = Client("http://127.0.0.1:18780")
job = jobs.submit("wordcount", "/corpus/*.txt", "/data/out/sdk", num_reduce_tasks=4)
print(jobs.wait(job).counters.values["map.input.records"])
```

A path ending in `.go` or `.py` instead of a program's name sends that job
file. The Compose workers run Python ones with the override
`deploy/compose/python-udf.yaml` ([ADR 0029](../design/0029-job-files-in-both-languages.md)).

## Finding out why a task failed

What a map or reduce function logs goes to its worker's log. The worker also
sends the last 4 KiB with its report, and `mr logs JOB` prints it for every
attempt that failed or logged something:

```text
== map-0.0 on r1-w3: failed after 0.086 s
error: task: user code panicked on record 26: ValueError: no birds
```

The coordinator keeps these in memory: the logs of a job up to 256 KiB, the
first 4 KiB of each error, and only the last 512 attempts. After a restart it
knows only what it has heard since.

## How we know it works

- `jobs_test.go` and `test_coordinator_jobs.py` check each rule of the choice.
  `TestModel` drives up to three jobs with random events, and compares the
  coordinator with a small model.
- `test_two_jobs_share_the_cluster` runs two jobs at once on real processes,
  for each coordinator with Go, Python and mixed workers. It compares both
  outputs with local mode's, and checks from the attempts' times that neither
  job got more workers than its share while both had tasks to start.
- `test_two_jobs_outlive_their_coordinator` kills a coordinator with two jobs
  running and starts the other language's on the same log.
- `restapi_test.go` and `test_restapi.py` send every request that
  `proto/openapi.json` lists, and the errors.

## Questions a reviewer may ask

- **Who may use the API?** Anyone who can reach the port, as with gRPC
  ([ADR 0018](../design/0018-trust-model.md)). So it is off by default, and
  Compose publishes it on the machine itself only.
- **Can a web page in my browser use it?** No. It refuses a request whose
  `Host` names a public site, and one that changes something without the JSON
  content type, which a page may not send to another site.
- **Can a job wait for ever?** Yes, if jobs of a higher priority keep coming,
  or if no worker can run it. The coordinator logs the second case.
