# ADR 0030: Several jobs at once, shared by priority, and a job API over HTTP

Date: 2026-12-24. Status: accepted. Issue: #52.

## Context

The coordinator ran one job at a time and refused another
([ADR 0028](0028-cancel-and-list-jobs.md) records why the rest was left). #52
asks for a job service: a queue of jobs with a fair share and priorities, a
REST API with an OpenAPI description to submit, list, inspect and cancel jobs
and to fetch their logs and counters, and a Python client. How a job's code
reaches the workers is [ADR 0029](0029-job-files-in-both-languages.md).

## Decision

**Scheduling**

1. **Every submitted job runs.** There is no limit and no separate queue: a
   job that no worker has time for is `PENDING`, until its first task starts.
2. **A free worker goes to the job with the highest priority** that has a task
   the worker can run (`mr submit -priority N`, default 0). **Among equals it
   goes to the one with the fewest attempts running**, then to the one that
   has waited longest since it was given a worker. That is a fair share of the
   workers, without weights to set, and with more jobs than workers the jobs
   take turns.
3. **Running tasks are never stopped for another job.** A new job waits for
   some of them to end, which are short (§3.5), and for as long as jobs of a
   higher priority have tasks to start.
4. **Backup attempts start only once no job has a task left to start** (§3.6).
   LATE's cap on them is for each job.
5. **Two running jobs may not have the same output directory**, by any name or
   link that the coordinator can see through. The second is refused with
   `AlreadyExists`. No output may be inside a `_temporary` directory, which the
   job that writes above it deletes when it ends.
6. **The write-ahead log says which rules it was written under**, as before
   ([ADR 0007](0007-write-ahead-log.md)). Assignments are logged, so a restart
   repeats them and does not choose again. The log also holds the
   `-max-task-failures` a job was submitted under, which the job keeps:
   otherwise a restart with a higher limit would revive a failed job, whose
   output another may have taken. Either coordinator resumes the other's jobs.

**The API**

1. **`coordinator -api` serves it beside the status page**, under
   `/api/v1/jobs`. [`proto/openapi.json`](../../proto/openapi.json) describes
   it. Tests of both coordinators compare their routes with it, and Python's
   its schemas with the messages. The bodies are the JSON form of the gRPC
   messages, so the two APIs cannot drift apart. `mr` calls the same methods
   over gRPC.
2. **A worker sends the end of an attempt's log with its report**, at most
   4 KiB of what user code logged. The coordinator keeps up to 256 KiB for a
   job, the newest ones, in memory only. (Its write-ahead log does hold other
   data of users: job specs with their job files, and the errors of failed
   attempts.) `mr logs JOB` and `/api/v1/jobs/JOB/attempts` show it, with the
   first 4 KiB of each attempt's error, for the job's last 512 attempts.
3. **It is off by default, because it has no authentication**, as gRPC has
   none ([ADR 0018](0018-trust-model.md)). Compose turns it on and publishes
   it on `127.0.0.1` only.
4. **A web page cannot use it through a visitor's browser.** Browsers do reach
   `127.0.0.1`, unlike gRPC. So a request that changes something must have the
   content type `application/json`, which a page may not send to another site
   without leave, and the `Host` header must be an address, a name without a
   dot, or the coordinator's own, which stops DNS rebinding.
5. **`mapreduce_reloaded.client.Client` is the Python client.** It needs only
   the standard library and protobuf.

## Consequences

- Two jobs run at once and each gets half of the workers;
  `test_two_jobs_share_the_cluster` checks that from the attempts of real
  clusters, in every mix of coordinators and workers.
- A stream of high-priority jobs can starve one of a lower priority. That is
  what a priority means here; cancel the job, or submit it with a higher one.
- A share counts attempts, not time: a job with long tasks gets more CPU than
  one with short ones.
- After a restart, `mr logs` shows only what the coordinator has heard since.
- A coordinator from before this change cannot read the log once this one has
  accepted a job, even one that has ended. To go back, let the jobs finish or
  cancel them, and start the old coordinator with an empty `-data-dir`: the
  outputs stay, and only the history of jobs is left behind.
- Cleaning up an ended job's output waits for the storage under the
  coordinator's lock, and the other jobs wait with it. On a local disk it
  gives up after 10 s; slow S3 requests can take longer.
- Forgetting an ended job rewrites the log ([ADR 0007](0007-write-ahead-log.md)),
  which holds the lock for longer while a job of very many tasks runs.

## Alternatives rejected

- **First in, first out.** Simple, and one long job would hold up every short
  one.
- **Weighted shares, quotas for each user, and preemption.** There are no
  users to tell apart without authentication.
- **gRPC-Gateway, or a separate service in front of the coordinator.** The
  first generates Go only, and Python would need its own. The second adds a
  process, and nothing for it to do.
- **Keeping full logs in shared storage.** The workers' own logs have them. The
  end of an attempt's is what explains a failure.
