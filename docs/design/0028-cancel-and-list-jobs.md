# ADR 0028: Clients can cancel a job and list jobs

Date: 2026-12-24. Status: accepted. Issue: part of #52.

## Context

The coordinator runs one job at a time and rejects a submission while one is
running. A job submitted by mistake could be ended only by restarting the
coordinator without its log, which also forgets every other job. A client
that lost its job ID could find it only on the status page.

## Decision

1. **`CancelJob` ends the running job.** The coordinator logs `JobCancelled`
   before it changes anything, as for every decision
   ([ADR 0007](0007-write-ahead-log.md)), so a cancel that returns
   `Unavailable` has not happened and one that succeeds survives a restart.
2. **Cancelled is a state of its own**, `JOB_STATE_CANCELLED`, beside
   succeeded and failed, in `mr status` and on the status page.
3. **Cancelling again succeeds**, so a client may retry. A job that ended
   another way is `FailedPrecondition`, and an unknown one `NotFound`.
4. **Workers hear it in their next heartbeat**, through the existing answer
   that names attempts to stop. The job's `_temporary` directory is removed.
   Parts that finished reduce tasks have already committed stay, as they do
   when a job fails.
5. **`ListJobs` returns the jobs the coordinator remembers**, oldest first,
   with state and progress but not counters. `-keep-jobs` bounds it.
6. **`mr cancel JOB` and `mr list` call them.**

## Consequences

- The next job can start as soon as the cancel returns, while workers are
  still stopping the old attempts. The reports of those attempts are ignored,
  and they cannot commit files, even if the next job writes to the same output:
  each job's uncommitted files are in a directory of its own,
  `_temporary/<job>`, which only the coordinator creates and which it removes
  before the cancel returns. There are two limits: a cancel also succeeds if
  that removal fails, which is only logged, and on S3 a commit already under way
  can still land ([ADR 0013](0013-commit-on-object-storage.md)). A coordinator that resumes a job without one, from an
  older version's log, creates it. An older worker still writes to
  `_temporary` itself, where this does not hold, and a newer worker needs a
  coordinator that creates the directory, so upgrade the coordinator first.
- Anyone who can reach the coordinator can cancel any job. That is the trust
  model already in place ([ADR 0018](0018-trust-model.md)): the same client
  could already submit code to run.

## Alternatives rejected

- **Reporting a cancelled job as failed.** A script could not tell a decision
  from an error, and `mr submit -wait` would print a failure without a cause.
- **Holding the output until every old attempt has stopped.** A script that
  cancels a job and submits it again would fail, for as long as user code that
  cannot be stopped goes on running.
- **Removing the finished parts too.** The output directory may hold files
  the job did not write, and a failed job already leaves its parts.
- **A queue of jobs, fair scheduling and a REST API**, the rest of #52. They
  change how tasks are assigned, and came later
  ([ADR 0030](0030-job-service.md)).
