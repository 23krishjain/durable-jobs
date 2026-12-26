# durable-jobs

A small Python background-job queue that keeps job state in SQLite and
recovers abandoned work after a worker's lease expires. Standard library only,
Python3.10+. This is a working first slice, not a completed distributed task
platform or a replacement for Celery/Temporal.

## Why this project

Backend services often accept work that outlives one request or worker.
A crash should not silently lose the job, and duplicate submissions should
not enqueue duplicate jobs. That is the problem explored here.

The public GetCrux backend JD lists Python, Temporal, Celery, Redis and
RabbitMQ, and values debugging race conditions and service failures. Checked
23 November2026: https://www.ycombinator.com/companies/getcrux/jobs/Q7UBlgM-founding-engineer-backend-analytics-getcrux

This project explores the underlying reliability concepts with SQLite. It
does **not** establish experience operating Temporal, Celery or those brokers,
and copies no employer code or private design.

## Run

```sh
python -m unittest discover -s tests -v
python -m durable_jobs --db demo.sqlite3 submit --key example 10 20 30
# Copy the printed job ID, then:
python -m durable_jobs --db demo.sqlite3 work-once
python -m durable_jobs --db demo.sqlite3 status JOB_ID
# A job that must not run yet:
python -m durable_jobs --db demo.sqlite3 submit --key later --task word_count hello --delay 600
python -m durable_jobs --db demo.sqlite3 next
```

Or manage jobs over the loopback JSON API (it never runs attempts; workers
stay separate processes):

```sh
python -m durable_jobs --db demo.sqlite3 serve --port 8080
curl -X POST localhost:8080/jobs -H 'Content-Type: application/json' \
  -d '{"key":"example","task":"sum_numbers","payload":{"numbers":[10,20,30]}}'
curl localhost:8080/jobs/JOB_ID
curl -X POST localhost:8080/jobs/JOB_ID/cancel
curl localhost:8080/counts
curl localhost:8080/metrics   # Prometheus text: queue depth, oldest wait, next due
```

Expected result is `{"total":60}` and state `succeeded`. Resubmitting the same
key/task/canonical JSON/max-attempts returns the same ID. Reusing that key for
a different request raises `Conflict`. No external services, paid APIs or
credentials are needed to run it. Database files contain inputs/results;
keep private data out of demo payloads and Git.

## Implemented

- Persisted states: `queued -> running -> succeeded`, or bounded retry back
to queued, or terminal `dead`.
- Idempotency-key uniqueness enforced inside the database transaction.
- Atomic claim using `BEGIN IMMEDIATE`, short-lived connections and a bounded
busy timeout. Claim and attempt increment commit together.
- Per-attempt lease tokens. Expired or replaced owners cannot acknowledge or
fail a newer attempt, even before another worker reclaims it.
- Expired leases are recovered during the next claim, not by a hidden daemon.
Attempts consume a bounded budget; exhausted jobs become dead on recovery.
- Retry delay persisted as an availability timestamp. The demo worker chooses
bounded exponential delays (1,2,4... up to60seconds); the store accepts an
explicit positive delay.
- `renew` extends a live lease from now; stale owners cannot renew. Long tasks
can heartbeat instead of sizing one big lease.
- Cancellation: a queued job cancels at once (terminal `canceled`). A running
job only gets a `cancel_requested` flag. The owner sees it as `CancelRequested`
on its next `renew` and calls `acknowledge_cancel`. If the owner finishes
first, `complete` wins and the job stays `succeeded`. If the owner dies, the
expired lease goes to `canceled`, not back to the queue. Nothing is killed
forcibly. `python -m durable_jobs --db PATH cancel ID` is the CLI form.
- Dead-letter handling: `fail(..., reason=)` stores a trimmed (500 char) failure
reason, `list_jobs(state)` and `counts()` give summaries without payloads or
tokens, and `replay(id)` moves a **dead** job back to queued with a fresh
attempt budget (optionally a new one) and a `replays` counter. Other states
cannot be replayed. Replay is an operator decision: if the task's effect is not
idempotent it can run again. CLI: `list [--state S]`, `counts`, `replay ID`.
- Bulk and retention operations: `replay_all(max_attempts=None)` replays every
dead job in one transaction (same non-idempotency caveat), and
`prune(state, older_than=)` permanently deletes terminal jobs (`succeeded`,
`dead`, `canceled`) old enough. Terminal jobs carry a `finished` timestamp;
pruning uses it, falling back to `created` for rows written before the column
existed. Deletion is permanent. Archiving is built in:
`export_terminal(path, state, older_than=)` writes matching terminal jobs to a
JSONL file (parsed payload/result, finished time, trimmed error, never lease
tokens), and `prune(..., export_to=PATH)` archives exactly the rows it is
about to delete first, so a crash between leaves a duplicate archive, never a
lost job. CLI: `replay-all`, `export OUT.jsonl [--state S] [--older-than SEC]`,
`prune --state S --older-than SECONDS [--export OUT.jsonl]`. API: `POST /jobs/replay-all`,
`POST /jobs/prune`, `GET /jobs/export`.
- Scheduled (delayed) jobs: `submit(..., run_at=EPOCH)` or `submit(..., delay=SECONDS)`
sets the earliest time a worker may claim the job; `available` is set to that
time, so a delayed job is skipped by `claim` until it is due and retries after a
failed run use the normal retry delay rather than waiting for the schedule again.
A duplicate submit of the same key never moves an existing schedule, and
re-submitting a key as immediate when it is scheduled (or the reverse) raises
`Conflict`. `next_available_in()` reports the seconds until the next queued job
may run (`None` when nothing is queued), so a poller can sleep instead of
spinning. CLI: `submit ... --delay SECONDS` or `submit ... --at 2026-12-10T21:00:00`
(local time when no offset is given), `next`. API: `run_at`/`delay` on
`POST /jobs`, `GET /jobs/next`.
- Per-task retry policy: `set_retry_policy(task, base=1, factor=2, max_delay=60,
  max_attempts=None)` makes the wait after a failed attempt a property of the
queue instead of the caller: the delay after attempt n is `base * factor**(n-1)`,
capped at `max_delay`. `fail(..., retry_delay=None)` uses it; an explicit
`retry_delay` still wins, and with no policy the delay stays the old 1 second.
The demo worker keeps its own exponential backoff when no policy is set and
defers to the policy when one is. A policy does not change when a job dies: the
job's own `max_attempts` still decides that, and the policy's `max_attempts`
field is recorded for reference only. CLI: `retry-policy TASK [--base --factor
--max-delay --max-attempts]`, `retry-policies`, `clear-retry-policy TASK`. API:
`GET /retry-policies`, `POST /retry-policies`.
- Claim loop: `run_loop(queue, worker_id=, supervised=True, idle_sleep=1, max_sleep=30,
  max_jobs=, stop=)` works until stopped and sleeps on the queue's own due time
  instead of polling: `next_available_in()` says how long until the next job can
  run, the wait is capped by `max_sleep` so a job scheduled hours away does not
  stop the worker noticing `stop()`, and an empty queue falls back to
  `idle_sleep`. It heartbeats before each wait, so an idle worker still looks
  alive. CLI: `work-loop [--worker ID] [--max-jobs N] [--idle-sleep S]
  [--max-sleep S] [--once]`.
- Worker registry: `heartbeat(worker_id, job_id=None)` upserts one row per
worker with the job it currently holds, so an operator can answer "is anything
consuming this queue, and what is it running". `workers(alive_within=60)` returns
the live ones with their age in seconds; `forget_workers(older_than=)` is the
explicit cleanup, because nothing is deleted behind a worker's back. `run_one`
and `run_supervised` take an optional `worker_id` and heartbeat before the claim,
with the job id while they hold it, and again when they release it. The registry
is advisory: a worker that stops heartbeating ages out of the list, but its job
lease still expires on its own, so a dead worker is recovered by the lease path
whether or not anyone cleans the registry. CLI: `heartbeat WORKER [--job ID]`,
`workers [--alive-within S]`, `forget-workers [--older-than S]`, and `--worker`
on `work-once` / `work-supervised`. API: `POST /workers/heartbeat`,
`GET /workers?alive_within=`.
- Job dependencies: `submit(..., depends_on=[job_id, ...])` keeps a job
unclaimable until every listed job has `succeeded`. Edges can only point at jobs
that already exist, so the graph is a DAG by construction and no cycle check is
needed. A dependency that ends `dead` or `canceled` can never succeed, so the
next `claim` marks the dependent `dead` with a `dependency failed` error instead
of leaving it queued forever with no explanation. Replay the dependency first,
then the dependent, to recover. `dependencies(id)` and `dependents(id)` show both
directions; `get` includes `depends_on`. CLI: `submit ... --depends-on JOB_ID`
(repeatable), `deps ID`. API: `depends_on` on `POST /jobs`.
- Per-task running caps: `set_task_limit(task, n)` keeps at most `n` jobs of
that task in the `running` state. A job of a capped task is skipped while the
cap is reached, so `claim` returns the next eligible job (another task) instead
of blocking or returning nothing; `claim` returns `None` only when no eligible
job exists. The check is in the same `BEGIN IMMEDIATE` transaction as the claim,
so two workers cannot both take the last slot, and an expired lease frees its
slot when the next claim reaps it. Lowering a cap never stops running jobs, it
only stops new ones. `n = 0` or `None` removes the cap. CLI: `limit-task TASK N`
and `limits`. API: `GET /limits`, `POST /limits` with `{"task": ..., "limit": n}`.
This is a concurrency cap, not a rate limit: nothing here limits starts per
second, and `ratelimit-py` is the separate project for that.
- Read-only metrics: `metrics()` returns per-state counts, the age of the oldest
queued job, the seconds until the next queued job may be claimed, and the
database file size, and how many workers heartbeated recently.
`durable_jobs/metrics.py` renders them in the Prometheus
text format with no client library, and `GET /metrics` serves that text
(`text/plain; version=0.0.4`). Aggregates only: no job ids, payloads, results or
error text are exported, so nothing in the exposition can leak job content, and
no label escaping is needed because every label value is a fixed state name.
A gauge is omitted, not zeroed, when there is no queued job: "nothing queued" is
not the same statement as "waited zero seconds". CLI: `metrics`.
- Older databases upgrade in place (new state, `cancel_requested`, `replays`,
`finished`, `run_at`; tested).
- Three allowlisted deterministic tasks (`durable_jobs/tasks.py`): `sum_numbers`,
`word_count` (text up to 100,000 chars) and `pause` (sleeps up to 30 s, a stand-in
for slow work). No arbitrary import, shell, network or user-supplied code execution.
`work-once` runs one attempt in-process with no timeout.
- Supervised worker (`run_supervised`, CLI `work-supervised [--timeout S] [--lease S]`):
runs the attempt in a child process, renews the lease about every third of its length,
and kills the child on a per-attempt timeout (the attempt fails with a `TimeoutError`
reason and follows the normal retry/dead-letter path) or when cancellation is
requested (job becomes `canceled`). A child that exits non-zero is recorded as a
`ChildError` failure. If the lease is lost the child is killed and the job is left
alone. Submit with `submit --task pause --key K 20`.
- Loopback-only JSON HTTP API (`serve --port`, stdlib): `POST /jobs`
(validated submit, idempotent by key), `GET /jobs/ID`, `GET /jobs?state=&limit=`,
`GET /counts`, `GET /jobs/export`, `GET /jobs/next`, `GET /metrics`,
`GET /limits`, `POST /limits`, `GET /workers`, `POST /workers/heartbeat`,
`GET /retry-policies`, `POST /retry-policies`,
`POST /jobs/ID/cancel`, `POST /jobs/ID/replay`,
`POST /jobs/replay-all`, `POST /jobs/prune`. Binds 127.0.0.1
only, no auth or TLS, 256KiB body cap, strict JSON (NaN/Infinity rejected),
unknown fields rejected. Errors are static type names plus validator messages;
unknown ids are 404 without echoing the id. The API manages job records only:
no route runs an attempt, so a stuck task cannot wedge a request.
- Tests for concurrency, retries, stale owners, deduplication, persistence and
an actual subprocess exit after claiming, followed by recovery on restart.

## Guarantees and non-guarantees

Submission deduplication is **not exactly-once execution**. Attempts are
at-least-once after recovery: a worker may do its external side effect and die
before acknowledgement. Lease tokens fence this database's acknowledgements,
not a payment/email/other external system. Such effects need their own
idempotency protocol or transactional outbox. No external side effects are
implemented here.

SQLite serializes writers. This is a local single-database prototype, not a
broker distributed over hosts. Concurrency tests show correctness for their
specific contenders, not throughput, scalability or full fault tolerance.
No power-loss, disk corruption, network filesystem or clock-jump test is
claimed. Wall-clock changes affect leases; jobs longer than their lease can
be retried unless the worker renews. Cancellation is cooperative with the plain API: a worker
that never renews learns of it only when its lease expires. The supervised worker
kills its child on cancel, but a task's already-performed external effects are not undone
(none exist here). Supervised timing tests use the real clock and short sleeps; they
check behaviour, not precision, and the supervisor polls every 50 ms.

The HTTP API is loopback-only with no authentication, rate limiting or TLS;
exposing it to a network would let anyone submit or cancel, replay or prune
jobs. It adds no new execution capability: workers remain separate CLI
processes. Pruning is manual and destructive; archiving is a separate export
step (JSONL, oldest first) or the prune `--export` flag, not an automatic
archive table. The API export is a streaming GET (`/jobs/export`,
`application/x-ndjson`); the HTTP prune takes no server-side file path on
purpose. The worker registry is advisory: it records liveness, it does not
enforce it, so nothing stops a worker that never heartbeats, and nothing here
distributes work across workers by name. Dependencies are one level of gating,
not a workflow engine: no
fan-out limits, no timeout on a waiting job, no automatic retry of a dependent
when its dependency is replayed, and no ordering between siblings.
Delayed jobs are one-shot: there is no recurring/cron schedule,
calendar of future runs or priority queue. The metrics endpoint is a gauge
snapshot for a local scraper, not a metrics pipeline: no histograms, no
per-task labels, no retention, and nothing here has been run against a real
Prometheus server. Still no compression/rotation, importing archives back,
automatic heartbeat thread, alerting or production deployment yet. Dead jobs can be
inspected with status. A stuck process is recovered after its lease expires
and another claim runs. The migrations are Day-1 to Day-2 and the incremental
columns since (`replays`, `finished`).

## Evidence

`python -m unittest discover -s tests -v` runs 172 tests without dependencies.
The subprocess recovery test uses an actual child process that exits with
code23 after claiming. A deterministic injected clock moves past expiry
without a flaky sleep. Concurrent claims/submissions use independent SQLite
connections across threads, plus a separate eight-process claim check. These are correctness checks, not benchmarks.

See `docs/day-01.md` for tradeoffs and interview questions. No forecast
performance numbers or unimplemented capabilities are presented as results.

## Technical sources

- SQLite transaction/locking semantics: https://www.sqlite.org/lang_transaction.html
- Celery task/idempotency background: https://docs.celeryq.dev/en/stable/userguide/tasks.html

Project code is MIT licensed. SQLite/Python licenses are separate.
