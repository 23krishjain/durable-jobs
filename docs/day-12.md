# Day 12: worker heartbeats

Problem: the queue could tell you how many jobs were queued, but not whether
anything was alive to run them. A stuck or dead worker looked exactly like an
idle one: both show zero running jobs. The metrics endpoint could report a
backlog with no consumer and nothing said so.

What changed
- `heartbeat(worker_id, job_id=None)`: upserts one row per worker with the time
  and the job it holds. One cheap write, no growing history.
- `workers(alive_within=60)`: live workers, newest first, with their age in
  seconds and the job each is running.
- `forget_workers(older_than=)`: explicit cleanup. Nothing is deleted behind a
  worker's back.
- `run_one` and `run_supervised` take an optional `worker_id` and heartbeat
  before the claim, with the job id while they hold it, and again on release, so
  the registry reflects reality rather than intention.
- Metrics gain `durable_jobs_workers_alive`.
- CLI: `heartbeat`, `workers`, `forget-workers`, and `--worker` on both work
  commands. API: `POST /workers/heartbeat`, `GET /workers?alive_within=`.
- 12 new tests (150 total): upsert, job recording, the liveness window, explicit
  cleanup, validation, persistence, the metrics gauge, and both worker paths
  registering themselves.

Decisions worth defending
- Advisory, not enforced. The registry records liveness; it does not gate
  anything. A worker that never heartbeats still works, and a dead worker's job
  is still recovered by lease expiry, exactly as before. Making the heartbeat
  load-bearing would mean a worker that misses one beat loses work it is still
  doing, which is a worse failure than a stale row.
- Age out, do not delete. `workers()` filters by a window and `forget_workers`
  is separate, so an operator reading the table cannot silently lose the history
  of a worker that just went quiet.
- One row per worker, not an event log. The question is "who is alive now", and
  an append-only heartbeat table would grow without bound for no better answer.
- The job id on a heartbeat is validated. A typo would otherwise leave a worker
  pointing at nothing, which is the one thing the registry exists to prevent.

Interview questions this prepares
- Why not infer liveness from leases? A lease says a worker claimed something
  and when it must renew; it says nothing about a worker sitting idle. Both
  questions matter, and only the registry answers the second.
- What happens if two workers use the same id? They overwrite each other's row
  and the registry shows one worker. Ids are the operator's responsibility, and
  the README says the registry does not distribute work by name.

Not done: no enforcement, no per-worker job counts, no history of who ran what
(the job's own attempts column is the record), no automatic forget on a timer,
and no test with two real worker processes heartbeating concurrently.
