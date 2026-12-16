# Day 10: per-task running caps

Problem: every worker could take any queued job, so a slow or resource-heavy task
could fill every worker slot and starve everything else. Nothing in the queue let
an operator say "at most two of these at a time".

What changed
- `set_task_limit(task, n)`: at most `n` jobs of that task may be in the
  `running` state. `n = 0` or `None` removes the cap. Stored in a `task_limits`
  table, so it survives a restart and needs no migration for existing databases
  (the table is created on open).
- `claim` gained one condition: skip a candidate whose task already has its cap
  of running jobs. The claim therefore returns the next *eligible* job, including
  a job of another task, and returns `None` only when nothing is eligible.
- `task_limits()` and `running_by_task()` for inspection. CLI: `limit-task TASK N`,
  `limits`. API: `GET /limits`, `POST /limits`.
- 11 new tests (128 total): skip-and-run-another, completion freeing a slot,
  expired-lease slot recovery, lowering a cap under running jobs, removal,
  persistence, validation, reporting, and four threads racing for one slot.

Decisions worth defending
- Skip, never block. A capped task that is at its limit must not stop the queue:
  the claim moves to the next eligible job. Blocking would turn one busy task
  into a stalled worker pool.
- The cap check lives inside the claim transaction. Counting running jobs outside
  the transaction and then claiming would let two workers both see "one slot
  free" and both take it. The test with four threads exists to hold that.
- Lowering a cap does not touch running jobs. Killing work in flight is a
  cancellation decision, and cancellation already has its own cooperative path.
- Only running jobs count. Queued jobs, retries and dead jobs never consume a
  slot, so the cap means "concurrent work of this task", not "backlog size".
- This is not a rate limit. It bounds concurrency, not starts per second; the
  separate ratelimit-py project is the right tool for the other thing, and the
  README says so rather than letting the names blur.

Interview questions this prepares
- Why not a global worker count instead? A global cap protects the machine; a
  per-task cap protects one task from another. Queues usually need both, and the
  per-task one is the one that keeps a slow task from eating every worker.
- What breaks if the cap is enforced at submit time instead of claim time? Jobs
  submitted before the cap existed would bypass it, and a cap lowered later would
  only apply to new submissions. Enforcing at claim time makes the cap a property
  of the moment work starts.

Not done: no global concurrency cap, no per-task rate limit over time, no
priority between tasks, no fairness guarantee beyond "skip and move on" (a capped
task's backlog can grow unboundedly, by design).
