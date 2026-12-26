# Day 14: a claim loop that sleeps on the queue's own clock

Problem: the only ways to run work were `work-once` (one attempt, then exit) and
`work-supervised` (one attempt, then exit). Anything long-lived had to be written
by hand, and the obvious hand-written version polls: sleep a second, try to
claim, repeat. That wastes transactions on an idle queue and adds latency to
every scheduled job, and it duplicates logic the queue already has.

What changed
- `run_loop(queue, worker_id=, supervised=True, idle_sleep=1, max_sleep=30,
  max_jobs=, stop=, lease_seconds=, task_timeout=, sleeper=)`: work until
  stopped, sleeping on `next_available_in()`.
  - Nothing queued: sleep `idle_sleep`.
  - A job due in n seconds: sleep min(n, `max_sleep`), then claim.
  - A job due now: run one attempt.
  - Heartbeats before every wait, so an idle worker stays visible in the
    registry and in the metrics gauge.
- `stop` is an optional callable checked before each wait (what a signal handler
  would set), and `sleeper` is injectable, which is how the tests run in
  milliseconds instead of minutes.
- CLI: `work-loop [--worker ID] [--max-jobs N] [--idle-sleep S] [--max-sleep S]
  [--once]`.
- 8 new tests (172 total): runs and stops at `max_jobs`, idle sleep, sleeping
  exactly until a delayed job is due, the `max_sleep` cap, `stop` before any
  wait, heartbeats while idle, validation, and the supervised default.

Decisions worth defending
- Sleep on the queue, not on a fixed interval. The queue knows when the next job
  can run; a fixed poll interval is a guess that is wrong in both directions.
- Cap the wait at `max_sleep`. A job scheduled two hours out would otherwise put
  the worker to sleep for two hours, unable to notice a stop request, a new
  high-priority job, or a shutdown. Capping trades a few extra wakeups for
  responsiveness, and the cap is configurable.
- Heartbeat while waiting, not only while working. A registry that only sees
  busy workers cannot answer "is anything alive" during a quiet period, which is
  exactly when the question matters.
- The loop runs the same attempt paths as the one-shot commands, so supervised
  and in-process behaviour cannot drift apart.

Interview questions this prepares
- Why not a thread per worker with a condition variable? Because the queue is a
  SQLite database and workers are separate processes; the honest signal is the
  next due time, not an in-process notification. A trigger-based wakeup would be
  a different design with its own failure modes.
- What happens if a job becomes due while the worker is sleeping the idle
  interval? It waits at most `idle_sleep`. That is the cost of not polling the
  database continuously, and it is bounded and stated.

Not done: no signal handling wired into the CLI (the `stop` hook exists for it),
no backpressure when the queue is huge, no worker-count coordination, and no test
with two loops competing over one queue (the claim transaction is already tested
under contention).
