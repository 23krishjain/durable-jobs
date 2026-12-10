# Day 8: scheduled (delayed) jobs

Problem: every job was claimable the instant it was submitted. Real queues need
"run this in ten minutes" (a reminder, a retry window, a nightly cleanup). The
only timer in the design was the retry delay, which is an internal backoff, not
a schedule an operator can set.

What changed
- `submit(task, payload, key=, run_at=EPOCH | delay=SECONDS)`: stores the
  earliest time the job may be claimed in a new `run_at` column and sets
  `available` to it. `claim` already filtered on `available`, so the scheduler
  reuses the existing atomic claim path instead of adding a second one.
- `next_available_in()`: seconds until the next queued job may run, `None` when
  nothing is queued. A poller can sleep for that long instead of spinning.
- CLI: `submit ... --delay SECONDS` or `--at 2026-12-10T21:00:00` (local time
  when the string has no offset), and `next`.
- API: `run_at` / `delay` accepted on `POST /jobs`, `GET /jobs/next`.
- Migration: the column is added on open and backfilled to `created` for rows
  written before it existed, so old databases stay claimable immediately.
- 18 new tests (106 total): due times, claim skipping early jobs, due order
  beating submission order, retry after a scheduled failure, cancel while
  waiting, duplicate submits, the immediate/scheduled conflict, validation,
  `next_available_in`, `run_at` in list/export, the pre-column migration, and
  the API round trip.

Decisions worth defending
- `run_at` is the effective earliest claim time, not the raw request. A
  `run_at` in the past is clamped to now rather than rejected, so a caller
  recovering from a clock skew or a late batch still gets a runnable job.
- A duplicate submit never moves an existing schedule. Retrying a request must
  not silently postpone work, so the stored schedule wins. Re-submitting the
  same key as immediate when it is scheduled (or the reverse) is a `Conflict`
  instead of a silent mismatch: the two requests are not the same request.
- Retries keep the normal backoff. A scheduled job that fails at its due time
  retries after `retry_delay`, not at the original `run_at`, which is already in
  the past. `available` is the single source of truth for claimability; `run_at`
  is the schedule of record.
- One-shot only. There is no cron/recurring schedule: a recurring job would need
  its own next-occurrence bookkeeping and a story for missed windows, and a
  half-built version would be worse than none.

Interview questions this prepares
- Why reuse `available` instead of a separate "due" check in the claim query?
  One place decides claimability, so retries, replays and schedules cannot
  disagree, and the existing claim transaction and index stay unchanged.
- What breaks if two workers poll a delayed queue? Nothing about correctness:
  the claim is still one `BEGIN IMMEDIATE` transaction, so a due job goes to
  exactly one worker. Only wasted polls change, which `next_available_in()`
  addresses.

Not done: recurring/cron schedules, a calendar of upcoming runs, priority
ordering, per-queue limits, or any test of behaviour under clock jumps (the
clock is injected in tests, and `run_at` is wall-clock).
