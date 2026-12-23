# Day 13: per-task retry policy

Problem: the retry delay was decided by whoever called `fail()`. The demo worker
had its own exponential backoff, the tests passed a literal, and an operator who
wanted "this task retries slowly" had to change code. The queue knew the job's
attempt count and nothing else about how the task should behave.

What changed
- `set_retry_policy(task, base=1, factor=2, max_delay=60, max_attempts=None)`:
  the wait after attempt n is `base * factor**(n-1)`, capped at `max_delay`.
  Stored per task, so it survives a restart and needs no migration.
- `fail(..., retry_delay=None)` now consults the policy for that job's task. An
  explicit `retry_delay` still wins, and with no policy the delay is the old
  1 second, so existing callers behave exactly as before.
- The demo worker keeps its own exponential backoff when no policy exists and
  defers to the policy when one does, so there is one source of truth per task.
- `retry_policies()` and `clear_retry_policy(task)`. CLI: `retry-policy`,
  `retry-policies`, `clear-retry-policy`. API: `GET /retry-policies`,
  `POST /retry-policies`.
- 12 new tests (164 total): the delay curve and its cap, factor 1 as a constant
  delay, per-task independence, explicit override, the unchanged default,
  clearing, persistence, validation, a job still dying by its own attempt
  budget, and both worker paths.

Decisions worth defending
- The delay belongs to the queue, not the caller. A worker that has to
  reimplement backoff is a worker that will get it wrong, and the queue already
  knows the attempt number the delay depends on.
- Explicit still wins. A caller that knows something the policy cannot (a
  dependency is about to land, an upstream is down) can override one failure
  without changing the policy for every job of that task.
- A policy does not decide death. `max_attempts` on the policy is recorded but
  not applied: a job's attempt budget was fixed at submit time, and letting a
  later policy change kill or extend jobs mid-flight would make an operator's
  edit retroactive. That is a separate decision, not a side effect of setting a
  backoff curve.
- Per task, not per queue. A fast task and a slow external API need different
  curves, and a single global curve would be wrong for one of them.

Interview questions this prepares
- Why not jitter? Jitter matters when many workers retry the same failing
  dependency at once. This is a single-database prototype; adding jitter without
  a thundering-herd measurement would be decoration, and the README says it is
  not there.
- What happens to a job that fails while its policy changes mid-flight? The next
  failure uses the policy as it stands then, because the delay is computed at
  failure time from the stored policy. That is the least surprising reading of
  an operator edit.

Not done: no jitter, no per-job policy override at submit, no cap on total retry
time, and the policy's `max_attempts` is informational only.
