# Day 3: dead-letter inspection and replay

- Failure reasons are stored (exception type and message for bad payloads,
  `lease expired` for crashed owners) so a dead job explains itself.
- `replay` only accepts `dead`; it resets attempts, bumps `replays`, clears any
  cancel flag and keeps the old error visible until the next attempt.
- Old owners stay fenced: a token from before the replay cannot complete the
  job (tested with an expired-then-replayed job).
- Two concurrent replays serialise: one succeeds, one gets Conflict (tested).
- 15 new tests, 50 total. Limits: no bulk replay, retention, alerting or API.

Questions to be able to answer: why reset attempts on replay? Why only dead?
What can go wrong replaying a non-idempotent task?

Next: a typed HTTP/CLI contract for submit/status/cancel/replay, or a second
allowlisted task with a real timeout.
