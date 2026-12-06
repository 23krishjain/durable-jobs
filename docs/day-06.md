# Day 6: bulk replay and terminal pruning

Problem: dead-letter handling was one job at a time, and terminal jobs lived
in the database forever. An operator recovering from an outage wants to
replay everything dead in one call, and a long-lived database needs a way to
drop old terminal rows.

What changed
- `Queue.replay_all(max_attempts=None)`: every dead job back to queued in one
  transaction; returns how many. Same operator caveat as single replay:
  non-idempotent effects can repeat.
- `Queue.prune(state, older_than=)`: permanently deletes terminal jobs
  (`succeeded`, `dead`, `canceled`) old enough. Deletion is permanent;
  payloads, results and errors are gone.
- New `finished` column: the terminal transition time, set on complete,
  dead-letter, cancel and lease recovery to dead/canceled, cleared on replay.
  Migration adds it nullable; rows written before this column have NULL and
  pruning falls back to `created` for them (documented, tested).
- Surface parity: CLI `replay-all [--max-attempts N]` and
  `prune --state S --older-than SECONDS`; API `POST /jobs/replay-all` and
  `POST /jobs/prune` with the same validation as everything else.
- 10 new tests: finished-timestamp bookkeeping, age and state rules,
  NULL-finished fallback, the migration, endpoint validation.

Interview questions this prepares
- Why a finished column instead of pruning by created? A job created long
  ago can die recently after retries; pruning by created would delete fresh
  failures. finished records when the job actually became terminal.
- Why is prune destructive rather than an archive table? Scope: an operator
  who needs audit history should export before pruning; the README says so.
- Why does replay clear finished? A requeued job is no longer terminal, and
  a stale finished time would let a later prune delete it mid-flight.

Not done: no archive/export before prune, no scheduled automatic pruning,
no pruning of non-terminal stuck jobs (they are handled by lease recovery).
