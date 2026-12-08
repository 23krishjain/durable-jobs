# Day 7: archive before prune

Problem: Day 6 pruning is destructive, and the README told operators to
"export first if you need an audit trail" without giving them a way to do it.
An archive command makes the safe workflow the easy one.

What changed
- `Queue.export_terminal(path, state=None, older_than=0)`: matching terminal
  jobs to a JSONL file, oldest first, atomically (temp file + replace).
  Records carry parsed payload/result, finished/created times, trimmed error;
  never the lease token.
- `Queue.prune(..., export_to=PATH)`: archives exactly the rows it is about
  to delete, then deletes them. The export runs first, so a crash between
  the two leaves the jobs in the database with a duplicate archive, never
  lost. With no matches the archive is an empty file, so an operator can
  tell "nothing matched" from "the export never ran".
- CLI: `export OUT.jsonl [--state S] [--older-than SEC]` and
  `prune ... --export OUT.jsonl`.
- API: `GET /jobs/export?state=&older_than=` streams the archive as
  `application/x-ndjson`. Deliberately no `export_to` on the HTTP prune:
  the API is loopback-trusted, but letting a request name a server-side
  file path is a surface this prototype does not need; GET the archive
  first, then POST the prune.
- 7 new tests. Two pre-existing tests turned out order-flaky (fixed clock
  ties `created`, so claim/export order depended on random ids); made
  deterministic by advancing the test clock and claiming in a loop.

Interview questions this prepares
- Why export-then-delete instead of a transaction? A file write cannot join
  a SQLite transaction. Ordering the steps so the safe failure mode wins
  (duplicate archive, jobs kept) is the best available; the docstring says so.
- Why is the API export a GET and the prune a separate POST? Reads are
  idempotent and streamable; the destructive step stays explicit and small.
- Why oldest-first? Archives are append-friendly and diffable; the order is
  documented as created,id, stable across runs of the same database.

Not done: compression, rotation, exporting non-terminal jobs, importing an
archive back (replay is the recovery path, not archive restore).
