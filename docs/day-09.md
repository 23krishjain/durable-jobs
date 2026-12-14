# Day 9: a metrics endpoint you can actually scrape

Problem: the only way to see queue state was to ask (`counts`, `list`) or read
the SQLite file. Nothing to point a scraper at, and no way to see the two things
that matter operationally: how long the oldest queued job has been waiting, and
when the next job is due.

What changed
- `Queue.metrics()`: per-state counts, `oldest_queued_seconds`,
  `next_due_seconds`, `database_bytes`. One transaction, aggregates only.
- `durable_jobs/metrics.py`: renders that dict in the Prometheus text exposition
  format. No client library, no dependency, ~40 lines.
- `GET /metrics` on the loopback API, `text/plain; version=0.0.4; charset=utf-8`.
- CLI: `python -m durable_jobs --db PATH metrics` prints the same text, so the
  format can be inspected without starting the server.
- 11 new tests (117 total): exposition format, plain-decimal numbers, family
  headers, the omitted-sample case, gauge values under an injected clock, and
  two tests that assert job content never appears in the output.

Decisions worth defending
- Aggregates only. No job ids, payloads, results or error strings reach the
  exposition. That is a privacy decision first (payloads are user data) and a
  formatting decision second: with only fixed state names as label values there
  is no escaping to get wrong.
- A gauge is omitted rather than zeroed when nothing is queued. `0` would claim
  the oldest queued job has waited zero seconds, which is a different statement
  from "there is no queued job". Prometheus accepts a family with no samples.
- `next_due_seconds` is 0 when a job is due now, which is why the queued count
  is exported alongside it: the two together distinguish "due now" from
  "nothing queued".
- `database_bytes` comes from the file, not from SQLite's page accounting: it is
  the number an operator cares about on disk, and it needs no query.

Interview questions this prepares
- Why not label by task or state transition? Task names are caller-supplied, so
  they are unbounded label values: that is the classic way to blow up a
  Prometheus instance. Fixed state names only.
- Why a gauge snapshot instead of counters? The queue keeps no attempt or
  completion counter, so a counter here would have to be invented and would
  reset on restart. Gauges computed from the tables cannot drift from the data.

Not done: histograms or latency percentiles, per-task labels, retention,
alerting rules, and no test against a real Prometheus server (only the text
format and its shape are tested).
