# Day 5: a typed HTTP contract over the queue

Problem: until now the only interface was the CLI and the Python API. Any local
dashboard or second process would have to open the SQLite file itself and
re-implement the validation rules. A thin HTTP layer gives the queue one typed
front door without adding a framework.

What changed
- `durable_jobs/server.py` (stdlib `http.server`, loopback only): `POST /jobs`,
  `GET /jobs/ID`, `GET /jobs?state=&limit=`, `GET /counts`,
  `POST /jobs/ID/cancel`, `POST /jobs/ID/replay`. CLI: `serve --port`.
- All queue validation is reused, not duplicated: `tasks.validate` and
  `Queue.submit`'s idempotency rules decide 400 vs 409. Unknown ids are 404
  without echoing the id; lease tokens never appear in responses.
- Strict input handling: 256KiB body cap read with a declared length, JSON
  with NaN/Infinity rejected (neither is valid JSON nor storable in the queue's
  canonical form), unknown request fields rejected, blank query values treated
  as errors instead of silent defaults.
- The API never runs attempts. Workers stay separate processes, so a stuck or
  slow task cannot block an HTTP request, and the server holds no lease tokens.

Interview questions this prepares
- Why not let `POST /jobs` also run the job? Mixing management and execution
  couples request latency to task time and hides the retry/lease semantics.
- Why is submit a 201 even when the key dedupes? The idempotency contract is
  "same request, same job"; the client asked for the job to exist, and it does.
- What would break first if this were exposed to a network? No auth, no rate
  limiting, no TLS: anyone could submit or cancel. It binds loopback for that
  reason, and the README says so.

Not done: no authentication/TLS (loopback trusted deployment only), no bulk
replay, no worker management endpoints, no OpenAPI schema.
