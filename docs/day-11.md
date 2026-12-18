# Day 11: job dependencies

Problem: every job was independent. "Extract this PDF, then build the index from
the result" had to be done by a worker polling the first job, or by an external
scheduler. The queue knew nothing about order.

What changed
- `submit(..., depends_on=[job_id, ...])`: the job cannot be claimed until every
  listed job has `succeeded`. Stored in a `job_deps` table, so the graph survives
  a restart and needs no migration for existing databases.
- `claim` gained a filter (no dependency that is not yet `succeeded`) and a sweep
  (a job whose dependency ended `dead` or `canceled` becomes `dead` with
  `dependency failed`).
- `dependencies(id)` and `dependents(id)`; `get` includes `depends_on`. CLI:
  `submit ... --depends-on JOB_ID`, `deps ID`. API: `depends_on` on `POST /jobs`.
- 10 new tests (138 total): waiting, all-of-several, failed and canceled
  dependencies, recovery by replay, validation, persistence, and token privacy.

Decisions worth defending
- Edges point backwards only. A new job can depend on jobs that already exist,
  never the reverse, so the graph is a DAG by construction and there is no cycle
  check to get wrong. That is a real simplification and it is worth saying out
  loud rather than pretending the queue solves general workflows.
- A failed dependency kills the dependent rather than parking it. Leaving it
  queued would be silent: an operator sees a queued job that never runs and no
  reason why. `dead` is the state that already means "needs a human decision",
  and its error field carries the reason.
- The sweep runs inside `claim`, next to lease-expiry recovery. Both are "state
  that must be repaired before a claim can be trusted", and both need the same
  transaction. No hidden daemon.
- Recovery is two replays, in order: the dependency first, then the dependent.
  Automatic re-queueing of dependents when a dependency is replayed would be a
  cascade nobody asked for, and it would surprise an operator who replayed one
  job to inspect it.

Interview questions this prepares
- Why not store a full DAG with cycle detection? Because edges are only created
  at submit time, pointing at existing jobs, which makes cycles impossible. The
  cost is that you cannot express "A after B" if B is created later; the benefit
  is that the queue cannot deadlock on a cycle it created.
- What happens to a dependent when its dependency is canceled? It dies, with a
  reason. Cancellation is a decision that the work will not happen, so anything
  waiting on it cannot happen either.
- Is this a workflow engine? No. No fan-out limits, no timeouts on waiting jobs,
  no sibling ordering, no partial failure semantics beyond the dependency rule.

Not done: no dependency timeout, no fan-in limits, no automatic dependent retry,
no visualisation of the graph, and no test of very deep chains (the design makes
depth irrelevant, but that is an argument, not a measurement).
