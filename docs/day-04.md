# Day 4: timeouts through a killable child process

Problem: a lease only protects against dead workers. A worker that is alive but stuck
keeps renewing forever, and Python cannot safely stop a thread. So long-running work
runs in a child process the supervisor can kill.

What changed
- `tasks.py` holds the allowlist (`sum_numbers`, `word_count`, `pause`) with bounded validation.
- `child.py` runs one task from stdin and prints JSON.
- `run_supervised` claims, starts the child, renews the lease on a timer, and handles
  three exits: success, timeout (kill, fail with reason), cancel (kill, acknowledge).

Interview questions this prepares
- Why a process and not a thread? A process can be killed; a thread cannot.
- What if the supervisor dies? The child is orphaned and the lease expires, so the job is reclaimed. The orphan may keep running (not handled; at-least-once still holds).
- Why does a timeout consume an attempt? Same budget as any failure, so a poison job reaches dead letter.

Not done: no resource limits on the child (memory/CPU), no orphan cleanup, no process groups.
