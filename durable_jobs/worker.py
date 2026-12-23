"""Workers for the allowlisted tasks in tasks.py. No arbitrary code execution."""
import json
import subprocess
import sys
import time

from .queue import CancelRequested, LostLease
from .tasks import TASKS, validate  # noqa: F401  (validate re-exported)


def _fail(queue, job, reason):
    """A configured per-task policy wins; otherwise the worker keeps its own backoff."""
    policy = job['task'] in queue.retry_policies()
    queue.fail(job['id'], job['token'],
               retry_delay=None if policy else min(60, 2 ** (job['attempts'] - 1)),
               reason=reason)


def _beat(queue, worker_id, job_id=None):
    """Optional liveness write. A worker without an id simply is not registered."""
    if worker_id:
        queue.heartbeat(worker_id, job_id=job_id)


def run_one(queue, *, lease_seconds=30, worker_id=None):
    """Run one attempt in this process. No timeout; fine for fast tasks.

    With worker_id, the worker registers itself and names the job it holds, so
    `workers()` and the metrics gauge show that something is actually consuming
    the queue. Without it, nothing is registered."""
    from .tasks import execute
    _beat(queue, worker_id)
    job = queue.claim(lease_seconds=lease_seconds)
    if job is None:
        return None
    _beat(queue, worker_id, job['id'])
    try:
        result = execute(job['task'], json.loads(job['payload']))
    except (ValueError, TypeError, KeyError) as exc:
        _fail(queue, job, '%s: %s' % (type(exc).__name__, exc))
    else:
        queue.complete(job['id'], job['token'], result)
    finally:
        _beat(queue, worker_id)
    return job['id']


def run_supervised(queue, *, lease_seconds=30, task_timeout=10, poll=0.05, worker_id=None):
    """Run one attempt in a child process that can be killed.

    The supervisor renews the lease about every third of lease_seconds, kills the child
    when task_timeout passes (the attempt fails with a TimeoutError reason and follows
    the normal retry/dead-letter path) and kills it when cancellation is requested
    (the job becomes canceled). Returns the job id, or None when idle."""
    _beat(queue, worker_id)
    job = queue.claim(lease_seconds=lease_seconds)
    if job is None:
        return None
    _beat(queue, worker_id, job['id'])
    try:
        return _supervise(queue, job, lease_seconds=lease_seconds,
                          task_timeout=task_timeout, poll=poll)
    finally:
        _beat(queue, worker_id)


def _supervise(queue, job, *, lease_seconds, task_timeout, poll):
    request = json.dumps({'task': job['task'], 'payload': json.loads(job['payload'])})
    proc = subprocess.Popen([sys.executable, '-m', 'durable_jobs.child'], stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    proc.stdin.write(request)
    proc.stdin.close()
    start = last_renew = time.monotonic()
    try:
        while proc.poll() is None:
            now = time.monotonic()
            if now - start > task_timeout:
                proc.kill()
                proc.wait()
                _fail(queue, job, 'TimeoutError: task exceeded %ss' % task_timeout)
                return job['id']
            if now - last_renew >= lease_seconds / 3:
                try:
                    queue.renew(job['id'], job['token'], lease_seconds=lease_seconds)
                except CancelRequested:
                    proc.kill()
                    proc.wait()
                    queue.acknowledge_cancel(job['id'], job['token'])
                    return job['id']
                last_renew = now
            time.sleep(poll)
        out, err = proc.stdout.read(), proc.stderr.read()
        if proc.returncode == 0:
            queue.complete(job['id'], job['token'], json.loads(out))
        else:
            last = (err.strip().splitlines() or ['no error output'])[-1]
            _fail(queue, job, 'ChildError: exit %s: %s' % (proc.returncode, last))
    except LostLease:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        # lease lost: someone else owns the job now; do not touch it
    finally:
        for f in (proc.stdout, proc.stderr):
            f.close()
    return job['id']
