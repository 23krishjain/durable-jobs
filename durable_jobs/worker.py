"""Workers for the allowlisted tasks in tasks.py. No arbitrary code execution."""
import json
import subprocess
import sys
import time

from .queue import CancelRequested, LostLease
from .tasks import TASKS, validate  # noqa: F401  (validate re-exported)


def run_loop(queue, *, worker_id=None, supervised=True, idle_sleep=1.0, max_sleep=30.0,
             max_jobs=None, stop=None, lease_seconds=30, task_timeout=10, sleeper=None):
    """Work until stopped, sleeping on the queue's own due time instead of polling.

    A worker that loops on `run_one` has to choose a poll interval: too short
    burns CPU and database transactions on an idle queue, too long adds latency
    to every job. `next_available_in()` answers the question directly, so this
    loop sleeps exactly until the next job is due, capped by `max_sleep` so a
    job scheduled hours away does not stop the worker from noticing `stop()`,
    and falls back to `idle_sleep` when the queue is empty.

    Returns the number of attempts it ran. `stop` is an optional callable
    checked before each wait, which is what makes the loop testable and what a
    signal handler would set. `sleeper` is injectable for the same reason; it
    defaults to time.sleep.
    """
    if max_jobs is not None and (type(max_jobs) is not int or max_jobs < 1):
        raise ValueError('max_jobs must be a positive integer or None')
    for value, name in ((idle_sleep, 'idle_sleep'), (max_sleep, 'max_sleep')):
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
            raise ValueError(name + ' must be positive')
    sleep = sleeper or time.sleep
    run = run_supervised if supervised else run_one
    kwargs = {'lease_seconds': lease_seconds, 'worker_id': worker_id}
    if supervised:
        kwargs['task_timeout'] = task_timeout
    done = 0
    while True:
        if stop is not None and stop():
            return done
        if max_jobs is not None and done >= max_jobs:
            return done
        # Stay visible while waiting: an idle worker that never heartbeats looks
        # dead in the registry and in the metrics gauge.
        _beat(queue, worker_id)
        wait = queue.next_available_in()
        if wait is None:
            sleep(idle_sleep)
            continue
        if wait > 0:
            sleep(min(wait, max_sleep))
            continue
        if run(queue, **kwargs) is not None:
            done += 1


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
