import argparse
from datetime import datetime
import json
from .queue import Queue
from .worker import run_one, run_supervised, validate


def parse_at(text):
    """ISO 8601 to epoch seconds. A time without an offset is read as local time."""
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        raise SystemExit('--at must be an ISO 8601 time such as 2026-12-10T21:00:00')
    if parsed.tzinfo is None:
        parsed = parsed.astimezone()
    return parsed.timestamp()


def main():
    parser = argparse.ArgumentParser(description='Local SQLite durable job queue demo')
    parser.add_argument('--db', default='jobs.sqlite3')
    sub = parser.add_subparsers(dest='command', required=True)
    submit = sub.add_parser('submit')
    submit.add_argument('--key', required=True)
    submit.add_argument('--task', default='sum_numbers', choices=['sum_numbers', 'word_count', 'pause'])
    submit.add_argument('values', nargs='*', help='ints for sum_numbers, words for word_count, one number of seconds for pause')
    submit.add_argument('--delay', type=float, metavar='SECONDS',
                        help='Do not run before this many seconds from now')
    submit.add_argument('--at', metavar='ISO8601',
                        help='Do not run before this local time, e.g. 2026-12-10T21:00:00')
    submit.add_argument('--depends-on', action='append', metavar='JOB_ID', default=None,
                        help='Only claim this job after JOB_ID succeeded (repeatable)')
    status = sub.add_parser('status')
    status.add_argument('id')
    cancel = sub.add_parser('cancel')
    cancel.add_argument('id')
    wo = sub.add_parser('work-once')
    wo.add_argument('--worker', help='Register this worker id with a heartbeat')
    sup = sub.add_parser('work-supervised')
    sup.add_argument('--timeout', type=float, default=10)
    sup.add_argument('--lease', type=float, default=30)
    sup.add_argument('--worker', help='Register this worker id with a heartbeat')
    loop = sub.add_parser('work-loop', help='Work until stopped, sleeping on the next due time')
    loop.add_argument('--worker')
    loop.add_argument('--max-jobs', type=int)
    loop.add_argument('--idle-sleep', type=float, default=1.0)
    loop.add_argument('--max-sleep', type=float, default=30.0)
    loop.add_argument('--lease', type=float, default=30)
    loop.add_argument('--timeout', type=float, default=10)
    loop.add_argument('--once', action='store_true', help='Single-process attempts, no child supervision')
    sub.add_parser('counts')
    sub.add_parser('next', help='Seconds until the next queued job may be claimed')
    sub.add_parser('metrics', help='Prometheus text exposition of queue gauges')
    lim = sub.add_parser('limit-task', help='Cap how many jobs of one task may run at once')
    lim.add_argument('task')
    lim.add_argument('running_limit', type=int, help='1-1000, or 0 to remove the cap')
    sub.add_parser('limits', help='Show task caps and how many jobs of each task are running')
    rp = sub.add_parser('retry-policy', help='Set a per-task backoff policy')
    rp.add_argument('task')
    rp.add_argument('--base', type=float, default=1.0)
    rp.add_argument('--factor', type=float, default=2.0)
    rp.add_argument('--max-delay', type=float, default=60.0)
    rp.add_argument('--max-attempts', type=int)
    sub.add_parser('retry-policies', help='Show the retry policies that are set')
    crp = sub.add_parser('clear-retry-policy', help='Remove a task retry policy')
    crp.add_argument('task')
    hb = sub.add_parser('heartbeat', help='Record that a worker is alive')
    hb.add_argument('worker_id')
    hb.add_argument('--job', help='Job id this worker is running')
    wk = sub.add_parser('workers', help='Workers that heartbeated recently')
    wk.add_argument('--alive-within', type=float, default=60)
    fw = sub.add_parser('forget-workers', help='Delete worker rows not seen recently')
    fw.add_argument('--older-than', type=float, default=60)
    deps = sub.add_parser('deps', help='Show what a job waits for, and what waits for it')
    deps.add_argument('id')
    lst = sub.add_parser('list')
    lst.add_argument('--state')
    lst.add_argument('--limit', type=int, default=50)
    replay = sub.add_parser('replay')
    replay.add_argument('id')
    replay.add_argument('--max-attempts', type=int)
    rall = sub.add_parser('replay-all', help='Replay every dead job')
    rall.add_argument('--max-attempts', type=int)
    prune = sub.add_parser('prune', help='Permanently delete old terminal jobs')
    prune.add_argument('--state', required=True, choices=['succeeded', 'dead', 'canceled'])
    prune.add_argument('--older-than', type=float, required=True,
                       help='Seconds since the job finished (or was created, for pre-Day-6 rows)')
    prune.add_argument('--export', metavar='JSONL',
                       help='Archive the matching jobs to this file before deleting')
    exp = sub.add_parser('export', help='Write terminal jobs to a JSONL file, oldest first')
    exp.add_argument('out', metavar='JSONL')
    exp.add_argument('--state', choices=['succeeded', 'dead', 'canceled'])
    exp.add_argument('--older-than', type=float, default=0)
    serve = sub.add_parser('serve', help='Loopback-only JSON API (manages jobs, never runs attempts)')
    serve.add_argument('--port', type=int, default=8080)
    args = parser.parse_args()
    queue = Queue(args.db)
    if args.command == 'submit':
        if args.task == 'sum_numbers':
            payload = {'numbers': [int(v) for v in args.values]}
        elif args.task == 'word_count':
            payload = {'text': ' '.join(args.values)}
        else:
            if len(args.values) != 1:
                parser.error('pause takes exactly one number of seconds')
            payload = {'seconds': float(args.values[0])}
        validate(args.task, payload)
        if args.delay is not None and args.at is not None:
            parser.error('give --delay or --at, not both')
        run_at = parse_at(args.at) if args.at else None
        print(queue.submit(args.task, payload, key=args.key, run_at=run_at, delay=args.delay,
                           depends_on=args.depends_on))
    elif args.command == 'status':
        print(json.dumps(queue.get(args.id), indent=2))
    elif args.command == 'work-loop':
        from .worker import run_loop
        print(json.dumps({'attempts': run_loop(
            queue, worker_id=args.worker, supervised=not args.once,
            idle_sleep=args.idle_sleep, max_sleep=args.max_sleep,
            max_jobs=args.max_jobs, lease_seconds=args.lease,
            task_timeout=args.timeout)}))
    elif args.command == 'counts':
        print(json.dumps(queue.counts()))
    elif args.command == 'limit-task':
        queue.set_task_limit(args.task, args.running_limit)
        print(json.dumps({'limits': queue.task_limits()}))
    elif args.command == 'retry-policy':
        queue.set_retry_policy(args.task, base=args.base, factor=args.factor,
                               max_delay=args.max_delay, max_attempts=args.max_attempts)
        print(json.dumps({'policies': queue.retry_policies()}, indent=2))
    elif args.command == 'retry-policies':
        print(json.dumps({'policies': queue.retry_policies()}, indent=2))
    elif args.command == 'clear-retry-policy':
        print(json.dumps({'cleared': queue.clear_retry_policy(args.task)}))
    elif args.command == 'heartbeat':
        print(json.dumps(queue.heartbeat(args.worker_id, job_id=args.job)))
    elif args.command == 'workers':
        print(json.dumps({'workers': queue.workers(alive_within=args.alive_within)}, indent=2))
    elif args.command == 'forget-workers':
        print(json.dumps({'forgotten': queue.forget_workers(older_than=args.older_than)}))
    elif args.command == 'deps':
        print(json.dumps({'depends_on': queue.dependencies(args.id),
                          'dependents': queue.dependents(args.id)}, indent=2))
    elif args.command == 'limits':
        print(json.dumps({'limits': queue.task_limits(),
                          'running': queue.running_by_task()}, indent=2))
    elif args.command == 'metrics':
        from .metrics import render
        print(render(queue.metrics()), end='')
    elif args.command == 'next':
        print(json.dumps({'next_in_seconds': queue.next_available_in()}))
    elif args.command == 'list':
        print(json.dumps(queue.list_jobs(args.state, limit=args.limit), indent=2))
    elif args.command == 'replay':
        queue.replay(args.id, max_attempts=args.max_attempts)
        print('queued')
    elif args.command == 'replay-all':
        print(json.dumps({'replayed': queue.replay_all(max_attempts=args.max_attempts)}))
    elif args.command == 'prune':
        print(json.dumps({'pruned': queue.prune(args.state, older_than=args.older_than,
                                                export_to=args.export)}))
    elif args.command == 'export':
        print(json.dumps({'exported': queue.export_terminal(args.out, args.state,
                                                            older_than=args.older_than)}))
    elif args.command == 'cancel':
        print(queue.cancel(args.id))
    elif args.command == 'serve':
        from .server import main as serve_main
        return serve_main(['--db', args.db, '--port', str(args.port)])
    elif args.command == 'work-supervised':
        print(run_supervised(queue, lease_seconds=args.lease, task_timeout=args.timeout,
                             worker_id=args.worker) or 'idle')
    else:
        print(run_one(queue, worker_id=args.worker) or 'idle')


if __name__ == '__main__':
    main()
