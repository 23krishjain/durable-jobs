import argparse
import json
from .queue import Queue
from .worker import run_one, run_supervised, validate


def main():
    parser = argparse.ArgumentParser(description='Local SQLite durable job queue demo')
    parser.add_argument('--db', default='jobs.sqlite3')
    sub = parser.add_subparsers(dest='command', required=True)
    submit = sub.add_parser('submit')
    submit.add_argument('--key', required=True)
    submit.add_argument('--task', default='sum_numbers', choices=['sum_numbers', 'word_count', 'pause'])
    submit.add_argument('values', nargs='*', help='ints for sum_numbers, words for word_count, one number of seconds for pause')
    status = sub.add_parser('status')
    status.add_argument('id')
    cancel = sub.add_parser('cancel')
    cancel.add_argument('id')
    sub.add_parser('work-once')
    sup = sub.add_parser('work-supervised')
    sup.add_argument('--timeout', type=float, default=10)
    sup.add_argument('--lease', type=float, default=30)
    sub.add_parser('counts')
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
        print(queue.submit(args.task, payload, key=args.key))
    elif args.command == 'status':
        print(json.dumps(queue.get(args.id), indent=2))
    elif args.command == 'counts':
        print(json.dumps(queue.counts()))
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
        print(run_supervised(queue, lease_seconds=args.lease, task_timeout=args.timeout) or 'idle')
    else:
        print(run_one(queue) or 'idle')


if __name__ == '__main__':
    main()
