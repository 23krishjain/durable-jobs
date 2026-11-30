import argparse
import json
from .queue import Queue
from .worker import run_one, validate


def main():
    parser = argparse.ArgumentParser(description='Local SQLite durable job queue demo')
    parser.add_argument('--db', default='jobs.sqlite3')
    sub = parser.add_subparsers(dest='command', required=True)
    submit = sub.add_parser('submit')
    submit.add_argument('--key', required=True)
    submit.add_argument('numbers', type=int, nargs='*')
    status = sub.add_parser('status')
    status.add_argument('id')
    cancel = sub.add_parser('cancel')
    cancel.add_argument('id')
    sub.add_parser('work-once')
    sub.add_parser('counts')
    lst = sub.add_parser('list')
    lst.add_argument('--state')
    lst.add_argument('--limit', type=int, default=50)
    replay = sub.add_parser('replay')
    replay.add_argument('id')
    replay.add_argument('--max-attempts', type=int)
    args = parser.parse_args()
    queue = Queue(args.db)
    if args.command == 'submit':
        payload = {'numbers': args.numbers}
        validate('sum_numbers', payload)
        print(queue.submit('sum_numbers', payload, key=args.key))
    elif args.command == 'status':
        print(json.dumps(queue.get(args.id), indent=2))
    elif args.command == 'counts':
        print(json.dumps(queue.counts()))
    elif args.command == 'list':
        print(json.dumps(queue.list_jobs(args.state, limit=args.limit), indent=2))
    elif args.command == 'replay':
        queue.replay(args.id, max_attempts=args.max_attempts)
        print('queued')
    elif args.command == 'cancel':
        print(queue.cancel(args.id))
    else:
        print(run_one(queue) or 'idle')


if __name__ == '__main__':
    main()
