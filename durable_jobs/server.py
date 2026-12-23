"""Loopback-only JSON HTTP API over the job queue.

Trusted local inputs on a single-user machine. Binds 127.0.0.1/::1 only; no
authentication or TLS, so do not expose it to a network. The API manages job
records: submit, inspect, cancel, replay. It never runs attempts; workers stay
separate processes, so a stuck task cannot wedge an HTTP request.

Error responses carry a static type name and, for client-fixable problems
(ValueError/Conflict), the validator's static message. No paths, internals or
echoed payloads. Unknown job ids are 404 without echoing the id.
"""
import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import sys
from urllib.parse import urlparse, parse_qs

from .queue import Queue, Conflict
from .tasks import validate

MAX_BODY_BYTES = 256 * 1024
LOOPBACK_HOSTS = {'127.0.0.1', '::1', 'localhost'}


def _strict_json(raw):
    """Parse JSON, rejecting NaN/Infinity (not valid JSON, not storable)."""
    def reject(value):
        raise ValueError('NaN and Infinity are not valid JSON')
    return json.loads(raw, parse_constant=reject)


def make_handler(queue, max_bytes=MAX_BODY_BYTES):
    class Handler(BaseHTTPRequestHandler):
        server_version = 'durable-jobs/0'

        def _json(self, code, payload):
            body = json.dumps(payload).encode()
            self.send_response(code)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _text(self, code, body, content_type):
            data = body.encode()
            self.send_response(code)
            self.send_header('Content-Type', content_type)
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _error(self, exc):
            if isinstance(exc, KeyError):
                self._json(404, {'error': 'NotFound'})
            elif isinstance(exc, Conflict):
                self._json(409, {'error': 'Conflict', 'detail': str(exc)})
            elif isinstance(exc, (ValueError, json.JSONDecodeError)):
                detail = str(exc) if isinstance(exc, ValueError) else 'invalid JSON'
                self._json(400, {'error': 'ValueError', 'detail': detail})
            else:
                self._json(500, {'error': type(exc).__name__})

        def _body(self):
            """Bounded JSON object body, or None after an error was sent."""
            try:
                length = int(self.headers.get('Content-Length') or 0)
            except ValueError:
                self._json(400, {'error': 'ValueError', 'detail': 'invalid content length'})
                return None
            if length <= 0 or length > max_bytes:
                self._json(400, {'error': 'ValueError',
                                 'detail': 'body missing or exceeds the size limit'})
                return None
            raw = self.rfile.read(length)
            if len(raw) != length:
                self._json(400, {'error': 'ValueError', 'detail': 'content length mismatch'})
                return None
            try:
                data = _strict_json(raw)
            except (ValueError, json.JSONDecodeError) as exc:
                self._json(400, {'error': 'ValueError',
                                 'detail': str(exc) if isinstance(exc, ValueError) and 'NaN' in str(exc) else 'invalid JSON'})
                return None
            if not isinstance(data, dict):
                self._json(400, {'error': 'ValueError', 'detail': 'body must be a JSON object'})
                return None
            return data

        def _job_id(self, path, suffix=''):
            """Path of /jobs/<id>[/<suffix>]; returns id or None after a 404."""
            parts = [p for p in path.split('/') if p]
            want = 2 + bool(suffix)
            if len(parts) != want or parts[0] != 'jobs' or (suffix and parts[2] != suffix):
                self._json(404, {'error': 'NotFound'})
                return None
            return parts[1]

        def do_GET(self):
            parsed = urlparse(self.path)
            path, params = parsed.path, parse_qs(parsed.query, keep_blank_values=True)
            try:
                if path == '/counts':
                    self._json(200, queue.counts())
                elif path == '/retry-policies':
                    self._json(200, {'policies': queue.retry_policies()})
                elif path == '/workers':
                    raw = params.get('alive_within', ['60'])[0]
                    try:
                        alive_within = float(raw)
                    except ValueError:
                        raise ValueError('alive_within must be a number of seconds')
                    self._json(200, {'workers': queue.workers(alive_within=alive_within)})
                elif path == '/limits':
                    self._json(200, {'limits': queue.task_limits(),
                                     'running': queue.running_by_task()})
                elif path == '/metrics':
                    from .metrics import CONTENT_TYPE, render
                    self._text(200, render(queue.metrics()), CONTENT_TYPE)
                elif path == '/jobs/export':
                    state = params.get('state', [None])[0]
                    raw_age = params.get('older_than', ['0'])[0]
                    try:
                        older_than = float(raw_age)
                    except ValueError:
                        raise ValueError('older_than must be a number of seconds')
                    import tempfile
                    with tempfile.TemporaryDirectory() as tmp:
                        out = str(tmp) + '/export.jsonl'
                        queue.export_terminal(out, state, older_than=older_than)
                        with open(out) as stream:
                            body = stream.read()
                    self._text(200, body, 'application/x-ndjson')
                elif path == '/jobs/next':
                    self._json(200, {'next_in_seconds': queue.next_available_in()})
                elif path == '/jobs':
                    state = params.get('state', [None])[0]
                    raw_limit = params.get('limit', ['50'])[0]
                    try:
                        limit = int(raw_limit)
                    except ValueError:
                        raise ValueError('limit must be an integer from 1 to 500')
                    self._json(200, {'jobs': queue.list_jobs(state, limit=limit)})
                else:
                    ident = self._job_id(path)
                    if ident is not None:
                        self._json(200, queue.get(ident))
            except (KeyError, Conflict, ValueError) as exc:
                self._error(exc)

        def do_POST(self):
            parsed = urlparse(self.path)
            path = parsed.path
            try:
                if path == '/retry-policies':
                    data = self._body()
                    if data is None:
                        return
                    unknown = set(data) - {'task', 'base', 'factor', 'max_delay', 'max_attempts'}
                    if unknown:
                        raise ValueError('unknown fields: ' + ', '.join(sorted(unknown)))
                    if 'task' not in data:
                        raise ValueError('task is required')
                    queue.set_retry_policy(data['task'], base=data.get('base', 1.0),
                                           factor=data.get('factor', 2.0),
                                           max_delay=data.get('max_delay', 60.0),
                                           max_attempts=data.get('max_attempts'))
                    self._json(200, {'policies': queue.retry_policies()})
                    return
                if path == '/workers/heartbeat':
                    data = self._body()
                    if data is None:
                        return
                    unknown = set(data) - {'worker_id', 'job_id'}
                    if unknown:
                        raise ValueError('unknown fields: ' + ', '.join(sorted(unknown)))
                    if 'worker_id' not in data:
                        raise ValueError('worker_id is required')
                    queue.heartbeat(data['worker_id'], job_id=data.get('job_id'))
                    self._json(200, {'workers': queue.workers()})
                    return
                if path == '/limits':
                    data = self._body()
                    if data is None:
                        return
                    unknown = set(data) - {'task', 'limit'}
                    if unknown:
                        raise ValueError('unknown fields: ' + ', '.join(sorted(unknown)))
                    if 'task' not in data:
                        raise ValueError('task is required')
                    queue.set_task_limit(data['task'], data.get('limit'))
                    self._json(200, {'limits': queue.task_limits()})
                    return
                if path == '/jobs':
                    data = self._body()
                    if data is None:
                        return
                    unknown = set(data) - {'key', 'task', 'payload', 'max_attempts',
                                            'run_at', 'delay', 'depends_on'}
                    if unknown:
                        raise ValueError('unknown fields: ' + ', '.join(sorted(unknown)))
                    if 'key' not in data or 'task' not in data or 'payload' not in data:
                        raise ValueError('key, task and payload are required')
                    validate(data['task'], data['payload'])
                    ident = queue.submit(data['task'], data['payload'], key=data['key'],
                                         max_attempts=data.get('max_attempts', 3),
                                         run_at=data.get('run_at'), delay=data.get('delay'),
                                         depends_on=data.get('depends_on'))
                    self._json(201, {'id': ident, 'run_at': queue.get(ident)['run_at']})
                else:
                    parts = [p for p in path.split('/') if p]
                    if parts == ['jobs', 'replay-all']:
                        max_attempts = None
                        if int(self.headers.get('Content-Length') or 0):
                            data = self._body()
                            if data is None:
                                return
                            unknown = set(data) - {'max_attempts'}
                            if unknown:
                                raise ValueError('unknown fields: ' + ', '.join(sorted(unknown)))
                            max_attempts = data.get('max_attempts')
                        self._json(200, {'replayed': queue.replay_all(max_attempts=max_attempts)})
                        return
                    if parts == ['jobs', 'prune']:
                        data = self._body()
                        if data is None:
                            return
                        unknown = set(data) - {'state', 'older_than'}
                        if unknown:
                            raise ValueError('unknown fields: ' + ', '.join(sorted(unknown)))
                        if 'state' not in data or 'older_than' not in data:
                            raise ValueError('state and older_than are required')
                        removed = queue.prune(data['state'], older_than=data['older_than'])
                        self._json(200, {'pruned': removed})
                        return
                    if len(parts) != 3 or parts[0] != 'jobs' or parts[2] not in ('cancel', 'replay'):
                        self._json(404, {'error': 'NotFound'})
                        return
                    ident, action = parts[1], parts[2]
                    if action == 'cancel':
                        self._json(200, {'state': queue.cancel(ident)})
                        return
                    max_attempts = None
                    length = int(self.headers.get('Content-Length') or 0)
                    if length:
                        data = self._body()
                        if data is None:
                            return
                        unknown = set(data) - {'max_attempts'}
                        if unknown:
                            raise ValueError('unknown fields: ' + ', '.join(sorted(unknown)))
                        max_attempts = data.get('max_attempts')
                    queue.replay(ident, max_attempts=max_attempts)
                    self._json(200, {'state': 'queued'})
            except (KeyError, Conflict, ValueError) as exc:
                self._error(exc)

        def log_message(self, *args):
            pass

    return Handler


def make_server(port, queue, host='127.0.0.1', max_bytes=MAX_BODY_BYTES):
    if host not in LOOPBACK_HOSTS:
        raise ValueError('refusing to bind outside loopback')
    return ThreadingHTTPServer((host, port), make_handler(queue, max_bytes))


def main(argv=None):
    parser = argparse.ArgumentParser(
        description='Loopback-only JSON API for the durable-jobs queue. '
                    'Trusted local inputs; do not expose to a network. '
                    'Workers are separate; this server never runs attempts.')
    parser.add_argument('--db', default='jobs.sqlite3')
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('--host', default='127.0.0.1')
    args = parser.parse_args(argv)
    if not 1 <= args.port <= 65535:
        parser.error('port must be from 1 to 65535')
    server = make_server(args.port, Queue(args.db), host=args.host)
    host, port = server.server_address[:2]
    print(f'Serving on http://{host}:{port} (loopback only). Ctrl+C to stop.',
          file=sys.stderr)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == '__main__':
    sys.exit(main())
