import http.client
import json
import os
import tempfile
import threading
import unittest

from durable_jobs.queue import Queue
from durable_jobs.server import make_server


class ServerTests(unittest.TestCase):
    def setUp(self):
        fd, self.db = tempfile.mkstemp(suffix='.sqlite3')
        os.close(fd)
        self.addCleanup(os.unlink, self.db)
        self.queue = Queue(self.db)
        self.server = make_server(0, self.queue)
        thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.port = self.server.server_address[1]

    def request(self, method, path, body=None, raw=None, headers=None):
        conn = http.client.HTTPConnection('127.0.0.1', self.port, timeout=10)
        if body is not None:
            raw = json.dumps(body).encode()
            headers = {'Content-Type': 'application/json'}
        conn.request(method, path, body=raw, headers=headers or {})
        response = conn.getresponse()
        data = response.read()
        conn.close()
        try:
            parsed = json.loads(data)
        except ValueError:
            parsed = None
        return response.status, parsed

    def submit(self, **overrides):
        body = {'key': 'k1', 'task': 'sum_numbers', 'payload': {'numbers': [1, 2, 3]}}
        body.update(overrides)
        return self.request('POST', '/jobs', body=body)

    def test_submit_status_flow(self):
        status, data = self.submit()
        self.assertEqual(status, 201)
        ident = data['id']
        status, data = self.request('GET', '/jobs/' + ident)
        self.assertEqual(status, 200)
        self.assertEqual(data['state'], 'queued')
        self.assertEqual(data['payload'], {'numbers': [1, 2, 3]})
        self.assertNotIn('token', data)

    def test_submit_dedupes_same_key(self):
        first = self.submit()[1]['id']
        status, second = self.submit()
        self.assertEqual(status, 201)
        self.assertEqual(first, second['id'])
        self.assertEqual(self.queue.counts()['queued'], 1)

    def test_submit_conflicting_key_409(self):
        self.submit()
        status, data = self.submit(payload={'numbers': [9]})
        self.assertEqual(status, 409)
        self.assertEqual(data['error'], 'Conflict')

    def test_submit_validation_400(self):
        for overrides in (
            {'task': 'rm_rf'},
            {'payload': {'numbers': ['a']}},
            {'payload': 'not-an-object'},
            {'key': ''},
            {'max_attempts': 0},
            {'max_attempts': 21},
            {'unexpected': True},
        ):
            status, data = self.submit(**overrides)
            self.assertEqual(status, 400, overrides)
            self.assertEqual(data['error'], 'ValueError')
        for missing in ('key', 'task', 'payload'):
            body = {'key': 'k', 'task': 'sum_numbers', 'payload': {'numbers': [1]}}
            del body[missing]
            self.assertEqual(self.request('POST', '/jobs', body=body)[0], 400)

    def test_submit_rejects_bad_body(self):
        self.assertEqual(self.request('POST', '/jobs')[0], 400)
        self.assertEqual(self.request('POST', '/jobs', raw=b'{nope')[0], 400)
        self.assertEqual(self.request('POST', '/jobs', raw=b'[1,2]')[0], 400)
        self.assertEqual(self.request('POST', '/jobs',
                                      raw=b'{"key":"k","task":"pause","payload":{"seconds":NaN}}')[0],
                         400)
        status, _ = self.request('POST', '/jobs', raw=b' ' * (300 * 1024))
        self.assertEqual(status, 400)

    def test_unknown_job_404_without_echo(self):
        status, data = self.request('GET', '/jobs/no-such-id')
        self.assertEqual(status, 404)
        self.assertNotIn('no-such-id', json.dumps(data))
        self.assertEqual(self.request('POST', '/jobs/no-such-id/cancel')[0], 404)
        self.assertEqual(self.request('POST', '/jobs/no-such-id/replay')[0], 404)

    def test_cancel_queued(self):
        ident = self.submit()[1]['id']
        status, data = self.request('POST', '/jobs/%s/cancel' % ident)
        self.assertEqual(status, 200)
        self.assertEqual(data['state'], 'canceled')

    def test_counts_and_list(self):
        self.submit(key='a')
        self.submit(key='b')
        self.request('POST', '/jobs/%s/cancel' % self.submit(key='c')[1]['id'])
        status, data = self.request('GET', '/counts')
        self.assertEqual(status, 200)
        self.assertEqual(data['queued'], 2)
        self.assertEqual(data['canceled'], 1)
        status, data = self.request('GET', '/jobs?state=canceled')
        self.assertEqual(len(data['jobs']), 1)
        self.assertNotIn('payload', data['jobs'][0])
        self.assertNotIn('token', data['jobs'][0])
        status, data = self.request('GET', '/jobs?limit=1')
        self.assertEqual(len(data['jobs']), 1)
        self.assertEqual(self.request('GET', '/jobs?state=bogus')[0], 400)
        self.assertEqual(self.request('GET', '/jobs?state=')[0], 400)
        self.assertEqual(self.request('GET', '/jobs?limit=0')[0], 400)
        self.assertEqual(self.request('GET', '/jobs?limit=lots')[0], 400)

    def drive_dead(self, ident):
        job = self.queue.claim(lease_seconds=30)
        self.assertEqual(job['id'], ident)
        for _ in range(job['max_attempts']):
            current = self.queue.get(ident)
            if current['state'] != 'running':
                job = self.queue.claim(lease_seconds=30)
            self.queue.fail(ident, job['token'], retry_delay=1, reason='boom')

    def test_replay_dead_job(self):
        ident = self.submit(max_attempts=1)[1]['id']
        self.drive_dead(ident)
        self.assertEqual(self.queue.get(ident)['state'], 'dead')
        status, data = self.request('POST', '/jobs/%s/replay' % ident)
        self.assertEqual(status, 200)
        self.assertEqual(data['state'], 'queued')
        self.assertEqual(self.queue.get(ident)['replays'], 1)

    def test_replay_with_max_attempts_and_conflict(self):
        ident = self.submit(max_attempts=1)[1]['id']
        status, data = self.request('POST', '/jobs/%s/replay' % ident)
        self.assertEqual(status, 409)
        self.assertEqual(data['error'], 'Conflict')
        self.drive_dead(ident)
        status, _ = self.request('POST', '/jobs/%s/replay' % ident,
                                 body={'max_attempts': 5})
        self.assertEqual(status, 200)
        self.assertEqual(self.queue.get(ident)['max_attempts'], 5)
        self.assertEqual(self.request('POST', '/jobs/%s/replay' % ident,
                                      body={'max_attempts': 99})[0], 400)

    def test_replay_all_endpoint(self):
        a = self.submit(key='a', max_attempts=1)[1]['id']
        b = self.submit(key='b', max_attempts=1)[1]['id']
        self.drive_dead(a)
        self.drive_dead(b)
        status, data = self.request('POST', '/jobs/replay-all')
        self.assertEqual(status, 200)
        self.assertEqual(data['replayed'], 2)
        self.drive_dead(a)
        status, data = self.request('POST', '/jobs/replay-all',
                                    body={'max_attempts': 4})
        self.assertEqual(data['replayed'], 1)
        self.assertEqual(self.queue.get(a)['max_attempts'], 4)
        self.assertEqual(self.request('POST', '/jobs/replay-all',
                                      body={'bogus': 1})[0], 400)
        self.assertEqual(self.request('POST', '/jobs/replay-all',
                                      body={'max_attempts': 0})[0], 400)

    def test_prune_endpoint(self):
        dead = self.submit(key='a', max_attempts=1)[1]['id']
        self.drive_dead(dead)
        status, data = self.request('POST', '/jobs/prune',
                                    body={'state': 'dead', 'older_than': 3600})
        # Just-finished job is newer than the cutoff; nothing pruned yet.
        self.assertEqual((status, data['pruned']), (200, 0))
        status, data = self.request('POST', '/jobs/prune',
                                    body={'state': 'dead', 'older_than': 0})
        self.assertEqual(status, 400)
        status, data = self.request('POST', '/jobs/prune',
                                    body={'state': 'dead', 'older_than': 0.000001})
        self.assertEqual(data['pruned'], 1)
        self.assertEqual(self.request('GET', '/jobs/' + dead)[0], 404)
        for body in ({'state': 'dead'}, {'older_than': 1}, {},
                     {'state': 'queued', 'older_than': 1},
                     {'state': 'dead', 'older_than': 'old'},
                     {'state': 'dead', 'older_than': 1, 'extra': 1}):
            self.assertEqual(self.request('POST', '/jobs/prune', body=body)[0], 400, body)

    def test_export_endpoint_streams_jsonl(self):
        dead = self.submit(key='a', max_attempts=1)[1]['id']
        self.drive_dead(dead)
        done = self.submit(key='b')[1]['id']
        job = self.queue.claim(lease_seconds=30)
        self.queue.complete(done, job['token'], {'total': 6})
        conn = http.client.HTTPConnection('127.0.0.1', self.port, timeout=10)
        conn.request('GET', '/jobs/export')
        response = conn.getresponse()
        body = response.read().decode()
        ctype = response.getheader('Content-Type')
        conn.close()
        self.assertEqual(response.status, 200)
        self.assertEqual(ctype, 'application/x-ndjson')
        rows = [json.loads(line) for line in body.splitlines() if line.strip()]
        self.assertEqual(len(rows), 2)
        self.assertEqual({r['state'] for r in rows}, {'dead', 'succeeded'})
        self.assertNotIn('token', rows[0])
        status, data = self.request('GET', '/jobs/export?state=dead')
        self.assertEqual(status, 200)
        self.assertEqual(self.request('GET', '/jobs/export?state=queued')[0], 400)
        self.assertEqual(self.request('GET', '/jobs/export?older_than=nope')[0], 400)

    def test_retry_policies_roundtrip(self):
        status, data = self.request('GET', '/retry-policies')
        self.assertEqual((status, data), (200, {'policies': {}}))
        status, data = self.request('POST', '/retry-policies',
                                    {'task': 'sum_numbers', 'base': 5, 'factor': 2,
                                     'max_delay': 30})
        self.assertEqual(status, 200)
        self.assertEqual(data['policies']['sum_numbers']['base'], 5.0)
        # The policy drives the retry delay for that task.
        self.submit(key='a')
        job = self.queue.claim()
        self.queue.fail(job['id'], job['token'], reason='boom')
        # Real clock here, so allow for the milliseconds between submit and fail.
        self.assertAlmostEqual(self.queue.get(job['id'])['available']
                               - job['created'], 5.0, places=1)

    def test_retry_policy_validation(self):
        self.assertEqual(self.request('POST', '/retry-policies', {'base': 1})[0], 400)
        self.assertEqual(self.request('POST', '/retry-policies',
                                      {'task': 'x', 'factor': 0.5})[0], 400)
        self.assertEqual(self.request('POST', '/retry-policies',
                                      {'task': 'x', 'base': 9, 'max_delay': 2})[0], 400)
        self.assertEqual(self.request('POST', '/retry-policies',
                                      {'task': 'x', 'extra': 1})[0], 400)

    def test_workers_roundtrip(self):
        status, data = self.request('GET', '/workers')
        self.assertEqual((status, data), (200, {'workers': []}))
        status, data = self.request('POST', '/workers/heartbeat', {'worker_id': 'w1'})
        self.assertEqual(status, 200)
        self.assertEqual([w['worker_id'] for w in data['workers']], ['w1'])
        status, data = self.request('GET', '/workers?alive_within=0.0001')
        self.assertEqual((status, data['workers']), (200, []))

    def test_workers_validation(self):
        self.assertEqual(self.request('POST', '/workers/heartbeat', {'job_id': 'x'})[0], 400)
        self.assertEqual(self.request('POST', '/workers/heartbeat', {'worker_id': 'w',
                                                                     'job_id': 'nope'})[0], 400)
        self.assertEqual(self.request('POST', '/workers/heartbeat', {'worker_id': 'w',
                                                                     'extra': 1})[0], 400)
        self.assertEqual(self.request('GET', '/workers?alive_within=nope')[0], 400)

    def test_dependencies_roundtrip(self):
        status, first = self.request('POST', '/jobs', {'key': 'a', 'task': 'sum_numbers',
                                                      'payload': {'numbers': [1]}})
        self.assertEqual(status, 201)
        status, second = self.request('POST', '/jobs', {'key': 'b', 'task': 'word_count',
                                                       'payload': {'text': 'hi there'},
                                                       'depends_on': [first['id']]})
        self.assertEqual(status, 201)
        status, job = self.request('GET', '/jobs/' + second['id'])
        self.assertEqual(job['depends_on'], [first['id']])
        claimed = self.queue.claim()
        self.assertEqual(claimed['id'], first['id'])
        self.assertIsNone(self.queue.claim())
        self.queue.complete(claimed['id'], claimed['token'], {'total': 1})
        self.assertEqual(self.queue.claim()['id'], second['id'])

    def test_dependency_validation(self):
        base = {'key': 'x', 'task': 'sum_numbers', 'payload': {'numbers': [1]}}
        self.assertEqual(self.request('POST', '/jobs', dict(base, depends_on=['nope']))[0], 400)
        self.assertEqual(self.request('POST', '/jobs', dict(base, depends_on='nope'))[0], 400)
        self.assertEqual(self.request('POST', '/jobs', dict(base, depends_on=[1]))[0], 400)

    def test_limits_roundtrip(self):
        status, data = self.request('GET', '/limits')
        self.assertEqual((status, data), (200, {'limits': {}, 'running': {}}))
        status, data = self.request('POST', '/limits', {'task': 'sum_numbers', 'limit': 1})
        self.assertEqual(status, 200)
        self.assertEqual(data['limits'], {'sum_numbers': 1})
        self.submit(key='a')
        self.submit(key='b')
        self.assertIsNotNone(self.queue.claim())
        self.assertIsNone(self.queue.claim())
        status, data = self.request('GET', '/limits')
        self.assertEqual(data['running'], {'sum_numbers': 1})
        status, data = self.request('POST', '/limits', {'task': 'sum_numbers', 'limit': None})
        self.assertEqual((status, data['limits']), (200, {}))
        self.assertIsNotNone(self.queue.claim())

    def test_limits_validation(self):
        self.assertEqual(self.request('POST', '/limits', {'limit': 1})[0], 400)
        self.assertEqual(self.request('POST', '/limits', {'task': 'x', 'limit': 0.5})[0], 400)
        self.assertEqual(self.request('POST', '/limits', {'task': 'x', 'limit': 1001})[0], 400)
        self.assertEqual(self.request('POST', '/limits', {'task': 'x', 'limit': 1,
                                                         'extra': 1})[0], 400)

    def test_metrics_endpoint_is_prometheus_text(self):
        self.submit()
        conn = http.client.HTTPConnection('127.0.0.1', self.port, timeout=10)
        conn.request('GET', '/metrics')
        response = conn.getresponse()
        body = response.read().decode()
        content_type = response.getheader('Content-Type')
        conn.close()
        self.assertEqual(response.status, 200)
        self.assertTrue(content_type.startswith('text/plain; version=0.0.4'))
        self.assertIn('# TYPE durable_jobs_jobs gauge', body)
        self.assertIn('durable_jobs_jobs{state="queued"} 1', body)
        self.assertIn('durable_jobs_database_bytes ', body)

    def test_metrics_never_echo_job_content(self):
        status, data = self.request('POST', '/jobs', {'key': 'secret-key', 'task': 'word_count',
                                                     'payload': {'text': 'private-document-text'}})
        self.assertEqual(status, 201)
        conn = http.client.HTTPConnection('127.0.0.1', self.port, timeout=10)
        conn.request('GET', '/metrics')
        body = conn.getresponse().read().decode()
        conn.close()
        for leaked in ('private-document-text', data['id'], 'secret-key', 'word_count'):
            self.assertNotIn(leaked, body)

    def test_unknown_routes_404(self):
        self.assertEqual(self.request('GET', '/nope')[0], 404)
        self.assertEqual(self.request('POST', '/nope')[0], 404)
        self.assertEqual(self.request('GET', '/jobs/x/y')[0], 404)
        self.assertEqual(self.request('POST', '/jobs/x/cancelextra')[0], 404)

    def test_scheduled_submit_and_next(self):
        status, data = self.request('POST', '/jobs', {'key': 's1', 'task': 'sum_numbers',
                                                     'payload': {'numbers': [1]}, 'delay': 120})
        self.assertEqual(status, 201)
        self.assertAlmostEqual(data['run_at'] - self.queue.get(data['id'])['created'], 120, places=3)
        self.assertIsNone(self.queue.claim())
        status, nextup = self.request('GET', '/jobs/next')
        self.assertEqual(status, 200)
        self.assertGreater(nextup['next_in_seconds'], 100)
        status, job = self.request('GET', '/jobs/' + data['id'])
        self.assertEqual(status, 200)
        self.assertEqual(job['run_at'], data['run_at'])

    def test_run_at_in_the_past_is_accepted(self):
        status, data = self.request('POST', '/jobs', {'key': 's2', 'task': 'sum_numbers',
                                                     'payload': {'numbers': [1]}, 'run_at': 1})
        self.assertEqual(status, 201)
        self.assertIsNotNone(self.queue.claim())

    def test_scheduling_rejects_bad_input(self):
        base = {'key': 's3', 'task': 'sum_numbers', 'payload': {'numbers': [1]}}
        self.assertEqual(self.request('POST', '/jobs', dict(base, delay=1, run_at=2))[0], 400)
        self.assertEqual(self.request('POST', '/jobs', dict(base, delay=-1))[0], 400)
        self.assertEqual(self.request('POST', '/jobs', dict(base, delay='soon'))[0], 400)
        self.assertEqual(self.request('POST', '/jobs', dict(base, delay=None))[0], 201)
        self.assertEqual(self.request('POST', '/jobs', dict(base, key='s4', run_at=None))[0], 201)
        self.assertEqual(self.request('POST', '/jobs', dict(base, key='s5', wait=5))[0], 400)

    def test_next_with_nothing_queued(self):
        status, data = self.request('GET', '/jobs/next')
        self.assertEqual(status, 200)
        self.assertIsNone(data['next_in_seconds'])

    def test_server_never_runs_attempts(self):
        self.submit()
        status, data = self.request('GET', '/counts')
        self.assertEqual(data['queued'], 1)
        self.assertEqual(data['succeeded'], 0)


if __name__ == '__main__':
    unittest.main()
