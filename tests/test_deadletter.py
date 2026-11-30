from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor

from durable_jobs.queue import Queue, Conflict, LostLease
from durable_jobs.worker import run_one

ROOT = Path(__file__).resolve().parents[1]


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'jobs.db'
        self.now = 100.
        self.q = Queue(self.path, clock=lambda: self.now)

    def job(self, key='k', **kw):
        return self.q.submit('sum_numbers', {'numbers': [1]}, key=key, **kw)

    def kill(self, ident, reason='boom'):
        j = self.q.claim()
        self.q.fail(j['id'], j['token'], reason=reason)
        return j


class FailureReasonTests(Base):
    def test_reason_is_stored_and_visible(self):
        ident = self.job(max_attempts=1)
        self.kill(ident, 'ValueError: bad input')
        got = self.q.get(ident)
        self.assertEqual((got['state'], got['error']), ('dead', 'ValueError: bad input'))

    def test_reason_is_trimmed_and_validated(self):
        ident = self.job(max_attempts=1)
        j = self.q.claim()
        with self.assertRaises(ValueError):
            self.q.fail(j['id'], j['token'], reason='  ')
        self.q.fail(j['id'], j['token'], reason='x' * 900)
        self.assertEqual(len(self.q.get(ident)['error']), 500)

    def test_worker_records_exception_type_for_bad_payload(self):
        ident = self.q.submit('sum_numbers', {'numbers': ['a']}, key='bad', max_attempts=1)
        run_one(self.q)
        got = self.q.get(ident)
        self.assertEqual(got['state'], 'dead')
        self.assertTrue(got['error'].startswith('ValueError'))


class ListTests(Base):
    def test_counts_cover_every_state(self):
        self.assertEqual(self.q.counts(), {'queued': 0, 'running': 0, 'succeeded': 0, 'dead': 0, 'canceled': 0})
        a = self.job('a', max_attempts=1)
        self.now += 1
        b = self.job('b')
        self.now += 1
        self.job('c')
        self.kill(a)
        self.q.cancel(b)
        self.q.claim()
        self.assertEqual(self.q.counts(), {'queued': 0, 'running': 1, 'succeeded': 0, 'dead': 1, 'canceled': 1})

    def test_list_filters_and_hides_tokens_and_payloads(self):
        a = self.job('a', max_attempts=1)
        self.now += 1  # claim order is by creation time, then random id
        self.job('b')
        self.kill(a)
        dead = self.q.list_jobs('dead')
        self.assertEqual([j['id'] for j in dead], [a])
        for row in self.q.list_jobs():
            self.assertFalse({'token', 'payload', 'result'} & set(row))

    def test_list_order_and_limit(self):
        ids = []
        for i in range(4):
            self.now += 1
            ids.append(self.job('k%d' % i))
        self.assertEqual([j['id'] for j in self.q.list_jobs(limit=2)], ids[::-1][:2])

    def test_list_validation(self):
        for bad in ('done', 5):
            with self.assertRaises(ValueError):
                self.q.list_jobs(bad)
        for bad in (0, 501, True, 'x'):
            with self.assertRaises(ValueError):
                self.q.list_jobs(limit=bad)


class ReplayTests(Base):
    def test_replay_resets_budget_and_runs_again(self):
        ident = self.job(max_attempts=1)
        self.kill(ident, 'boom')
        self.q.replay(ident)
        got = self.q.get(ident)
        self.assertEqual((got['state'], got['attempts'], got['replays'], got['error']), ('queued', 0, 1, 'boom'))
        run_one(self.q)
        done = self.q.get(ident)
        self.assertEqual((done['state'], done['result']), ('succeeded', {'total': 1}))
        self.assertIsNone(done['error'])

    def test_only_dead_jobs_replay(self):
        queued = self.job('q')
        self.now += 1
        running_id = self.job('r')
        self.q.claim()  # claims 'q' first (created earlier)
        queued, running_id = running_id, queued  # now 'queued' is the unclaimed one
        for ident in (queued, running_id):
            with self.assertRaises(Conflict):
                self.q.replay(ident)
        canceled = self.job('c')
        self.q.cancel(canceled)
        with self.assertRaises(Conflict):
            self.q.replay(canceled)
        with self.assertRaises(KeyError):
            self.q.replay('missing')

    def test_replay_can_change_budget_and_validates_it(self):
        ident = self.job(max_attempts=1)
        self.kill(ident)
        for bad in (0, 21, True, 2.0):
            with self.assertRaises(ValueError):
                self.q.replay(ident, max_attempts=bad)
        self.q.replay(ident, max_attempts=5)
        self.assertEqual(self.q.get(ident)['max_attempts'], 5)

    def test_old_owner_cannot_acknowledge_after_replay(self):
        ident = self.job(max_attempts=1)
        j = self.q.claim(lease_seconds=5)
        self.now = 110  # lease expired, claim recovers it to dead
        self.assertIsNone(self.q.claim())
        self.assertEqual(self.q.get(ident)['state'], 'dead')
        self.q.replay(ident)
        with self.assertRaises(LostLease):
            self.q.complete(j['id'], j['token'], {'total': 1})
        self.assertEqual(self.q.get(ident)['state'], 'queued')

    def test_two_concurrent_replays_one_wins(self):
        ident = self.job(max_attempts=1)
        self.kill(ident)

        def attempt(_):
            try:
                self.q.replay(ident)
                return 'ok'
            except Conflict:
                return 'conflict'
        with ThreadPoolExecutor(2) as pool:
            out = sorted(pool.map(attempt, range(2)))
        # Either both serialize (second sees queued -> conflict) or, never, both succeed.
        self.assertEqual(out, ['conflict', 'ok'])
        self.assertEqual(self.q.get(ident)['replays'], 1)

    def test_replay_survives_restart(self):
        ident = self.job(max_attempts=1)
        self.kill(ident)
        self.q.replay(ident)
        again = Queue(self.path, clock=lambda: self.now)
        self.assertEqual(again.get(ident)['state'], 'queued')
        self.assertEqual(again.claim()['id'], ident)


class MigrationAndCliTests(unittest.TestCase):
    def test_day_two_database_gains_replays_column(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'd2.db'
            Queue(path, clock=lambda: 1.)
            con = sqlite3.connect(path)
            con.execute('ALTER TABLE jobs DROP COLUMN replays')  # simulate a Day-2 database
            con.commit(); con.close()
            q = Queue(path, clock=lambda: 1.)
            ident = q.submit('sum_numbers', {'numbers': [1]}, key='k', max_attempts=1)
            self.assertEqual(q.get(ident)['replays'], 0)

    def test_cli_list_counts_replay(self):
        with tempfile.TemporaryDirectory() as d:
            db = str(Path(d) / 'cli.db')

            def run(*a):
                return subprocess.run([sys.executable, '-m', 'durable_jobs', '--db', db, *a], cwd=ROOT,
                                      capture_output=True, text=True, check=True).stdout.strip()
            ident = run('submit', '--key', 'k', '1', '2')
            self.assertIn('"queued": 1', run('counts'))
            self.assertIn(ident, run('list', '--state', 'queued'))
            q = Queue(db)
            q.cancel(ident)
            with self.assertRaises(subprocess.CalledProcessError):
                run('replay', ident)  # canceled jobs cannot be replayed


if __name__ == '__main__':
    unittest.main()
