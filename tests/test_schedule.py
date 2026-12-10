import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from durable_jobs.queue import Queue, Conflict


class ScheduleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'jobs.db'
        self.now = 1000.
        self.q = Queue(self.path, clock=lambda: self.now)

    def submit(self, key='k', **kwargs):
        return self.q.submit('sum_numbers', {'numbers': [1, 2]}, key=key, **kwargs)

    def test_immediate_job_is_claimable_at_once(self):
        ident = self.submit()
        job = self.q.get(ident)
        self.assertEqual(job['run_at'], self.now)
        claimed = self.q.claim()
        self.assertEqual(claimed['id'], ident)

    def test_delayed_job_waits_for_its_time(self):
        ident = self.submit(delay=60)
        self.assertEqual(self.q.get(ident)['run_at'], self.now + 60)
        self.assertIsNone(self.q.claim())
        self.now += 59.9
        self.assertIsNone(self.q.claim())
        self.now += 0.1
        claimed = self.q.claim()
        self.assertIsNotNone(claimed)
        self.assertEqual(claimed['id'], ident)

    def test_absolute_run_at_in_the_future(self):
        ident = self.submit(run_at=self.now + 3600)
        self.assertIsNone(self.q.claim())
        self.now += 3600
        self.assertEqual(self.q.claim()['id'], ident)

    def test_absolute_run_at_in_the_past_runs_at_once(self):
        ident = self.submit(run_at=self.now - 3600)
        self.assertEqual(self.q.get(ident)['run_at'], self.now)
        self.assertEqual(self.q.claim()['id'], ident)

    def test_due_order_beats_submission_order(self):
        late = self.submit(key='late', delay=100)
        soon = self.submit(key='soon', delay=50)
        self.now += 50
        job = self.q.claim()
        self.assertEqual(job['id'], soon)
        self.q.complete(job['id'], job['token'], {'sum': 3})
        self.assertIsNone(self.q.claim())
        self.now += 50
        self.assertEqual(self.q.claim()['id'], late)

    def test_a_scheduled_job_can_be_canceled_while_it_waits(self):
        ident = self.submit(delay=60)
        self.assertEqual(self.q.cancel(ident), 'canceled')
        self.now += 120
        self.assertIsNone(self.q.claim())
        self.assertEqual(self.q.counts()['canceled'], 1)

    def test_retry_after_a_failed_scheduled_run_does_not_wait_for_run_at(self):
        ident = self.submit(delay=60, max_attempts=2)
        self.now += 60
        job = self.q.claim()
        self.assertEqual(job['id'], ident)
        self.q.fail(ident, job['token'], retry_delay=5, reason='boom')
        self.now += 5
        again = self.q.claim()
        self.assertIsNotNone(again)
        self.assertEqual(again['attempts'], 2)

    def test_duplicate_scheduled_submit_keeps_the_first_schedule(self):
        first = self.submit(delay=60)
        self.now += 10
        self.assertEqual(self.submit(delay=60), first)
        self.assertEqual(self.q.get(first)['run_at'], 1060.0)

    def test_immediate_and_scheduled_submits_of_one_key_conflict(self):
        self.submit(delay=60)
        with self.assertRaises(Conflict):
            self.submit()
        other = Queue(Path(self.tmp.name) / 'other.db', clock=lambda: self.now)
        other.submit('sum_numbers', {'numbers': [1]}, key='k')
        with self.assertRaises(Conflict):
            other.submit('sum_numbers', {'numbers': [1]}, key='k', delay=5)

    def test_scheduling_validation(self):
        with self.assertRaises(ValueError):
            self.submit(delay=1, run_at=self.now + 1)
        with self.assertRaises(ValueError):
            self.submit(delay=-1)
        with self.assertRaises(ValueError):
            self.submit(run_at=float('nan'))
        with self.assertRaises(ValueError):
            self.submit(run_at=float('inf'))
        with self.assertRaises(ValueError):
            self.submit(run_at=True)
        with self.assertRaises(ValueError):
            self.submit(run_at='2026-12-10T21:00:00')

    def test_next_available_in(self):
        self.assertIsNone(self.q.next_available_in())
        ident = self.submit(delay=30)
        self.assertAlmostEqual(self.q.next_available_in(), 30, places=6)
        self.now += 10
        self.assertAlmostEqual(self.q.next_available_in(), 20, places=6)
        self.now += 25
        self.assertEqual(self.q.next_available_in(), 0)
        job = self.q.claim()
        self.assertIsNone(self.q.next_available_in())
        self.q.complete(ident, job['token'], {'sum': 3})
        self.assertIsNone(self.q.next_available_in())

    def test_list_and_export_carry_run_at(self):
        ident = self.submit(delay=60)
        listed = self.q.list_jobs('queued')[0]
        self.assertEqual(listed['run_at'], self.now + 60)
        self.now += 60
        job = self.q.claim()
        self.q.complete(ident, job['token'], {'sum': 3})
        out = Path(self.tmp.name) / 'archive.jsonl'
        self.assertEqual(self.q.export_terminal(out), 1)
        record = json.loads(out.read_text().strip())
        self.assertEqual(record['run_at'], 1000.0 + 60)
        self.assertNotIn('token', record)


OLD_SCHEMA = '''CREATE TABLE jobs (
    id TEXT PRIMARY KEY, idem TEXT NOT NULL UNIQUE,
    task TEXT NOT NULL, payload TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('queued','running','succeeded','dead','canceled')),
    attempts INTEGER NOT NULL, max_attempts INTEGER NOT NULL,
    available REAL NOT NULL, lease_until REAL, token TEXT,
    result TEXT, error TEXT, created REAL NOT NULL,
    cancel_requested INTEGER NOT NULL DEFAULT 0, replays INTEGER NOT NULL DEFAULT 0,
    finished REAL)'''


class ScheduleMigrationTests(unittest.TestCase):
    def test_database_without_run_at_is_backfilled_and_usable(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'old.db'
            con = sqlite3.connect(str(path))
            con.execute(OLD_SCHEMA)
            con.execute('''INSERT INTO jobs (id,idem,task,payload,state,attempts,max_attempts,
                available,created) VALUES ('j1','k1','sum_numbers','{"numbers":[1]}','queued',0,3,50,50)''')
            con.commit()
            con.close()

            q = Queue(path, clock=lambda: 100.)
            job = q.get('j1')
            self.assertEqual(job['run_at'], 50)
            self.assertEqual(q.claim()['id'], 'j1')

    def test_migration_keeps_the_schedule_of_a_new_database(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'jobs.db'
            q = Queue(path, clock=lambda: 100.)
            ident = q.submit('sum_numbers', {'numbers': [1]}, key='k', delay=30)
            reopened = Queue(path, clock=lambda: 100.)
            self.assertEqual(reopened.get(ident)['run_at'], 130)
            self.assertIsNone(reopened.claim())


if __name__ == '__main__':
    unittest.main()
