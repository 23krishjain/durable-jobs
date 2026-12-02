from pathlib import Path
import tempfile
import threading
import time
import unittest

from durable_jobs.queue import Queue
from durable_jobs.tasks import validate
from durable_jobs.worker import run_one, run_supervised


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.q = Queue(Path(self.tmp.name) / 'jobs.db')  # real clock: these test real timing


class TaskTests(Base):
    def test_word_count_in_process(self):
        j = self.q.submit('word_count', {'text': 'a bb  ccc\nd'}, key='w')
        run_one(self.q)
        self.assertEqual(self.q.get(j)['result'], {'words': 4})

    def test_validation_rejects_bad_payloads(self):
        for task, payload in [('word_count', {'text': 5}), ('word_count', {'text': 'x' * 100001}),
                              ('pause', {'seconds': 31}), ('pause', {'seconds': -1}),
                              ('pause', {'seconds': True}), ('pause', {}),
                              ('sum_numbers', {'numbers': [1.5]}), ('shell', {})]:
            with self.assertRaises(ValueError, msg=(task, payload)):
                validate(task, payload)


class SupervisedTests(Base):
    def test_success_through_child_process(self):
        j = self.q.submit('sum_numbers', {'numbers': [1, 2, 3]}, key='s')
        self.assertEqual(run_supervised(self.q), j)
        self.assertEqual(self.q.get(j)['state'], 'succeeded')
        self.assertEqual(self.q.get(j)['result'], {'total': 6})

    def test_idle_returns_none(self):
        self.assertIsNone(run_supervised(self.q))

    def test_timeout_kills_child_and_fails_attempt(self):
        j = self.q.submit('pause', {'seconds': 20}, key='t', max_attempts=2)
        began = time.monotonic()
        run_supervised(self.q, task_timeout=0.4)
        self.assertLess(time.monotonic() - began, 5)  # killed, did not wait 20s
        row = self.q.get(j)
        self.assertEqual(row['state'], 'queued')  # retry budget remains
        self.assertIn('TimeoutError', row['error'])

    def test_repeated_timeouts_dead_letter_with_reason(self):
        j = self.q.submit('pause', {'seconds': 20}, key='d', max_attempts=1)
        run_supervised(self.q, task_timeout=0.3)
        row = self.q.get(j)
        self.assertEqual(row['state'], 'dead')
        self.assertIn('TimeoutError', row['error'])

    def test_long_task_survives_short_lease_by_renewal(self):
        j = self.q.submit('pause', {'seconds': 1.5}, key='r')
        run_supervised(self.q, lease_seconds=0.6, task_timeout=10)
        row = self.q.get(j)
        self.assertEqual(row['state'], 'succeeded')
        self.assertEqual(row['attempts'], 1)  # never reclaimed, so the lease was renewed

    def test_cancel_request_kills_running_child(self):
        j = self.q.submit('pause', {'seconds': 20}, key='c')
        threading.Timer(0.4, lambda: self.q.cancel(j)).start()
        began = time.monotonic()
        run_supervised(self.q, lease_seconds=0.6, task_timeout=15)
        self.assertLess(time.monotonic() - began, 6)
        self.assertEqual(self.q.get(j)['state'], 'canceled')

    def test_child_crash_is_recorded(self):
        j = self.q.submit('sum_numbers', {'numbers': [1]}, key='x')
        # corrupt the stored payload so the child's validation raises
        import sqlite3
        con = sqlite3.connect(Path(self.tmp.name) / 'jobs.db')
        con.execute("UPDATE jobs SET task='pause', payload='{\"seconds\": 99}' WHERE id=?", (j,))
        con.commit()
        con.close()
        run_supervised(self.q)
        row = self.q.get(j)
        self.assertEqual(row['state'], 'queued')
        self.assertIn('ChildError', row['error'])


if __name__ == '__main__':
    unittest.main()
