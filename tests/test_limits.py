import tempfile
import threading
import unittest
from pathlib import Path

from durable_jobs.queue import Queue


class TaskLimitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'jobs.db'
        self.now = 2000.
        self.q = Queue(self.path, clock=lambda: self.now)

    def submit(self, task='sum_numbers', key='k', **kwargs):
        # Advance the injected clock so created times order the jobs: with equal
        # created times the tie-break is a random uuid, and these tests are about
        # the cap, not about which tied job goes first.
        self.now += 1
        payload = {'numbers': [1]} if task == 'sum_numbers' else {'text': 'hi there'}
        return self.q.submit(task, payload, key=key, **kwargs)

    def test_cap_skips_the_capped_task_and_runs_another(self):
        self.q.set_task_limit('sum_numbers', 1)
        first = self.submit('sum_numbers', 'a')
        second = self.submit('sum_numbers', 'b')
        other = self.submit('word_count', 'c')
        claimed = self.q.claim()
        self.assertEqual(claimed['id'], first)
        # The other sum_numbers job is skipped, not blocking: word_count runs.
        self.assertEqual(self.q.claim()['id'], other)
        self.assertIsNone(self.q.claim())
        self.assertEqual(self.q.get(second)['state'], 'queued')

    def test_completed_job_releases_the_cap(self):
        self.q.set_task_limit('sum_numbers', 1)
        self.submit('sum_numbers', 'a')
        second = self.submit('sum_numbers', 'b')
        job = self.q.claim()
        self.q.complete(job['id'], job['token'], {'total': 1})
        again = self.q.claim()
        self.assertEqual(again['id'], second)

    def test_expired_lease_releases_the_cap(self):
        self.q.set_task_limit('sum_numbers', 1)
        self.submit('sum_numbers', 'a')
        second = self.submit('sum_numbers', 'b')
        first = self.q.claim(lease_seconds=10)
        self.now += 11
        # Reaping the expired attempt frees the slot, so the waiting job runs.
        again = self.q.claim()
        self.assertEqual(again['id'], second)
        self.assertEqual(self.q.get(first['id'])['state'], 'queued')
        self.assertEqual(self.q.get(first['id'])['attempts'], 1)

    def test_removing_the_cap_allows_the_claim(self):
        self.q.set_task_limit('sum_numbers', 1)
        self.submit('sum_numbers', 'a')
        second = self.submit('sum_numbers', 'b')
        self.q.claim()
        self.assertIsNone(self.q.claim())
        self.q.set_task_limit('sum_numbers', 0)
        self.assertEqual(self.q.claim()['id'], second)
        self.assertEqual(self.q.task_limits(), {})
        self.q.set_task_limit('sum_numbers', 2)
        self.q.set_task_limit('sum_numbers', None)
        self.assertEqual(self.q.task_limits(), {})

    def test_lowering_a_cap_leaves_running_jobs_alone(self):
        self.submit('sum_numbers', 'a')
        self.submit('sum_numbers', 'b')
        self.q.claim()
        self.q.claim()
        self.assertEqual(self.q.counts()['running'], 2)
        self.q.set_task_limit('sum_numbers', 1)
        self.assertEqual(self.q.counts()['running'], 2)
        third = self.submit('sum_numbers', 'c')
        self.assertIsNone(self.q.claim())
        self.assertEqual(self.q.get(third)['state'], 'queued')

    def test_limits_persist_across_reopen(self):
        self.q.set_task_limit('sum_numbers', 2)
        self.assertEqual(Queue(self.path, clock=lambda: 2000.).task_limits(),
                         {'sum_numbers': 2})

    def test_validation(self):
        for bad in ('', None, 5, 'x' * 101):
            with self.assertRaises(ValueError):
                self.q.set_task_limit(bad, 1)
        for bad in (True, -1, 1001, 'two', 1.5):
            with self.assertRaises(ValueError):
                self.q.set_task_limit('sum_numbers', bad)

    def test_reporting(self):
        self.q.set_task_limit('sum_numbers', 3)
        self.submit('sum_numbers', 'a')
        self.q.claim()
        self.assertEqual(self.q.task_limits(), {'sum_numbers': 3})
        self.assertEqual(self.q.running_by_task(), {'sum_numbers': 1})

    def test_concurrent_claims_respect_the_cap(self):
        self.q.set_task_limit('sum_numbers', 1)
        for i in range(4):
            self.submit('sum_numbers', 'k%d' % i)
        results = []
        lock = threading.Lock()

        def worker():
            claimed = self.q.claim(lease_seconds=60)
            with lock:
                results.append(claimed)

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        claimed = [r for r in results if r is not None]
        self.assertEqual(len(claimed), 1)
        self.assertEqual(self.q.counts()['running'], 1)
        self.assertEqual(self.q.counts()['queued'], 3)


if __name__ == '__main__':
    unittest.main()
