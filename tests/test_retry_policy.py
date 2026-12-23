import tempfile
import unittest
from pathlib import Path

from durable_jobs.queue import Queue, policy_delay


class PolicyMathTests(unittest.TestCase):
    def test_delay_grows_and_caps(self):
        policy = {'base': 1.0, 'factor': 2.0, 'max_delay': 5.0}
        self.assertEqual(policy_delay(policy, 1), 1.0)
        self.assertEqual(policy_delay(policy, 2), 2.0)
        self.assertEqual(policy_delay(policy, 3), 4.0)
        self.assertEqual(policy_delay(policy, 4), 5.0)     # capped
        self.assertEqual(policy_delay(policy, 10), 5.0)

    def test_factor_one_is_a_constant_delay(self):
        policy = {'base': 3.0, 'factor': 1.0, 'max_delay': 60.0}
        self.assertEqual([policy_delay(policy, n) for n in (1, 2, 9)], [3.0, 3.0, 3.0])


class RetryPolicyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'jobs.db'
        self.now = 5000.
        self.q = Queue(self.path, clock=lambda: self.now)

    def submit(self, key='k', task='sum_numbers'):
        self.now += 1
        payload = {'numbers': [1]} if task == 'sum_numbers' else {'text': 'hi there'}
        return self.q.submit(task, payload, key=key, max_attempts=4)

    def fail_once(self):
        job = self.q.claim()
        self.q.fail(job['id'], job['token'], reason='boom')
        return self.q.get(job['id'])

    def test_policy_drives_the_retry_delay(self):
        self.q.set_retry_policy('sum_numbers', base=10, factor=3, max_delay=100)
        ident = self.submit()
        after_first = self.fail_once()
        self.assertAlmostEqual(after_first['available'] - self.now, 10, places=6)
        self.now = after_first['available']
        after_second = self.fail_once()
        self.assertAlmostEqual(after_second['available'] - self.now, 30, places=6)

    def test_no_policy_keeps_the_one_second_default(self):
        self.submit()
        after = self.fail_once()
        self.assertAlmostEqual(after['available'] - self.now, 1.0, places=6)

    def test_explicit_retry_delay_still_wins(self):
        self.q.set_retry_policy('sum_numbers', base=10, factor=3, max_delay=100)
        self.submit()
        job = self.q.claim()
        self.q.fail(job['id'], job['token'], retry_delay=2, reason='boom')
        self.assertAlmostEqual(self.q.get(job['id'])['available'] - self.now, 2, places=6)

    def test_policies_are_per_task(self):
        self.q.set_retry_policy('sum_numbers', base=10, factor=1, max_delay=10)
        self.submit('a', 'sum_numbers')
        self.submit('b', 'word_count')
        first = self.q.claim()
        self.q.fail(first['id'], first['token'], reason='boom')
        second = self.q.claim()
        self.q.fail(second['id'], second['token'], reason='boom')
        delays = {self.q.get(j['id'])['task']: self.q.get(j['id'])['available'] - self.now
                  for j in (first, second)}
        self.assertAlmostEqual(delays['sum_numbers'], 10.0, places=6)
        self.assertAlmostEqual(delays['word_count'], 1.0, places=6)

    def test_clearing_a_policy_restores_the_default(self):
        self.q.set_retry_policy('sum_numbers', base=10, factor=1, max_delay=10)
        self.assertEqual(self.q.clear_retry_policy('sum_numbers'), 1)
        self.assertEqual(self.q.retry_policies(), {})
        self.submit()
        self.assertAlmostEqual(self.fail_once()['available'] - self.now, 1.0, places=6)

    def test_policies_persist_across_reopen(self):
        self.q.set_retry_policy('word_count', base=2, factor=2, max_delay=8, max_attempts=5)
        reopened = Queue(self.path, clock=lambda: 5000.)
        self.assertEqual(reopened.retry_policies()['word_count'],
                         {'base': 2.0, 'factor': 2.0, 'max_delay': 8.0, 'max_attempts': 5})

    def test_validation(self):
        with self.assertRaises(ValueError):
            self.q.set_retry_policy('', base=1)
        with self.assertRaises(ValueError):
            self.q.set_retry_policy('t', base=0)
        with self.assertRaises(ValueError):
            self.q.set_retry_policy('t', factor=0.5)
        with self.assertRaises(ValueError):
            self.q.set_retry_policy('t', base=5, max_delay=1)
        with self.assertRaises(ValueError):
            self.q.set_retry_policy('t', max_attempts=0)
        with self.assertRaises(ValueError):
            self.q.set_retry_policy('t', max_attempts=21)

    def test_worker_keeps_its_own_backoff_without_a_policy(self):
        from durable_jobs.worker import run_one
        ident = self.q.submit('sum_numbers', {'numbers': ['a']}, key='bad', max_attempts=3)
        run_one(self.q)
        self.assertAlmostEqual(self.q.get(ident)['available'] - self.now, 1.0, places=6)

    def test_worker_defers_to_a_configured_policy(self):
        from durable_jobs.worker import run_one
        self.q.set_retry_policy('sum_numbers', base=7, factor=2, max_delay=60)
        ident = self.q.submit('sum_numbers', {'numbers': ['a']}, key='bad', max_attempts=3)
        run_one(self.q)
        self.assertAlmostEqual(self.q.get(ident)['available'] - self.now, 7.0, places=6)

    def test_a_job_still_dies_by_its_own_attempt_budget(self):
        self.q.set_retry_policy('sum_numbers', base=1, factor=1, max_delay=1, max_attempts=9)
        ident = self.submit()
        for _ in range(4):
            job = self.q.claim()
            self.q.fail(job['id'], job['token'], reason='boom')
            self.now = self.q.get(ident)['available']
        self.assertEqual(self.q.get(ident)['state'], 'dead')
        self.assertEqual(self.q.get(ident)['attempts'], 4)


if __name__ == '__main__':
    unittest.main()
