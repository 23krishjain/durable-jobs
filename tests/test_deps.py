import tempfile
import unittest
from pathlib import Path

from durable_jobs.queue import Queue


class DependencyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'jobs.db'
        self.now = 3000.
        self.q = Queue(self.path, clock=lambda: self.now)

    def submit(self, key='k', task='sum_numbers', **kwargs):
        self.now += 1
        payload = {'numbers': [1]} if task == 'sum_numbers' else {'text': 'hi there'}
        return self.q.submit(task, payload, key=key, **kwargs)

    def finish(self, job):
        self.q.complete(job['id'], job['token'], {'ok': True})

    def test_dependent_waits_for_success(self):
        first = self.submit('a')
        second = self.submit('b', depends_on=[first])
        self.assertEqual(self.q.dependencies(second), [first])
        self.assertEqual(self.q.dependents(first), [second])
        job = self.q.claim()
        self.assertEqual(job['id'], first)
        self.assertIsNone(self.q.claim())      # dependent is not eligible yet
        self.finish(job)
        self.assertEqual(self.q.claim()['id'], second)

    def test_all_dependencies_must_succeed(self):
        a = self.submit('a')
        b = self.submit('b')
        c = self.submit('c', depends_on=[a, b])
        first = self.q.claim()
        second = self.q.claim()
        self.assertEqual({first['id'], second['id']}, {a, b})
        self.finish(first)
        self.assertIsNone(self.q.claim())
        self.finish(second)
        self.assertEqual(self.q.claim()['id'], c)

    def test_failed_dependency_kills_the_dependent(self):
        first = self.submit('a', max_attempts=1)
        second = self.submit('b', depends_on=[first])
        job = self.q.claim()
        self.q.fail(job['id'], job['token'], retry_delay=1, reason='boom')
        self.assertEqual(self.q.get(first)['state'], 'dead')
        self.assertIsNone(self.q.claim())
        dependent = self.q.get(second)
        self.assertEqual(dependent['state'], 'dead')
        self.assertIn('dependency', dependent['error'])

    def test_canceled_dependency_kills_the_dependent(self):
        first = self.submit('a')
        second = self.submit('b', depends_on=[first])
        self.q.cancel(first)
        self.assertIsNone(self.q.claim())
        self.assertEqual(self.q.get(second)['state'], 'dead')

    def test_replaying_the_dependency_then_the_dependent_works(self):
        first = self.submit('a', max_attempts=1)
        second = self.submit('b', depends_on=[first])
        job = self.q.claim()
        self.q.fail(job['id'], job['token'], retry_delay=1, reason='boom')
        self.q.claim()                                  # sweeps the dependent dead
        self.assertEqual(self.q.get(second)['state'], 'dead')
        self.q.replay(first)
        self.q.replay(second)
        done = self.q.claim()
        self.assertEqual(done['id'], first)
        self.finish(done)
        self.assertEqual(self.q.claim()['id'], second)

    def test_validation(self):
        first = self.submit('a')
        with self.assertRaises(ValueError):
            self.submit('b', depends_on=first)                 # bare string
        with self.assertRaises(ValueError):
            self.submit('c', depends_on=['nope'])
        with self.assertRaises(ValueError):
            self.submit('d', depends_on=[first, first])
        with self.assertRaises(ValueError):
            self.submit('e', depends_on=[7])
        self.assertEqual(self.q.dependencies(first), [])
        with self.assertRaises(KeyError):
            self.q.dependencies('nope')

    def test_edges_persist_across_reopen(self):
        first = self.submit('a')
        second = self.submit('b', depends_on=[first])
        reopened = Queue(self.path, clock=lambda: 3000.)
        self.assertEqual(reopened.dependencies(second), [first])
        self.assertEqual(reopened.get(second)['depends_on'], [first])

    def test_get_reports_dependencies_and_keeps_tokens_private(self):
        first = self.submit('a')
        second = self.submit('b', depends_on=[first])
        out = self.q.get(second)
        self.assertEqual(out['depends_on'], [first])
        self.assertNotIn('token', out)


if __name__ == '__main__':
    unittest.main()
