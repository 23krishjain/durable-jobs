import tempfile
import unittest
from pathlib import Path

from durable_jobs.metrics import CONTENT_TYPE, render
from durable_jobs.queue import Queue, STATES


def values(**overrides):
    base = {'jobs': {state: 0 for state in STATES},
            'oldest_queued_seconds': None, 'next_due_seconds': None,
            'database_bytes': 4096}
    base.update(overrides)
    return base


class RenderTests(unittest.TestCase):
    def test_state_counts_are_emitted_in_order(self):
        text = render(values(jobs={'queued': 3, 'running': 1, 'succeeded': 7,
                                   'dead': 2, 'canceled': 0}))
        lines = text.splitlines()
        self.assertIn('# TYPE durable_jobs_jobs gauge', lines)
        self.assertEqual([line for line in lines if line.startswith('durable_jobs_jobs{')],
                         ['durable_jobs_jobs{state="queued"} 3',
                          'durable_jobs_jobs{state="running"} 1',
                          'durable_jobs_jobs{state="succeeded"} 7',
                          'durable_jobs_jobs{state="dead"} 2',
                          'durable_jobs_jobs{state="canceled"} 0'])

    def test_every_family_has_help_and_type(self):
        text = render(values(oldest_queued_seconds=12.5, next_due_seconds=0))
        for name in ('durable_jobs_jobs', 'durable_jobs_oldest_queued_seconds',
                     'durable_jobs_next_due_seconds', 'durable_jobs_database_bytes'):
            self.assertIn('# HELP %s ' % name, text)
            self.assertIn('# TYPE %s gauge' % name, text)

    def test_numbers_are_plain_decimals(self):
        text = render(values(oldest_queued_seconds=12.5, next_due_seconds=0.0,
                             database_bytes=20480))
        self.assertIn('durable_jobs_oldest_queued_seconds 12.5\n', text)
        self.assertIn('durable_jobs_next_due_seconds 0\n', text)
        self.assertIn('durable_jobs_database_bytes 20480\n', text)
        self.assertNotIn('e+', text)

    def test_nothing_queued_omits_the_sample_but_keeps_the_family(self):
        text = render(values())
        self.assertIn('# TYPE durable_jobs_oldest_queued_seconds gauge', text)
        samples = [line for line in text.splitlines() if not line.startswith('#')]
        self.assertEqual([line for line in samples
                          if line.startswith(('durable_jobs_oldest_queued_seconds',
                                              'durable_jobs_next_due_seconds'))], [])

    def test_content_type_is_prometheus_text(self):
        self.assertTrue(CONTENT_TYPE.startswith('text/plain; version=0.0.4'))

    def test_output_ends_with_one_newline(self):
        text = render(values(oldest_queued_seconds=1, next_due_seconds=2))
        self.assertTrue(text.endswith('\n'))
        self.assertFalse(text.endswith('\n\n'))


class QueueMetricsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.now = 5000.
        self.q = Queue(Path(self.tmp.name) / 'jobs.db', clock=lambda: self.now)

    def submit(self, key='k', **kwargs):
        return self.q.submit('sum_numbers', {'numbers': [1]}, key=key, **kwargs)

    def test_counts_and_ages(self):
        first = self.submit('a')
        self.now += 30
        self.submit('b', delay=100)
        self.now += 10
        out = self.q.metrics()
        self.assertEqual(out['jobs']['queued'], 2)
        self.assertEqual(out['jobs']['succeeded'], 0)
        self.assertAlmostEqual(out['oldest_queued_seconds'], 40, places=6)
        # The immediate job is due now, so the next-due gauge is 0, not 90.
        self.assertEqual(out['next_due_seconds'], 0)
        self.assertGreater(out['database_bytes'], 0)
        job = self.q.claim()
        self.assertEqual(job['id'], first)
        self.assertAlmostEqual(self.q.metrics()['next_due_seconds'], 90, places=6)

    def test_nothing_queued_has_no_age(self):
        ident = self.submit()
        job = self.q.claim()
        self.q.complete(ident, job['token'], {'total': 1})
        out = self.q.metrics()
        self.assertEqual(out['jobs']['succeeded'], 1)
        self.assertIsNone(out['oldest_queued_seconds'])
        self.assertIsNone(out['next_due_seconds'])

    def test_payloads_and_errors_never_reach_the_exposition(self):
        ident = self.submit()
        job = self.q.claim()
        self.q.fail(ident, job['token'], retry_delay=1, reason='secret-reason-text')
        text = render(self.q.metrics())
        self.assertNotIn(ident, text)
        self.assertNotIn('secret-reason-text', text)
        self.assertNotIn('sum_numbers', text)
        self.assertNotIn('"numbers"', text)


if __name__ == '__main__':
    unittest.main()
