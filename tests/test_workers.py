import tempfile
import unittest
from pathlib import Path

from durable_jobs.metrics import render
from durable_jobs.queue import Queue
from durable_jobs.worker import run_one, run_supervised


class WorkerRegistryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'jobs.db'
        self.now = 4000.
        self.q = Queue(self.path, clock=lambda: self.now)

    def submit(self, key='k'):
        self.now += 1
        return self.q.submit('sum_numbers', {'numbers': [1]}, key=key)

    def test_heartbeat_registers_and_updates(self):
        self.q.heartbeat('w1')
        self.now += 5
        self.q.heartbeat('w1')
        workers = self.q.workers()
        self.assertEqual([w['worker_id'] for w in workers], ['w1'])
        self.assertAlmostEqual(workers[0]['seconds_since'], 0.0, places=6)
        self.assertIsNone(workers[0]['job_id'])

    def test_job_id_is_recorded_and_must_exist(self):
        ident = self.submit()
        self.q.heartbeat('w1', job_id=ident)
        self.assertEqual(self.q.workers()[0]['job_id'], ident)
        with self.assertRaises(ValueError):
            self.q.heartbeat('w1', job_id='nope')

    def test_workers_age_out_of_the_window(self):
        self.q.heartbeat('old')
        self.now += 30
        self.q.heartbeat('fresh')
        self.assertEqual([w['worker_id'] for w in self.q.workers(alive_within=10)], ['fresh'])
        self.assertEqual({w['worker_id'] for w in self.q.workers(alive_within=60)},
                         {'old', 'fresh'})
        self.assertAlmostEqual(self.q.workers(alive_within=60)[1]['seconds_since'], 30.0, places=6)

    def test_forget_workers_is_explicit(self):
        self.q.heartbeat('gone')
        self.now += 100
        self.assertEqual(self.q.forget_workers(older_than=60), 1)
        self.assertEqual(self.q.workers(alive_within=1000), [])
        self.assertEqual(self.q.forget_workers(older_than=60), 0)

    def test_validation(self):
        for bad in ('', None, 5, 'x' * 101):
            with self.assertRaises(ValueError):
                self.q.heartbeat(bad)
        with self.assertRaises(ValueError):
            self.q.workers(alive_within=-1)
        with self.assertRaises(ValueError):
            self.q.forget_workers(older_than=-1)

    def test_registry_persists_across_reopen(self):
        self.q.heartbeat('w1')
        self.assertEqual([w['worker_id'] for w in Queue(self.path, clock=lambda: 4001.).workers()],
                         ['w1'])

    def test_metrics_report_alive_workers(self):
        self.q.heartbeat('w1')
        self.assertEqual(self.q.metrics()['workers_alive'], 1)
        self.now += 120
        self.assertEqual(self.q.metrics()['workers_alive'], 0)
        text = render(self.q.metrics())
        self.assertIn('durable_jobs_workers_alive 0\n', text)

    def test_run_one_registers_the_worker_and_clears_the_job(self):
        ident = self.submit()
        run_one(self.q, worker_id='w1')
        self.assertEqual(self.q.get(ident)['state'], 'succeeded')
        workers = self.q.workers()
        self.assertEqual(workers[0]['worker_id'], 'w1')
        self.assertIsNone(workers[0]['job_id'])       # the job it held is released

    def test_run_without_a_worker_id_registers_nothing(self):
        self.submit()
        run_one(self.q)
        self.assertEqual(self.q.workers(), [])

    def test_supervised_run_registers_the_worker(self):
        self.submit()
        run_supervised(self.q, worker_id='w2', task_timeout=10)
        self.assertEqual([w['worker_id'] for w in self.q.workers()], ['w2'])


if __name__ == '__main__':
    unittest.main()
