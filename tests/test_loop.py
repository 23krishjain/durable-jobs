import tempfile
import unittest
from pathlib import Path

from durable_jobs.queue import Queue
from durable_jobs.worker import run_loop


class FakeClock:
    """Advanceable clock shared by the queue and the loop's injected sleeper."""

    def __init__(self, now=10000.):
        self.now = now
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


class LoopTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.clock = FakeClock()
        self.q = Queue(Path(self.tmp.name) / 'jobs.db', clock=self.clock)

    def submit(self, key='k', **kwargs):
        return self.q.submit('sum_numbers', {'numbers': [1, 2]}, key=key, **kwargs)

    def test_runs_a_job_and_stops_at_max_jobs(self):
        self.submit()
        ran = run_loop(self.q, max_jobs=1, sleeper=self.clock.sleep, supervised=False)
        self.assertEqual(ran, 1)
        self.assertEqual(self.q.counts()['succeeded'], 1)

    def test_sleeps_idle_when_nothing_is_queued(self):
        def stop():
            return len(self.clock.sleeps) >= 3
        ran = run_loop(self.q, idle_sleep=2.0, stop=stop, sleeper=self.clock.sleep, supervised=False)
        self.assertEqual(ran, 0)
        self.assertEqual(self.clock.sleeps, [2.0, 2.0, 2.0])

    def test_sleeps_exactly_until_the_next_job_is_due(self):
        self.submit('a', delay=5)
        ran = run_loop(self.q, max_jobs=1, sleeper=self.clock.sleep, supervised=False)
        self.assertEqual(ran, 1)
        self.assertEqual(self.clock.sleeps, [5.0])
        self.assertEqual(self.q.counts()['succeeded'], 1)

    def test_caps_a_long_wait_so_the_worker_can_notice_stop(self):
        self.submit('a', delay=3600)
        ran = run_loop(self.q, max_sleep=10.0, max_jobs=1, sleeper=self.clock.sleep, supervised=False)
        self.assertEqual(ran, 1)
        self.assertEqual(self.clock.sleeps, [10.0] * 360)

    def test_stop_is_checked_before_waiting(self):
        self.submit('a', delay=60)
        ran = run_loop(self.q, stop=lambda: True, sleeper=self.clock.sleep, supervised=False)
        self.assertEqual(ran, 0)
        self.assertEqual(self.clock.sleeps, [])

    def test_heartbeats_while_idle(self):
        def stop():
            return len(self.clock.sleeps) >= 2
        run_loop(self.q, worker_id='w1', idle_sleep=1.0, stop=stop,
                 sleeper=self.clock.sleep, supervised=False)
        self.assertEqual([w['worker_id'] for w in self.q.workers()], ['w1'])

    def test_validation(self):
        with self.assertRaises(ValueError):
            run_loop(self.q, max_jobs=0)
        with self.assertRaises(ValueError):
            run_loop(self.q, idle_sleep=0)
        with self.assertRaises(ValueError):
            run_loop(self.q, max_sleep=-1)

    def test_supervised_path_is_the_default(self):
        self.submit()
        ran = run_loop(self.q, max_jobs=1, sleeper=self.clock.sleep)
        self.assertEqual(ran, 1)
        self.assertEqual(self.q.counts()['succeeded'], 1)


if __name__ == '__main__':
    unittest.main()
