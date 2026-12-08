"""Bulk replay, terminal pruning and finished-timestamp bookkeeping."""
from pathlib import Path
import sqlite3
import tempfile
import unittest

from durable_jobs.queue import Queue


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'jobs.db'
        self.now = 100.
        self.q = Queue(self.path, clock=lambda: self.now)

    def job(self, key='k', **kw):
        return self.q.submit('sum_numbers', {'numbers': [1]}, key=key, **kw)

    def kill(self, key='k'):
        ident = self.job(key, max_attempts=1)
        j = self.q.claim()
        self.q.fail(j['id'], j['token'], reason='boom')
        return ident


class FinishedTimestampTests(Base):
    def test_terminal_transitions_set_finished(self):
        done = self.job('a')
        j = self.q.claim()
        self.q.complete(done, j['token'], {'total': 1})
        dead = self.kill('b')
        canceled = self.job('c')
        self.q.cancel(canceled)
        for ident, state in ((done, 'succeeded'), (dead, 'dead'), (canceled, 'canceled')):
            got = self.q.get(ident)
            self.assertEqual(got['state'], state)
            self.assertEqual(got['finished'], 100., state)

    def test_requeue_and_replay_clear_finished(self):
        retried = self.job('a', max_attempts=2)
        j = self.q.claim()
        self.q.fail(j['id'], j['token'], reason='once')
        self.assertIsNone(self.q.get(retried)['finished'])
        dead = self.kill('b')
        self.q.replay(dead)
        self.assertIsNone(self.q.get(dead)['finished'])

    def test_lease_recovery_sets_finished_for_dead_and_canceled(self):
        dead = self.job('a', max_attempts=1)
        self.q.claim(lease_seconds=10)
        self.now += 20
        self.q.claim()  # recovery pass
        self.assertEqual(self.q.get(dead)['finished'], 120.)
        canceled = self.job('b')
        self.q.claim(lease_seconds=10)
        self.q.cancel(canceled)
        self.now += 20
        self.q.claim()
        got = self.q.get(canceled)
        self.assertEqual((got['state'], got['finished']), ('canceled', 140.))


class ReplayAllTests(Base):
    def test_replays_only_dead_jobs(self):
        a, b = self.kill('a'), self.kill('b')
        queued = self.job('c')
        done = self.job('d')
        # Fixed clock ties created/available; claim the intended job by looping.
        while True:
            j = self.q.claim()
            if j['id'] == done:
                break
            self.q.fail(j['id'], j['token'], retry_delay=1000, reason='not this one')
        self.q.complete(done, j['token'], {'total': 1})
        self.assertEqual(self.q.replay_all(), 2)
        self.assertEqual(self.q.get(a)['state'], 'queued')
        self.assertEqual(self.q.get(b)['state'], 'queued')
        self.assertEqual(self.q.get(queued)['state'], 'queued')
        self.assertEqual(self.q.get(done)['state'], 'succeeded')
        self.assertEqual(self.q.get(a)['replays'], 1)

    def test_max_attempts_override_and_validation(self):
        a = self.kill('a')
        self.assertEqual(self.q.replay_all(max_attempts=5), 1)
        self.assertEqual(self.q.get(a)['max_attempts'], 5)
        for bad in (0, 21, 1.5, '3'):
            with self.assertRaises(ValueError):
                self.q.replay_all(max_attempts=bad)
        self.assertEqual(self.q.replay_all(), 0)  # nothing dead left


class PruneTests(Base):
    def test_prune_respects_age_and_state(self):
        old = self.kill('a')           # finished at 100
        self.now = 200.
        recent = self.kill('b')        # finished at 200
        self.assertEqual(self.q.prune('dead', older_than=50), 1)
        with self.assertRaises(KeyError):
            self.q.get(old)
        self.assertEqual(self.q.get(recent)['state'], 'dead')
        self.assertEqual(self.q.prune('dead', older_than=50), 0)

    def test_prune_terminal_states_only_and_validates(self):
        queued = self.job('a')
        self.now += 10_000
        for bad in ('queued', 'running', 'gone'):
            with self.assertRaises(ValueError):
                self.q.prune(bad, older_than=1)
        for bad in (0, -1, float('nan'), '60'):
            with self.assertRaises(ValueError):
                self.q.prune('dead', older_than=bad)
        self.assertEqual(self.q.prune('dead', older_than=1), 0)
        self.assertEqual(self.q.get(queued)['state'], 'queued')

    def test_prune_falls_back_to_created_for_old_rows(self):
        old = self.kill('a')
        with sqlite3.connect(self.path) as con:
            con.execute('UPDATE jobs SET finished=NULL WHERE id=?', (old,))
        self.now += 10_000
        self.assertEqual(self.q.prune('dead', older_than=100), 1)

    def test_day_five_database_gains_finished_column(self):        # Simulate a Day-5 database: replays column, no finished column.
        other = Path(self.tmp.name) / 'old.db'
        with sqlite3.connect(other) as con:
            con.execute('''CREATE TABLE jobs (
                id TEXT PRIMARY KEY, idem TEXT NOT NULL UNIQUE,
                task TEXT NOT NULL, payload TEXT NOT NULL,
                state TEXT NOT NULL CHECK(state IN ('queued','running','succeeded','dead','canceled')),
                attempts INTEGER NOT NULL, max_attempts INTEGER NOT NULL,
                available REAL NOT NULL, lease_until REAL, token TEXT,
                result TEXT, error TEXT, created REAL NOT NULL,
                cancel_requested INTEGER NOT NULL DEFAULT 0,
                replays INTEGER NOT NULL DEFAULT 0)''')
        q = Queue(other, clock=lambda: 100.)
        ident = q.submit('sum_numbers', {'numbers': [1]}, key='k')
        self.assertIn('finished', q.get(ident))
        self.assertIsNone(q.get(ident)['finished'])


class ExportTests(Base):
    def out(self):
        return str(Path(self.tmp.name) / 'archive.jsonl')

    def read_jsonl(self, path):
        import json
        with open(path) as stream:
            return [json.loads(line) for line in stream if line.strip()]

    def test_export_writes_all_terminal_states_oldest_first(self):
        dead = self.kill('a')                       # created+finished 100
        self.now = 200.
        done = self.job('b')
        j = self.q.claim()
        self.q.complete(done, j['token'], {'total': 1})
        self.now = 300.                             # break the created tie
        canceled = self.job('c')
        self.q.cancel(canceled)
        queued = self.job('d')
        self.assertEqual(self.q.export_terminal(self.out()), 3)
        rows = self.read_jsonl(self.out())
        self.assertEqual([r['state'] for r in rows], ['dead', 'succeeded', 'canceled'])
        self.assertEqual(rows[0]['id'], dead)
        self.assertEqual(rows[1]['result'], {'total': 1})
        self.assertEqual(rows[1]['payload'], {'numbers': [1]})
        self.assertNotIn('token', rows[0])
        self.assertIsInstance(rows[2]['cancel_requested'], bool)
        self.assertEqual(self.q.get(queued)['state'], 'queued')  # untouched

    def test_export_filters_by_state_and_age(self):
        self.kill('a')                              # finished 100
        self.now = 200.
        self.kill('b')                              # finished 200
        done = self.job('c')
        j = self.q.claim()
        self.q.complete(done, j['token'], {'total': 1})
        self.assertEqual(self.q.export_terminal(self.out(), 'dead', older_than=50), 1)
        rows = self.read_jsonl(self.out())
        self.assertEqual(len(rows), 1)

    def test_export_validation(self):
        for bad in ('queued', 'running'):
            with self.assertRaises(ValueError):
                self.q.export_terminal(self.out(), bad)
        for bad in (-1, float('nan'), '60'):
            with self.assertRaises(ValueError):
                self.q.export_terminal(self.out(), older_than=bad)
        with self.assertRaises(ValueError):  # missing directory
            self.q.export_terminal(str(Path(self.tmp.name) / 'nope' / 'x.jsonl'))
        self.assertEqual(self.q.export_terminal(self.out()), 0)  # empty archive
        self.assertEqual(self.read_jsonl(self.out()), [])

    def test_prune_with_export_archives_exactly_what_it_deletes(self):
        old = self.kill('a')                        # finished 100
        self.now = 200.
        recent = self.kill('b')                     # finished 200
        archive = self.out()
        self.assertEqual(self.q.prune('dead', older_than=50, export_to=archive), 1)
        rows = self.read_jsonl(archive)
        self.assertEqual([r['id'] for r in rows], [old])
        with self.assertRaises(KeyError):
            self.q.get(old)
        self.assertEqual(self.q.get(recent)['state'], 'dead')

    def test_prune_with_export_and_no_matches_writes_empty_archive(self):
        self.assertEqual(self.q.prune('dead', older_than=1, export_to=self.out()), 0)
        self.assertEqual(self.read_jsonl(self.out()), [])


if __name__ == '__main__':
    unittest.main()
