"""SQLite-backed local job queue. At-least-once attempts, not exactly-once effects."""
from contextlib import contextmanager
import json
import math
from pathlib import Path
import sqlite3
import time
import uuid


STATES = ('queued', 'running', 'succeeded', 'dead', 'canceled')


class Conflict(ValueError):
    pass


class LostLease(RuntimeError):
    pass


class CancelRequested(RuntimeError):
    """Raised to a lease holder when renewal finds a cancellation request."""


def policy_delay(policy, attempts):
    """Delay after `attempts` failed attempts under a policy row. Capped, never negative."""
    delay = float(policy['base']) * float(policy['factor']) ** max(0, int(attempts) - 1)
    return min(delay, float(policy['max_delay']))


def positive(value, name):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ValueError(name + ' must be positive and finite')


class Queue:
    def __init__(self, path, *, clock=time.time):
        self.path = str(path)
        if self.path == ':memory:':
            raise ValueError('use an on-disk database; connections are short-lived')
        self.clock = clock
        with self._transaction() as con:
            con.execute('''CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY, idem TEXT NOT NULL UNIQUE,
                task TEXT NOT NULL, payload TEXT NOT NULL,
                state TEXT NOT NULL CHECK(state IN ('queued','running','succeeded','dead','canceled')),
                attempts INTEGER NOT NULL, max_attempts INTEGER NOT NULL,
                available REAL NOT NULL, lease_until REAL, token TEXT,
                result TEXT, error TEXT, created REAL NOT NULL,
                cancel_requested INTEGER NOT NULL DEFAULT 0, run_at REAL)''')
            con.execute('''CREATE TABLE IF NOT EXISTS task_limits (
                task TEXT PRIMARY KEY,
                running_limit INTEGER NOT NULL)''')
            con.execute('''CREATE TABLE IF NOT EXISTS job_deps (
                job_id TEXT NOT NULL,
                depends_on TEXT NOT NULL,
                PRIMARY KEY (job_id, depends_on))''')
            con.execute('CREATE INDEX IF NOT EXISTS job_deps_parent ON job_deps(depends_on)')
            con.execute('''CREATE TABLE IF NOT EXISTS retry_policies (
                task TEXT PRIMARY KEY,
                base REAL NOT NULL,
                factor REAL NOT NULL,
                max_delay REAL NOT NULL,
                max_attempts INTEGER)''')
            con.execute('''CREATE TABLE IF NOT EXISTS workers (
                worker_id TEXT PRIMARY KEY,
                last_seen REAL NOT NULL,
                job_id TEXT,
                started REAL NOT NULL)''')
            self._migrate(con)
            con.execute('CREATE INDEX IF NOT EXISTS jobs_ready ON jobs(state, available)')

    @staticmethod
    def _migrate(con):
        # Day-1 databases lack the 'canceled' state and cancel_requested column.
        sql = con.execute("SELECT sql FROM sqlite_master WHERE name='jobs'").fetchone()[0]
        if "'canceled'" not in sql:
            con.execute('ALTER TABLE jobs RENAME TO jobs_old')
            con.execute('DROP INDEX IF EXISTS jobs_ready')
            con.execute('''CREATE TABLE jobs (
                id TEXT PRIMARY KEY, idem TEXT NOT NULL UNIQUE,
                task TEXT NOT NULL, payload TEXT NOT NULL,
                state TEXT NOT NULL CHECK(state IN ('queued','running','succeeded','dead','canceled')),
                attempts INTEGER NOT NULL, max_attempts INTEGER NOT NULL,
                available REAL NOT NULL, lease_until REAL, token TEXT,
                result TEXT, error TEXT, created REAL NOT NULL,
                cancel_requested INTEGER NOT NULL DEFAULT 0, run_at REAL)''')
            con.execute('''INSERT INTO jobs SELECT id,idem,task,payload,state,attempts,max_attempts,
                available,lease_until,token,result,error,created,0,NULL FROM jobs_old''')
            con.execute('DROP TABLE jobs_old')
        cols = [r[1] for r in con.execute('PRAGMA table_info(jobs)')]
        if 'replays' not in cols:
            con.execute('ALTER TABLE jobs ADD COLUMN replays INTEGER NOT NULL DEFAULT 0')
        if 'finished' not in cols:
            # Terminal transition time. NULL for non-terminal jobs and for
            # terminal jobs written before this column existed; pruning falls
            # back to created for those (documented in README/day-06).
            con.execute('ALTER TABLE jobs ADD COLUMN finished REAL')
        if 'run_at' not in cols:
            # Earliest time the job may be claimed (the scheduling column).
            # Rows written before it existed were all claimable at creation.
            con.execute('ALTER TABLE jobs ADD COLUMN run_at REAL')
            con.execute('UPDATE jobs SET run_at=created WHERE run_at IS NULL')
        con.execute('CREATE INDEX IF NOT EXISTS jobs_ready ON jobs(state, available)')

    @contextmanager
    def _transaction(self):
        con = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        con.row_factory = sqlite3.Row
        try:
            con.execute('PRAGMA busy_timeout=5000')
            con.execute('PRAGMA synchronous=FULL')
            con.execute('BEGIN IMMEDIATE')
            yield con
            con.commit()
        except BaseException:
            con.rollback()
            raise
        finally:
            con.close()

    def _now(self):
        value = self.clock()
        if not isinstance(value, (int, float)) or not math.isfinite(value):
            raise ValueError('clock must return finite seconds')
        return value

    @staticmethod
    def _json(value):
        encoded = json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)
        if len(encoded.encode()) > 65536:
            raise ValueError('JSON exceeds 64KiB')
        return encoded

    def submit(self, task, payload, *, key, max_attempts=3, run_at=None, delay=None,
               depends_on=None):
        """Enqueue a job. `run_at` (absolute epoch seconds) or `delay` (seconds
        from now) makes it a scheduled job: no worker can claim it before that
        time. Give at most one of the two; neither means claimable at once.

        A duplicate submit with the same key returns the existing job and does
        NOT move its schedule, so a retried request cannot silently postpone
        work. Re-submitting a key as immediate when it is scheduled (or the
        reverse) is a Conflict rather than a silent mismatch.

        `depends_on` is a list of job ids that must all reach `succeeded` before
        this job can be claimed. Edges only ever point at jobs that already
        exist, so the graph is a DAG by construction and no cycle check is
        needed. A dependency that ends `dead` or `canceled` makes this job
        unrunnable: the next claim marks it dead with a dependency error rather
        than leaving it queued forever."""
        if not isinstance(task, str) or not task or len(task) > 100:
            raise ValueError('task must be 1-100 characters')
        if not isinstance(key, str) or not key or len(key) > 200:
            raise ValueError('key must be 1-200 characters')
        if type(max_attempts) is not int or not 1 <= max_attempts <= 20:
            raise ValueError('max_attempts must be 1-20')
        if run_at is not None and delay is not None:
            raise ValueError('give run_at or delay, not both')
        body, now = self._json(payload), self._now()
        due = now
        if delay is not None:
            self._nonnegative(delay, 'delay')
            due = now + float(delay)
        elif run_at is not None:
            if isinstance(run_at, bool) or not isinstance(run_at, (int, float)) \
                    or not math.isfinite(run_at):
                raise ValueError('run_at must be a finite number of epoch seconds')
            due = max(now, float(run_at))
        scheduled = due > now
        deps = []
        if depends_on is not None:
            if isinstance(depends_on, str) or not isinstance(depends_on, (list, tuple)):
                raise ValueError('depends_on must be a list of job ids')
            for dep in depends_on:
                if not isinstance(dep, str) or not dep:
                    raise ValueError('every dependency must be a non-empty job id')
                if dep in deps:
                    raise ValueError('duplicate dependency: %s' % dep)
                deps.append(dep)
        with self._transaction() as con:
            old = con.execute('SELECT * FROM jobs WHERE idem=?', (key,)).fetchone()
            if old:
                if (old['task'], old['payload'], old['max_attempts']) != (task, body, max_attempts):
                    raise Conflict('idempotency key already names a different request')
                was_scheduled = (old['run_at'] or old['created']) > old['created']
                if was_scheduled != scheduled:
                    raise Conflict('idempotency key already names an %s job' %
                                   ('scheduled' if was_scheduled else 'immediate'))
                return old['id']
            for dep in deps:
                if con.execute('SELECT 1 FROM jobs WHERE id=?', (dep,)).fetchone() is None:
                    raise ValueError('dependency is not a known job id')
            ident = str(uuid.uuid4())
            con.execute('''INSERT INTO jobs
                (id,idem,task,payload,state,attempts,max_attempts,available,created,run_at)
                VALUES (?,?,?,?,'queued',0,?,?,?,?)''',
                (ident, key, task, body, max_attempts, due, now, due))
            for dep in deps:
                con.execute('INSERT INTO job_deps (job_id, depends_on) VALUES (?,?)',
                            (ident, dep))
            return ident

    def claim(self, *, lease_seconds=30):
        positive(lease_seconds, 'lease_seconds')
        now = self._now()
        with self._transaction() as con:
            # Expired attempts consume budget. Requeue or dead-letter atomically.
            con.execute('''UPDATE jobs SET
                state=CASE WHEN cancel_requested THEN 'canceled'
                           WHEN attempts>=max_attempts THEN 'dead' ELSE 'queued' END,
                token=NULL, lease_until=NULL, available=?, error='lease expired',
                finished=CASE WHEN cancel_requested OR attempts>=max_attempts THEN ? ELSE finished END
                WHERE state='running' AND lease_until<=?''', (now, now, now))
            # A dependency that ended dead or canceled can never succeed, so the
            # dependent job is unrunnable: mark it dead here rather than leaving
            # it queued forever with no way to tell why it never ran.
            con.execute('''UPDATE jobs SET state='dead', error='dependency failed', finished=?
                WHERE state='queued' AND EXISTS (
                    SELECT 1 FROM job_deps d JOIN jobs p ON p.id=d.depends_on
                    WHERE d.job_id=jobs.id AND p.state IN ('dead','canceled'))''', (now,))
            row = con.execute('''SELECT * FROM jobs j WHERE state='queued' AND available<=?
                AND (NOT EXISTS (SELECT 1 FROM task_limits l WHERE l.task=j.task)
                     OR (SELECT COUNT(*) FROM jobs r
                         WHERE r.state='running' AND r.task=j.task)
                        < (SELECT l.running_limit FROM task_limits l WHERE l.task=j.task))
                AND NOT EXISTS (SELECT 1 FROM job_deps d JOIN jobs p ON p.id=d.depends_on
                                WHERE d.job_id=j.id AND p.state<>'succeeded')
                ORDER BY available,created,id LIMIT 1''', (now,)).fetchone()
            if row is None:
                return None
            token = str(uuid.uuid4())
            con.execute("UPDATE jobs SET state='running',attempts=attempts+1,token=?,lease_until=? WHERE id=?",
                        (token, now + lease_seconds, row['id']))
            return dict(con.execute('SELECT * FROM jobs WHERE id=?', (row['id'],)).fetchone())

    def _owned(self, con, ident, token, now):
        row = con.execute("SELECT * FROM jobs WHERE id=? AND state='running' AND token=? AND lease_until>?",
                          (ident, token, now)).fetchone()
        if row is None:
            raise LostLease('job is missing, no longer owned or lease expired')
        return row

    def complete(self, ident, token, result):
        encoded, now = self._json(result), self._now()
        with self._transaction() as con:
            self._owned(con, ident, token, now)
            con.execute("UPDATE jobs SET state='succeeded',result=?,token=NULL,lease_until=NULL,error=NULL,finished=? WHERE id=?",
                        (encoded, now, ident))

    def fail(self, ident, token, *, retry_delay=None, reason='task failed'):
        """Record a failed attempt. `retry_delay` wins when given; otherwise the
        task's retry policy decides, and with no policy the delay is 1 second.

        The delay is a property of the queue, not of whoever happened to call
        fail(): a caller that knows better can still override it, but the default
        no longer has to be reimplemented in every worker."""
        if retry_delay is not None:
            positive(retry_delay, 'retry_delay')
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError('reason must be a non-empty string')
        reason = reason.strip()[:500]  # stored for inspection; never put secrets here
        now = self._now()
        with self._transaction() as con:
            row = self._owned(con, ident, token, now)
            state = 'dead' if row['attempts'] >= row['max_attempts'] else 'queued'
            if retry_delay is None:
                policy = con.execute('SELECT * FROM retry_policies WHERE task=?',
                                     (row['task'],)).fetchone()
                retry_delay = (policy_delay(policy, row['attempts'])
                               if policy is not None else 1.0)
            con.execute('''UPDATE jobs SET state=?,available=?,error=?,
                token=NULL,lease_until=NULL,finished=? WHERE id=?''',
                (state, now + float(retry_delay), reason, now if state == 'dead' else None, ident))

    def renew(self, ident, token, *, lease_seconds=30):
        """Extend a live lease from now. Raises CancelRequested if cancel was asked for."""
        positive(lease_seconds, 'lease_seconds')
        now = self._now()
        with self._transaction() as con:
            row = self._owned(con, ident, token, now)
            if row['cancel_requested']:
                raise CancelRequested('cancellation requested; stop and call acknowledge_cancel')
            con.execute('UPDATE jobs SET lease_until=? WHERE id=?', (now + lease_seconds, ident))
            return now + lease_seconds

    def cancel(self, ident):
        """Queued jobs cancel at once. Running jobs only get a request; the owner stops
        cooperatively. Finished jobs are unchanged. Returns the resulting state."""
        with self._transaction() as con:
            row = con.execute('SELECT * FROM jobs WHERE id=?', (ident,)).fetchone()
            if row is None:
                raise KeyError(ident)
            if row['state'] == 'queued':
                con.execute("UPDATE jobs SET state='canceled',error='canceled',finished=? WHERE id=?", (self._now(), ident))
                return 'canceled'
            if row['state'] == 'running':
                con.execute('UPDATE jobs SET cancel_requested=1 WHERE id=?', (ident,))
            return row['state']

    def acknowledge_cancel(self, ident, token):
        """Owner confirms it stopped. Needs the current unexpired token and a request."""
        now = self._now()
        with self._transaction() as con:
            row = self._owned(con, ident, token, now)
            if not row['cancel_requested']:
                raise ValueError('no cancellation was requested')
            con.execute("UPDATE jobs SET state='canceled',token=NULL,lease_until=NULL,error='canceled',finished=? WHERE id=?",
                        (now, ident))

    def list_jobs(self, state=None, *, limit=50):
        """Newest first. Summaries only: no payload, result or lease token."""
        if state is not None and state not in STATES:
            raise ValueError('state must be one of %s' % (STATES,))
        if type(limit) is not int or not 1 <= limit <= 500:
            raise ValueError('limit must be 1-500')
        sql = ('SELECT id,task,state,attempts,max_attempts,replays,error,created,finished,run_at'
               ' FROM jobs')
        args = []
        if state:
            sql += ' WHERE state=?'
            args.append(state)
        with self._transaction() as con:
            rows = con.execute(sql + ' ORDER BY created DESC,id LIMIT ?', (*args, limit)).fetchall()
        return [dict(r) for r in rows]

    def metrics(self):
        """Read-only gauges for monitoring. Aggregates only: no ids, payloads,
        results or error text, so nothing here can leak job content."""
        import os
        now = self._now()
        with self._transaction() as con:
            found = dict(con.execute('SELECT state,count(*) FROM jobs GROUP BY state').fetchall())
            row = con.execute("SELECT MIN(created), MIN(available) FROM jobs "
                              "WHERE state='queued'").fetchone()
        jobs = {state: found.get(state, 0) for state in STATES}
        oldest = due = None
        if row is not None and row[0] is not None:
            oldest = max(0.0, now - float(row[0]))
            due = max(0.0, float(row[1]) - now)
        try:
            size = os.path.getsize(self.path)
        except OSError:
            size = 0
        with self._transaction() as con:
            alive = con.execute('SELECT count(*) FROM workers WHERE last_seen >= ?',
                                (now - self.DEFAULT_ALIVE_WITHIN,)).fetchone()[0]
        return {'jobs': jobs, 'oldest_queued_seconds': oldest,
                'next_due_seconds': due, 'database_bytes': size,
                'workers_alive': alive}

    def next_available_in(self):
        """Seconds until the next queued job may be claimed, or None when no job
        is queued. A poller can sleep this long instead of spinning; a due job
        reports 0."""
        now = self._now()
        with self._transaction() as con:
            row = con.execute("SELECT MIN(available) FROM jobs WHERE state='queued'").fetchone()
        if row is None or row[0] is None:
            return None
        return max(0.0, float(row[0]) - now)

    DEFAULT_ALIVE_WITHIN = 60.0

    def set_retry_policy(self, task, *, base=1.0, factor=2.0, max_delay=60.0, max_attempts=None):
        """Per-task backoff: delay after attempt n is base * factor**(n-1), capped
        at max_delay. A policy of None for max_attempts means the per-job
        max_attempts still decides when a job dies; this table only shapes the
        wait between attempts."""
        if not isinstance(task, str) or not task or len(task) > 100:
            raise ValueError('task must be 1-100 characters')
        positive(base, 'base')
        if isinstance(factor, bool) or not isinstance(factor, (int, float)) \
                or not math.isfinite(factor) or factor < 1:
            raise ValueError('factor must be a finite number >= 1')
        positive(max_delay, 'max_delay')
        if max_delay < base:
            raise ValueError('max_delay must be at least base')
        if max_attempts is not None and (type(max_attempts) is not int
                                         or not 1 <= max_attempts <= 20):
            raise ValueError('max_attempts must be 1-20 or None')
        with self._transaction() as con:
            con.execute('''INSERT INTO retry_policies (task, base, factor, max_delay, max_attempts)
                VALUES (?,?,?,?,?)
                ON CONFLICT(task) DO UPDATE SET base=excluded.base, factor=excluded.factor,
                    max_delay=excluded.max_delay, max_attempts=excluded.max_attempts''',
                (task, float(base), float(factor), float(max_delay), max_attempts))

    def clear_retry_policy(self, task):
        with self._transaction() as con:
            return con.execute('DELETE FROM retry_policies WHERE task=?', (task,)).rowcount

    def retry_policies(self):
        with self._transaction() as con:
            return {r['task']: {'base': r['base'], 'factor': r['factor'],
                                'max_delay': r['max_delay'],
                                'max_attempts': r['max_attempts']}
                    for r in con.execute('SELECT * FROM retry_policies').fetchall()}

    def heartbeat(self, worker_id, *, job_id=None):
        """Record that a worker is alive now, optionally naming the job it holds.

        A registry row per worker, upserted, so a long-lived worker reports
        liveness with one cheap write and no growing history. A worker that
        stops heartbeating simply ages out of `workers()`; nothing is deleted
        behind its back, and `forget_workers` is the explicit cleanup.
        """
        if not isinstance(worker_id, str) or not worker_id or len(worker_id) > 100:
            raise ValueError('worker_id must be 1-100 characters')
        if job_id is not None and not isinstance(job_id, str):
            raise ValueError('job_id must be a job id string or None')
        now = self._now()
        with self._transaction() as con:
            if job_id is not None:
                if con.execute('SELECT 1 FROM jobs WHERE id=?', (job_id,)).fetchone() is None:
                    raise ValueError('job_id is not a known job id')
            con.execute('''INSERT INTO workers (worker_id, last_seen, job_id, started)
                VALUES (?,?,?,?)
                ON CONFLICT(worker_id) DO UPDATE SET last_seen=excluded.last_seen,
                    job_id=excluded.job_id''', (worker_id, now, job_id, now))
        return {'worker_id': worker_id, 'last_seen': now, 'job_id': job_id}

    def workers(self, *, alive_within=DEFAULT_ALIVE_WITHIN):
        """Workers seen within the window, newest first, with their age in seconds."""
        self._nonnegative(alive_within, 'alive_within')
        now = self._now()
        with self._transaction() as con:
            rows = con.execute('''SELECT worker_id, last_seen, job_id FROM workers
                WHERE last_seen >= ? ORDER BY last_seen DESC, worker_id''',
                (now - float(alive_within),)).fetchall()
        return [{'worker_id': r['worker_id'], 'job_id': r['job_id'],
                 'seconds_since': max(0.0, now - float(r['last_seen']))} for r in rows]

    def forget_workers(self, *, older_than=DEFAULT_ALIVE_WITHIN):
        """Delete registry rows not seen for this long. Returns how many went."""
        self._nonnegative(older_than, 'older_than')
        cutoff = self._now() - float(older_than)
        with self._transaction() as con:
            cur = con.execute('DELETE FROM workers WHERE last_seen < ?', (cutoff,))
            return cur.rowcount

    def set_task_limit(self, task, running_limit):
        """Cap how many jobs of one task may run at the same time. A job of a
        capped task is left queued (and skipped) while the cap is reached, so the
        claim returns the next eligible job instead of blocking. A limit of 0 or
        None removes the cap."""
        if not isinstance(task, str) or not task or len(task) > 100:
            raise ValueError('task must be 1-100 characters')
        with self._transaction() as con:
            if running_limit is None or (type(running_limit) is int and running_limit == 0):
                con.execute('DELETE FROM task_limits WHERE task=?', (task,))
                return
            if type(running_limit) is not int or not 1 <= running_limit <= 1000:
                raise ValueError('running_limit must be 1-1000, or None to remove the cap')
            con.execute('INSERT INTO task_limits (task, running_limit) VALUES (?,?) '
                        'ON CONFLICT(task) DO UPDATE SET running_limit=excluded.running_limit',
                        (task, running_limit))

    def task_limits(self):
        """The caps that are set, as {task: running_limit}."""
        with self._transaction() as con:
            return dict(con.execute('SELECT task, running_limit FROM task_limits').fetchall())

    def running_by_task(self):
        """How many jobs of each task are running now, capped tasks or not."""
        with self._transaction() as con:
            return dict(con.execute("SELECT task,count(*) FROM jobs WHERE state='running' "
                                    "GROUP BY task").fetchall())

    def counts(self):
        with self._transaction() as con:
            found = dict(con.execute('SELECT state,count(*) FROM jobs GROUP BY state').fetchall())
        return {s: found.get(s, 0) for s in STATES}

    def replay(self, ident, *, max_attempts=None):
        """Move a dead job back to queued with a fresh attempt budget. Only dead jobs
        qualify. The previous error stays visible until the next attempt changes it.
        An operator decision: replaying a job whose effect is not idempotent can repeat it."""
        if max_attempts is not None and (type(max_attempts) is not int or not 1 <= max_attempts <= 20):
            raise ValueError('max_attempts must be 1-20')
        now = self._now()
        with self._transaction() as con:
            row = con.execute('SELECT * FROM jobs WHERE id=?', (ident,)).fetchone()
            if row is None:
                raise KeyError(ident)
            if row['state'] != 'dead':
                raise Conflict('only dead jobs can be replayed, job is %s' % row['state'])
            con.execute('''UPDATE jobs SET state='queued',attempts=0,available=?,replays=replays+1,
                cancel_requested=0,max_attempts=?,finished=NULL WHERE id=?''',
                        (now, max_attempts or row['max_attempts'], ident))

    def replay_all(self, *, max_attempts=None):
        """Replay every dead job in one transaction. Returns how many.
        Same operator caveat as replay: non-idempotent effects can repeat."""
        if max_attempts is not None and (type(max_attempts) is not int or not 1 <= max_attempts <= 20):
            raise ValueError('max_attempts must be 1-20')
        now = self._now()
        with self._transaction() as con:
            cur = con.execute('''UPDATE jobs SET state='queued',attempts=0,available=?,replays=replays+1,
                cancel_requested=0,finished=NULL,
                max_attempts=COALESCE(?, max_attempts) WHERE state='dead' ''',
                (now, max_attempts))
            return cur.rowcount

    TERMINAL = ('succeeded', 'dead', 'canceled')

    @staticmethod
    def _nonnegative(value, name):
        if isinstance(value, bool) or not isinstance(value, (int, float)) \
                or not math.isfinite(value) or value < 0:
            raise ValueError(name + ' must be a non-negative finite number')

    def _terminal_rows(self, con, state, older_than):
        """Terminal rows matching the filters, oldest first. Age uses finished,
        falling back to created for rows written before the finished column."""
        if state is not None and state not in self.TERMINAL:
            raise ValueError('state must be one of %s' % (self.TERMINAL,))
        self._nonnegative(older_than, 'older_than')
        cutoff = self._now() - older_than
        sql = 'SELECT * FROM jobs WHERE state IN (%s) AND COALESCE(finished, created) <= ?' % (
            ','.join('?' * len(self.TERMINAL)) if state is None else '?')
        args = (tuple(self.TERMINAL) if state is None else (state,)) + (cutoff,)
        return con.execute(sql + ' ORDER BY created, id', args).fetchall()

    @staticmethod
    def _record(row):
        """A job row as an exportable dict: parsed payload/result, no lease token."""
        out = dict(row)
        out.pop('token', None)
        out['cancel_requested'] = bool(out['cancel_requested'])
        out['payload'] = json.loads(out['payload'])
        out['result'] = json.loads(out['result']) if out['result'] is not None else None
        return out

    @staticmethod
    def _write_jsonl(path, records):
        """Atomically write records as JSONL. Parent directory must exist."""
        import os
        import tempfile
        target = Path(path)
        if not target.parent.is_dir():
            raise ValueError('export directory does not exist')
        fd, tmpname = tempfile.mkstemp(dir=str(target.parent), prefix='.export-')
        try:
            with os.fdopen(fd, 'w') as stream:
                for record in records:
                    stream.write(json.dumps(record, sort_keys=True) + '\n')
            os.replace(tmpname, target)
        except BaseException:
            try:
                os.unlink(tmpname)
            except OSError:
                pass
            raise

    def export_terminal(self, path, state=None, *, older_than=0):
        """Write matching terminal jobs to a JSONL file, oldest first.
        Returns how many were exported."""
        with self._transaction() as con:
            rows = self._terminal_rows(con, state, older_than)
        self._write_jsonl(path, [self._record(r) for r in rows])
        return len(rows)

    def prune(self, state, *, older_than, export_to=None):
        """Delete terminal jobs old enough. With export_to, the matching rows
        are archived to a JSONL file first: export happens before deletion, so
        a crash between them leaves the jobs in the database with a duplicate
        archive, never lost. Deletion is permanent once it runs."""
        if state not in self.TERMINAL:
            raise ValueError('state must be one of %s' % (self.TERMINAL,))
        positive(older_than, 'older_than')
        cutoff = self._now() - older_than
        if export_to is not None:
            with self._transaction() as con:
                rows = self._terminal_rows(con, state, older_than)
            self._write_jsonl(export_to, [self._record(r) for r in rows])
            ids = [r['id'] for r in rows]
            if not ids:
                return 0
            with self._transaction() as con:
                cur = con.execute('DELETE FROM jobs WHERE id IN (%s)' %
                                  ','.join('?' * len(ids)), ids)
            return cur.rowcount
        with self._transaction() as con:
            cur = con.execute('DELETE FROM jobs WHERE state=? AND COALESCE(finished, created) <= ?',
                              (state, cutoff))
            return cur.rowcount

    def dependencies(self, ident):
        """Job ids this job waits for, oldest edge first."""
        with self._transaction() as con:
            if con.execute('SELECT 1 FROM jobs WHERE id=?', (ident,)).fetchone() is None:
                raise KeyError(ident)
            return [r[0] for r in con.execute(
                'SELECT depends_on FROM job_deps WHERE job_id=? ORDER BY depends_on',
                (ident,)).fetchall()]

    def dependents(self, ident):
        """Job ids waiting for this job, oldest edge first."""
        with self._transaction() as con:
            return [r[0] for r in con.execute(
                'SELECT job_id FROM job_deps WHERE depends_on=? ORDER BY job_id',
                (ident,)).fetchall()]

    def get(self, ident):
        with self._transaction() as con:
            row = con.execute('SELECT * FROM jobs WHERE id=?', (ident,)).fetchone()
            if row is None:
                raise KeyError(ident)
            out = dict(row)
            out['depends_on'] = [r[0] for r in con.execute(
                'SELECT depends_on FROM job_deps WHERE job_id=? ORDER BY depends_on',
                (ident,)).fetchall()]
            # Ownership tokens are internal capabilities, not status fields.
            del out['token']
            out['cancel_requested'] = bool(out['cancel_requested'])
            out['payload'] = json.loads(out['payload'])
            out['result'] = json.loads(out['result']) if out['result'] is not None else None
            return out
