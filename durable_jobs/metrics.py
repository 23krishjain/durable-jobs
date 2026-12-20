"""Prometheus text exposition for the queue, with no client library.

Only aggregates leave this module: per-state counts, how long the oldest queued
job has waited, and when the next job is due. No job ids, payloads, results or
error strings are exported, so there is nothing here that needs label escaping
and nothing that leaks document content. Metric names are a public contract
once something scrapes them; renaming one is a breaking change.
"""
from .queue import STATES

PREFIX = 'durable_jobs'
CONTENT_TYPE = 'text/plain; version=0.0.4; charset=utf-8'


def _number(value):
    """Prometheus wants plain decimal text, not Python's repr."""
    if isinstance(value, int):
        return str(value)
    text = ('%.6f' % float(value)).rstrip('0').rstrip('.')
    return text or '0'


def _family(lines, name, help_text, samples):
    """samples: list of (label-suffix, value). An empty list emits the header only."""
    lines.append('# HELP %s %s' % (name, help_text))
    lines.append('# TYPE %s gauge' % name)
    for suffix, value in samples:
        lines.append('%s%s %s' % (name, suffix, _number(value)))


def render(values):
    """values is the dict from Queue.metrics(); returns the exposition text."""
    jobs = values['jobs']
    lines = []
    _family(lines, PREFIX + '_jobs', 'Jobs currently in each state.',
            [('{state="%s"}' % state, jobs.get(state, 0)) for state in STATES])
    # Undefined rather than zero when nothing is queued: "no queued job" is not
    # the same statement as "a queued job has waited zero seconds".
    oldest = values.get('oldest_queued_seconds')
    _family(lines, PREFIX + '_oldest_queued_seconds',
            'Seconds the oldest queued job has been waiting.',
            [] if oldest is None else [('', oldest)])
    due = values.get('next_due_seconds')
    _family(lines, PREFIX + '_next_due_seconds',
            'Seconds until the next queued job may be claimed (0 means due now).',
            [] if due is None else [('', due)])
    _family(lines, PREFIX + '_database_bytes', 'Size of the SQLite database file.',
            [('', values['database_bytes'])])
    alive = values.get('workers_alive')
    _family(lines, PREFIX + '_workers_alive',
            'Workers that sent a heartbeat within the liveness window.',
            [] if alive is None else [('', alive)])
    return '\n'.join(lines) + '\n'
