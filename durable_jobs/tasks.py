"""Allowlisted, deterministic local tasks. No command execution, imports or network."""
import time

MAX_PAUSE = 30


def _check_sum(payload):
    if set(payload) != {'numbers'}:
        raise ValueError('sum_numbers expects only numbers')
    values = payload['numbers']
    if not isinstance(values, list) or len(values) > 1000 or any(type(n) is not int or abs(n) > 10**9 for n in values):
        raise ValueError('numbers must contain at most 1000 bounded integers')


def _check_words(payload):
    if set(payload) != {'text'}:
        raise ValueError('word_count expects only text')
    if not isinstance(payload['text'], str) or len(payload['text']) > 100000:
        raise ValueError('text must be a string of at most 100000 characters')


def _check_pause(payload):
    if set(payload) != {'seconds'}:
        raise ValueError('pause expects only seconds')
    s = payload['seconds']
    if type(s) not in (int, float) or not 0 <= s <= MAX_PAUSE:
        raise ValueError('seconds must be between 0 and %d' % MAX_PAUSE)


def _run_pause(payload):
    time.sleep(payload['seconds'])  # stands in for slow work so timeouts and cancels are testable
    return {'slept': payload['seconds']}


TASKS = {
    'sum_numbers': (_check_sum, lambda p: {'total': sum(p['numbers'])}),
    'word_count': (_check_words, lambda p: {'words': len(p['text'].split())}),
    'pause': (_check_pause, _run_pause),
}


def validate(task, payload):
    if task not in TASKS:
        raise ValueError('unknown task')
    if not isinstance(payload, dict):
        raise ValueError('payload must be an object')
    TASKS[task][0](payload)


def execute(task, payload):
    validate(task, payload)
    return TASKS[task][1](payload)
