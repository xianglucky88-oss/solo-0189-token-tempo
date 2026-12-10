"""Extract events fired in a half-open physical time interval."""
from .clock import time


def window(history, low, high):
    low, high = time(low), time(high)
    if low > high:
        raise ValueError('reversed time window')
    return tuple(sorted((e for e in history.events if low <= e.time < high), key=lambda e: (e.time, e.label)))
