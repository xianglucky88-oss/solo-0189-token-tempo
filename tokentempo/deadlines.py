"""Check hard event deadlines against a complete finite replay."""
from .clock import time


def violations(history, bounds):
    missed = []
    for label, deadline in sorted(bounds.items()):
        deadline = time(deadline)
        event = history.by_label[label]
        if event.time > deadline:
            missed.append((label, event.time-deadline, event.causes))
    return tuple(missed)
