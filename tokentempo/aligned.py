"""Compare exact event delays between two finite deployment replays."""
from .replay import replay


def compare(before, after, rounds, releases=None):
    if set(before.stations) != set(after.stations):
        raise ValueError('replays require common stations')
    left, right = replay(before, rounds, releases), replay(after, rounds, releases)
    delta = {key: right.by_label[key].time - event.time for key, event in left.by_label.items()}
    return left, right, delta
