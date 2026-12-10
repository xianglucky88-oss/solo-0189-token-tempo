"""Distinguish startup latency from observed cadence in the simulated horizon."""
from fractions import Fraction


def observed(history, station):
    times = [event.time for event in history.events if event.label.station == station]
    if not times:
        return None
    intervals = tuple(y-x for x, y in zip(times, times[1:]))
    return {'first': times[0], 'last': times[-1], 'max_gap': max(intervals, default=Fraction(0)),
            'mean_gap': sum(intervals) / len(intervals) if intervals else None}
