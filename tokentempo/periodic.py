"""Generate exact steady-phase timestamps only from proven feasible periods."""
from .clock import time
from .event import Label


def steady(report, rounds, start=0):
    if not report.exact or not report.phases:
        raise ValueError('steady schedule needs proven feasible period and phases')
    if type(rounds) is not int or rounds < 0 or rounds * len(report.phases) > 100000:
        raise ValueError('invalid steady horizon')
    start = time(start)
    if start < 0:
        raise ValueError('negative steady start')
    return {Label(node, index): start + phase + report.period_floor * index
            for index in range(rounds) for node, phase in report.phases}
