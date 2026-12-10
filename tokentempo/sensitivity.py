"""Re-evaluate individual channel changes with a separate feasibility boundary."""
from .deadlock import Deadlock
from .scenario import revise
from .throughput import throughput


def proposals(network, candidates, max_edges=100000):
    baseline = throughput(network, max_edges)
    reports = []
    for label, changes in candidates:
        try:
            changed = throughput(revise(network, changes), max_edges)
        except Deadlock as problem:
            reports.append((label, None, problem.channels))
        else:
            delta = changed.period_floor - baseline.period_floor if baseline.exact and changed.exact else None
            reports.append((label, delta, changed))
    return tuple(reports)
