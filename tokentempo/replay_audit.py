"""Check materialized schedules and inventory with independent rules."""
from bisect import bisect_left, bisect_right

from .verify import verify


def check(network, history, releases, inventories):
    if not verify(network, history, releases):
        raise ValueError('replay does not satisfy the earliest-time recurrence')
    if inventories.keys() != {edge.key for edge in network.channels}:
        raise ValueError('inventory does not cover the network channels')
    times = {station: [] for station in network.stations}
    for event in history.events:
        times[event.label.station].append(event.time)
    for edge in network.channels:
        arrivals = [t + edge.delay for t in times[edge.source]]
        departures = times[edge.destination]
        timestamps = sorted(set(arrivals).union(departures))
        peak, level = edge.tokens, edge.tokens
        timeline = []
        for timestamp in timestamps:
            available = edge.tokens + bisect_right(arrivals, timestamp)
            peak = max(peak, available - bisect_left(departures, timestamp))
            level = available - bisect_right(departures, timestamp)
            timeline.append((timestamp, level))
            if level < 0:
                raise ValueError(f'negative inventory in independent check for {edge.key}')
        if inventories[edge.key] != {'peak': peak, 'remaining': level, 'timeline': tuple(timeline)}:
            raise ValueError(f'inventory does not reconcile on {edge.key}')


def check_score_batch(batch, record, plan=None, *, check_minimality=True):
    """Offline replay check for score batches, reusing the independent audit flow.

    The legacy :func:`check` above stays the rule for scoreless token replay;
    this entry point extends the same duty-officer reconciliation discipline to
    shared staging bytes and saturated per-sample scores.  It returns an
    :class:`~tokentempo.score_audit.AuditReport` instead of raising on record
    discrepancies, so callers can report every failure code.
    """
    from .score_audit import audit_record
    return audit_record(batch, record, plan, check_minimality=check_minimality)

