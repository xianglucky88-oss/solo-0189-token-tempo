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
