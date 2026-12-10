"""Audit channel inventory, counting arrivals before any simultaneous consumption."""
from collections import defaultdict


def inventory(network, history):
    by_station = {v: [] for v in network.stations}
    for event in history.events:
        by_station[event.label.station].append(event.time)
    result = {}
    for edge in network.channels:
        changes = defaultdict(lambda: [0, 0])
        for t in by_station[edge.source]:
            changes[t + edge.delay][0] += 1
        for t in by_station[edge.destination]:
            changes[t][1] += 1
        levels = []
        count, peak = edge.tokens, edge.tokens
        for timestamp, (produced, consumed) in sorted(changes.items()):
            count += produced
            peak = max(peak, count)
            count -= consumed
            if count < 0:
                raise ValueError(f'negative inventory on {edge.key} at {timestamp}')
            levels.append((timestamp, count))
        result[edge.key] = {'peak': peak, 'remaining': count, 'timeline': tuple(levels)}
    return result
