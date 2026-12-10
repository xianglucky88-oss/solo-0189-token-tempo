"""Order same-round dependencies with Kahn's algorithm."""
from heapq import heapify, heappop, heappush
from .adjacency import adjacency


def order(network):
    debts = dict.fromkeys(network.stations, 0)
    for channel in network.channels:
        if not channel.tokens:
            debts[channel.destination] += 1
    active = [station for station, debt in debts.items() if not debt]
    heapify(active)
    outgoing, scheduled = adjacency(network), []
    while active:
        source = heappop(active)
        scheduled.append(source)
        for edge in outgoing[source]:
            if not edge.tokens:
                debts[edge.destination] -= 1
                if not debts[edge.destination]:
                    heappush(active, edge.destination)
    return tuple(scheduled), frozenset(station for station, debt in debts.items() if debt)
