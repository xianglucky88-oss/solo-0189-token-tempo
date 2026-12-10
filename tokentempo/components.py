"""Find strongly connected components before feedback-cycle analysis."""
from .adjacency import adjacency


def components(network):
    outgoing = adjacency(network)
    incoming = adjacency(network, outgoing=False)
    order, seen = [], set()

    def finish(v):
        seen.add(v)
        for edge in outgoing[v]:
            if edge.destination not in seen:
                finish(edge.destination)
        order.append(v)

    def collect(v, group):
        seen.add(v)
        group.append(v)
        for edge in incoming[v]:
            if edge.source not in seen:
                collect(edge.source, group)

    for vertex in network.stations:
        if vertex not in seen:
            finish(vertex)
    seen.clear()
    groups = []
    for vertex in reversed(order):
        if vertex not in seen:
            group = []
            collect(vertex, group)
            groups.append(tuple(sorted(group)))
    return tuple(sorted(groups))
