"""Stable channel incidence indexed by station and direction."""
def adjacency(network, *, outgoing=True):
    rows = {name: [] for name in network.stations}
    for edge in network.channels:
        rows[edge.source if outgoing else edge.destination].append(edge)
    return {k: tuple(sorted(v, key=lambda edge: edge.key)) for k, v in rows.items()}
