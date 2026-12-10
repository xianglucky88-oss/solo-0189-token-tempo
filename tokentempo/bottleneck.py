"""Validate a concrete cycle witness independently from the cycle enumerator."""
def valid_cycle(network, cycle):
    by_key = {edge.key: edge for edge in network.channels}
    if not cycle.channels or any(key not in by_key for key in cycle.channels):
        return False
    ordered = tuple(by_key[k] for k in cycle.channels)
    return (len({e.source for e in ordered}) == len(ordered) and
            all(x.destination == y.source for x, y in zip(ordered, (*ordered[1:], ordered[0]))) and
            sum(e.delay for e in ordered) == cycle.total_delay and
            sum(e.tokens for e in ordered) == cycle.total_tokens > 0)
