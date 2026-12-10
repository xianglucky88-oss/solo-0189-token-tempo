"""Bellman–Ford feasibility and a concrete positive-feedback witness."""
from dataclasses import dataclass
from fractions import Fraction
from math import lcm


@dataclass(frozen=True)
class RatioGraph:
    stations: tuple
    arcs: tuple
    scale: int
    denominator_limit: int
    delay_limit: int

    @classmethod
    def encode(cls, network):
        scale = lcm(*(edge.delay.denominator for edge in network.channels))
        ids = {node: index for index, node in enumerate(network.stations)}
        arcs = tuple((ids[e.source], ids[e.destination], int(e.delay * scale), e.tokens, e)
                     for e in network.channels)
        size = len(network.stations)
        token_limit = sum(sorted((arc[3] for arc in arcs), reverse=True)[:size])
        delay_limit = sum(sorted((arc[2] for arc in arcs), reverse=True)[:size])
        return cls(network.stations, arcs, scale, max(1, token_limit), delay_limit)

    def probe(self, period):
        """Test a period in scaled units with integer relaxations only."""
        denominator = period.denominator
        numerator = period.numerator
        weighted = [(source, dest, delay * denominator - tokens * numerator, edge)
                    for source, dest, delay, tokens, edge in self.arcs]
        count = len(self.stations)
        distance, predecessor = [0] * count, [None] * count
        for _ in range(count):
            changed = None
            for src, dest, weight, edge in weighted:
                following = distance[src] + weight
                if following > distance[dest]:
                    distance[dest] = following
                    predecessor[dest] = (src, edge)
                    changed = dest
            if changed is None:
                phases = tuple(sorted((node, Fraction(level, self.scale * denominator))
                                      for node, level in zip(self.stations, distance, strict=True)))
                return phases, ()
        return None, cycle_from(predecessor, changed)


def cycle_from(predecessor, vertex):
    """Walk into the predecessor cycle, then return edges in forward order."""
    for _ in predecessor:
        vertex, _ = predecessor[vertex]
    origin = vertex
    edges = []
    while True:
        vertex, edge = predecessor[vertex]
        edges.append(edge)
        if vertex == origin:
            return tuple(reversed(edges))
