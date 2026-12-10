"""Enumerate concrete feedback cycles with a strict edge-expansion budget."""
from dataclasses import dataclass
from .adjacency import adjacency
from .components import components


@dataclass(frozen=True)
class CycleScan:
    cycles: tuple
    explored: int
    complete: bool


def scan(network, max_edges=100000):
    if type(max_edges) is not int or max_edges < 0:
        raise ValueError('invalid cycle scan budget')
    adjacency_list = adjacency(network)
    cycles, explored = [], 0
    for group in components(network):
        allowed = frozenset(group)
        outgoing = {v: [edge for edge in adjacency_list[v] if edge.destination in allowed] for v in group}
        for root in group:
            def visit(vertex, route, used):
                nonlocal explored
                for edge in outgoing[vertex]:
                    following = edge.destination
                    if following < root or (following in used and following != root):
                        continue
                    if explored == max_edges:
                        return False
                    explored += 1
                    if following == root:
                        cycles.append((*route, edge))
                    elif not visit(following, (*route, edge), used | {following}):
                        return False
                return True
            if not visit(root, (), {root}):
                return CycleScan(tuple(cycles), explored, False)
    return CycleScan(tuple(cycles), explored, True)
