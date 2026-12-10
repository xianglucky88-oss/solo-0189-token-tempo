"""Return a genuine initial token-free cycle, excluding merely blocked dependants."""
from .adjacency import adjacency
from .zero_delay import order


class Deadlock(ValueError):
    def __init__(self, channels):
        super().__init__(f'token-free feedback cycle: {channels}')
        self.channels = channels


def witness(network):
    _, trapped = order(network)
    outgoing = adjacency(network)
    active, path, finished = {}, [], set()

    def visit(station):
        active[station] = len(path)
        for edge in outgoing[station]:
            if edge.tokens or edge.destination not in trapped:
                continue
            if edge.destination in active:
                return tuple(path[active[edge.destination]:] + [edge.key])
            if edge.destination not in finished:
                path.append(edge.key)
                found = visit(edge.destination)
                path.pop()
                if found:
                    return found
        del active[station]
        finished.add(station)
        return ()

    for node in sorted(trapped):
        if node not in finished:
            found = visit(node)
            if found:
                return found
    return ()
