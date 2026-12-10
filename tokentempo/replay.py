"""Compute the least feasible firing schedule by dependency order."""
from .adjacency import adjacency
from .deadlock import Deadlock, witness
from .event import Event, Label
from .history import History
from .predecessors import lower_bounds
from .release import Release
from .zero_delay import order


def replay(network, rounds, releases=None, *, max_events=100000):
    releases = {} if releases is None else dict(releases)
    if type(rounds) is not int or rounds < 0 or type(max_events) is not int or max_events < 0:
        raise ValueError('invalid replay limit')
    if rounds * len(network.stations) > max_events:
        raise ValueError('round count would exceed event budget')
    if not releases.keys() <= set(network.stations):
        raise ValueError('release refers to unknown station')
    topology, blocked = order(network)
    if blocked:
        raise Deadlock(witness(network))
    incoming = adjacency(network, outgoing=False)
    clocks = {station: releases.get(station, Release()) for station in topology}
    events = {}
    for index in range(rounds):
        for station in topology:
            constraints = tuple(lower_bounds(station, index, incoming[station], events, clocks[station]))
            earliest = max(bound for bound, _ in constraints)
            label = Label(station, index)
            events[label] = Event(label, earliest, tuple(cause for bound, cause in constraints if bound == earliest))
    return History.create(events.values(), rounds)
