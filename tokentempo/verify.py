"""Validate a replay and its causes against the independent recurrence."""
from .adjacency import adjacency
from .event import Cause, Label
from .release import Release
from .zero_delay import order


def verify(network, history, releases=None):
    releases = {} if releases is None else releases
    stations = set(network.stations)
    if (type(history.rounds) is not int or history.rounds < 0 or
            not releases.keys() <= stations or order(network)[1]):
        return False
    expected = {Label(v, i) for i in range(history.rounds) for v in stations}
    if (set(history.by_label) != expected or len(history.events) != len(expected) or
            any(history.by_label.get(event.label) != event for event in history.events)):
        return False
    seen = set()
    incoming = adjacency(network, outgoing=False)
    default = Release()
    for event in history.events:
        label = event.label
        if label in seen:
            return False
        station, index = label.station, label.index
        bounds = {Cause('release'): releases.get(station, default).at(index)}
        if index > 0:
            previous = Label(station, index - 1)
            if previous not in seen:
                return False
            bounds[Cause('order', predecessor=previous)] = history.by_label[previous].time
        for edge in incoming[station]:
            if index < edge.tokens:
                bounds[Cause('initial_token', edge.key)] = 0
            else:
                predecessor = Label(edge.source, index - edge.tokens)
                if predecessor not in seen:
                    return False
                bounds[Cause('channel', edge.key, predecessor)] = history.by_label[predecessor].time + edge.delay
        earliest = max(bounds.values())
        causes = {cause for cause, bound in bounds.items() if bound == earliest}
        if event.time != earliest or len(event.causes) != len(causes) or set(event.causes) != causes:
            return False
        seen.add(label)
    return True
