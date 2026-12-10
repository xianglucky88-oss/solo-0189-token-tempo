"""Translate a fixed event budget to a complete prefix of the same network."""
from .replay import replay


def bounded_prefix(network, requested, max_events, releases=None):
    if any(type(x) is not int or x < 0 for x in (requested, max_events)):
        raise ValueError('invalid bounded replay request')
    allowed = min(requested, max_events // len(network.stations))
    return replay(network, allowed, releases, max_events=max_events), requested - allowed
