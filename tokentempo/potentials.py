"""Produce a verifiable max-plus feasibility certificate for a candidate period."""
from fractions import Fraction
from .clock import time


def certificate(network, period):
    period = time(period)
    if period < 0:
        raise ValueError('period must be nonnegative')
    levels = dict.fromkeys(network.stations, Fraction(0))
    for _ in network.stations:
        updated = False
        for edge in network.channels:
            next_level = levels[edge.source] + edge.delay - period * edge.tokens
            if next_level > levels[edge.destination]:
                levels[edge.destination] = next_level
                updated = True
        if not updated:
            return tuple(sorted(levels.items()))
    return None


def valid(network, period, levels):
    levels = dict(levels)
    return period >= 0 and set(levels) == set(network.stations) and all(
        levels[e.destination] >= levels[e.source] + e.delay - period * e.tokens for e in network.channels)
