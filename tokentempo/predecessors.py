"""Translate channel tokens into upstream round references."""
from fractions import Fraction
from .event import Cause, Label


def lower_bounds(station, index, incoming, events, release):
    yield release.at(index), Cause('release')
    if index:
        previous = Label(station, index - 1)
        yield events[previous].time, Cause('order', predecessor=previous)
    for edge in incoming:
        previous = index - edge.tokens
        if previous < 0:
            yield Fraction(0), Cause('initial_token', edge.key)
        else:
            upstream = Label(edge.source, previous)
            yield events[upstream].time + edge.delay, Cause('channel', edge.key, upstream)
