"""Reproducible sparse and high-fan-in timed event graphs."""
from fractions import Fraction

from .channels import Channel
from .model import Network
from .release import Release


def pipeline():
    stations = tuple(f'pipe-{i:02}' for i in range(24))
    edges = [Channel(f'forward-{i}', source, destination, Fraction(i % 4, 3))
             for i, (source, destination) in enumerate(zip(stations, stations[1:]))]
    edges.extend(Channel(f'return-{i}', stations[i + 3], stations[i], Fraction(i % 3, 5), 2)
                 for i in range(0, len(stations) - 3, 4))
    return Network(stations, edges), {stations[0]: Release(cadence=Fraction(2, 7))}


def fan_in():
    stations = tuple(f'unit-{i:02}' for i in range(24))
    edges = [Channel(f'input-{source}-{target}', stations[source], stations[target],
                     Fraction((source + target) % 5, (3, 5, 7)[source % 3]))
             for target in range(1, len(stations)) for source in range(max(0, target - 5), target)]
    edges.extend(Channel(f'credit-{target}', stations[-1], stations[target], Fraction(2, 11), 3)
                 for target in range(0, len(stations) - 1, 4))
    releases = {station: Release(times=(0, Fraction(1, 13), Fraction(7, 13)))
                for station in stations[:3]}
    return Network(stations, edges), releases


CASES = {'pipeline': pipeline, 'fan-in': fan_in}
