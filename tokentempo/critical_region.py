"""Identify all channels in period-attaining cycles from tight phase edges."""
from dataclasses import dataclass
from .components import components
from .model import Network


@dataclass(frozen=True)
class CriticalRegion:
    stations: tuple
    channels: tuple


def critical_regions(network, period, phases):
    levels = dict(phases)
    tight = tuple(edge for edge in network.channels if
                  levels[edge.source] + edge.delay - period * edge.tokens == levels[edge.destination])
    groups = components(Network(network.stations, tight))
    membership = {station: group for group in groups for station in group}
    channels = {group: [] for group in groups}
    for edge in tight:
        group = membership[edge.source]
        if group == membership[edge.destination]:
            channels[group].append(edge.key)
    return tuple(CriticalRegion(group, tuple(sorted(channels[group]))) for group in groups if channels[group])
