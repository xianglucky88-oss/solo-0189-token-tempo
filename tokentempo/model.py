"""Directed timed event graph with immutable names and channel order."""
from dataclasses import dataclass
from .channels import Channel


@dataclass(frozen=True)
class Network:
    stations: tuple
    channels: tuple

    def __post_init__(self):
        stations, channels = tuple(self.stations), tuple(self.channels)
        if not 1 <= len(stations) <= 80 or any(not isinstance(v, str) or not v for v in stations):
            raise ValueError('expected one to eighty named stations')
        keys = set(stations)
        if len(keys) != len(stations):
            raise ValueError('duplicate station')
        if any(not isinstance(e, Channel) or e.source not in keys or e.destination not in keys for e in channels):
            raise ValueError('unknown channel endpoint')
        if len({edge.key for edge in channels}) != len(channels):
            raise ValueError('duplicate channel key')
        object.__setattr__(self, 'stations', stations)
        object.__setattr__(self, 'channels', channels)
