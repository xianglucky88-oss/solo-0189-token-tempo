"""Published replay prefix with immutable per-event access."""
from dataclasses import dataclass
from types import MappingProxyType


@dataclass(frozen=True)
class History:
    events: tuple
    by_label: object
    rounds: int

    @classmethod
    def create(cls, events, rounds):
        events = tuple(events)
        return cls(events, MappingProxyType({event.label: event for event in events}), rounds)
