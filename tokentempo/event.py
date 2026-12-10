"""Record actual firing time and every co-critical incoming cause."""
from dataclasses import dataclass
from fractions import Fraction


@dataclass(frozen=True, order=True)
class Label:
    station: str
    index: int


@dataclass(frozen=True)
class Cause:
    kind: str
    channel: str | None = None
    predecessor: Label | None = None


@dataclass(frozen=True)
class Event:
    label: Label
    time: Fraction
    causes: tuple
