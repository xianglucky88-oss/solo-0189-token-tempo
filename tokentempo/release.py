"""Nondecreasing per-station release constraints in the external time domain."""
from dataclasses import dataclass
from .clock import time


@dataclass(frozen=True)
class Release:
    start: object = 0
    cadence: object = 0
    times: tuple = ()

    def __post_init__(self):
        start, cadence = time(self.start), time(self.cadence)
        samples = tuple(map(time, self.times))
        if start < 0 or cadence < 0 or any(x < 0 for x in samples) or tuple(sorted(samples)) != samples:
            raise ValueError('release constraints must be nonnegative and nondecreasing')
        object.__setattr__(self, 'start', start)
        object.__setattr__(self, 'cadence', cadence)
        object.__setattr__(self, 'times', samples)

    def at(self, index):
        return max(self.start + self.cadence * index, self.times[min(index, len(self.times) - 1)] if self.times else 0)
