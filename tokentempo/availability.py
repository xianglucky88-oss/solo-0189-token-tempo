"""Enumerate independent fault domains and their rational availability.

A fault domain is a set of delivery paths that share one failure mode: every
path in the domain is available for the whole batch or unavailable for the
whole batch.  Domains fail independently, each with a rational probability.
"""
from dataclasses import dataclass
from fractions import Fraction
from itertools import combinations
from math import lcm


@dataclass(frozen=True)
class Domain:
    key: str
    paths: tuple
    availability: object

    def __post_init__(self):
        if not isinstance(self.key, str) or not self.key:
            raise ValueError('fault domains need a nonempty key')
        paths = tuple(self.paths)
        if not paths or any(not isinstance(path, str) or not path for path in paths):
            raise ValueError('fault domains need nonempty path names')
        if len(set(paths)) != len(paths):
            raise ValueError('duplicate path inside a fault domain')
        availability = _certainty(self.availability)
        object.__setattr__(self, 'paths', paths)
        object.__setattr__(self, 'availability', availability)

    @property
    def failure(self):
        return 1 - self.availability


def _certainty(value):
    if isinstance(value, bool) or not isinstance(value, (int, Fraction)):
        raise TypeError('expected an exact rational availability')
    value = Fraction(value)
    if not 0 <= value <= 1:
        raise ValueError('availability must lie between zero and one')
    return value


@dataclass(frozen=True)
class FailureMode:
    """A maximal set of failed domains, with its probability and weight."""

    failed: tuple
    probability: Fraction
    weight: Fraction


class Availability:
    """Scaled probability table over independent fault-domain failures."""

    def __init__(self, domains):
        domains = tuple(domains)
        if not domains:
            raise ValueError('availability needs at least one fault domain')
        if any(not isinstance(domain, Domain) for domain in domains):
            raise ValueError('availability domains must be Domain instances')
        keys = [domain.key for domain in domains]
        if len(set(keys)) != len(keys):
            raise ValueError('duplicate fault domain key')
        self.domains = domains
        self._by_key = {domain.key: domain for domain in domains}
        self.scale = lcm(*(domain.failure.denominator for domain in domains))

    def domain(self, key):
        try:
            return self._by_key[key]
        except KeyError as exc:
            raise KeyError(f'unknown fault domain: {key}') from exc

    def modes(self):
        """Yield every failure combination with exact probability."""
        count = len(self.domains)
        for size in range(count + 1):
            for chosen in combinations(range(count), size):
                chosen = frozenset(chosen)
                probability = Fraction(1)
                for position, domain in enumerate(self.domains):
                    probability *= domain.failure if position in chosen else domain.availability
                failed = tuple(self.domains[position].key for position in sorted(chosen))
                yield FailureMode(failed, probability, probability * self.scale)

    def probability_of(self, predicate):
        return sum((mode.probability for mode in self.modes() if predicate(frozenset(mode.failed))),
                   Fraction(0))
