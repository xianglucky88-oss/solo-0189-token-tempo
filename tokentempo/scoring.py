"""Exact score classification under declared component intervals.

A sample is judged by the sum of its score components.  Until a component is
delivered the classifier only knows its declared interval; a delivered
component contributes its exact value.  A class may be published early only
when every assignment of the undelivered components inside their declared
intervals yields the same class.  A positive class includes the threshold,
a negative class must lie strictly below it.
"""
from dataclasses import dataclass
from fractions import Fraction

from .clock import time
from .release import Release

POSITIVE = 'positive'
NEGATIVE = 'negative'


@dataclass(frozen=True)
class Component:
    """One score component with its declared range and eventual value."""

    key: str
    lower: object
    upper: object
    value: object = None
    paths: tuple = ()

    def __post_init__(self):
        if not isinstance(self.key, str) or not self.key:
            raise ValueError('score components need a nonempty key')
        lower, upper = time(self.lower), time(self.upper)
        if lower > upper:
            raise ValueError('component lower bound exceeds upper bound')
        value = None if self.value is None else time(self.value)
        if value is not None and not lower <= value <= upper:
            raise ValueError('component value lies outside its declared interval')
        paths = tuple(self.paths)
        if any(not isinstance(path, str) or not path for path in paths):
            raise ValueError('component paths must be nonempty names')
        if len(set(paths)) != len(paths):
            raise ValueError('duplicate path on a component')
        object.__setattr__(self, 'lower', lower)
        object.__setattr__(self, 'upper', upper)
        object.__setattr__(self, 'value', value)
        object.__setattr__(self, 'paths', paths)

    def interval(self, delivered):
        """Return the contribution range once delivery is known or not."""
        if delivered and self.value is not None:
            return self.value, self.value
        return self.lower, self.upper


@dataclass(frozen=True)
class Sample:
    """One batch item, calibrated to a station round and a deadline."""

    key: str
    station: str
    index: int
    components: tuple
    deadline: object = None

    def __post_init__(self):
        components = tuple(self.components)
        if not isinstance(self.key, str) or not self.key:
            raise ValueError('samples need a nonempty key')
        if not isinstance(self.station, str) or not self.station:
            raise ValueError('samples need a nonempty station')
        if type(self.index) is not int or self.index < 0:
            raise ValueError('sample index must be a nonnegative integer')
        if any(not isinstance(component, Component) for component in components):
            raise ValueError('sample components must be Component instances')
        keys = [component.key for component in components]
        if len(set(keys)) != len(keys):
            raise ValueError('duplicate component key in sample')
        deadline = None if self.deadline is None else time(self.deadline)
        object.__setattr__(self, 'components', components)
        object.__setattr__(self, 'deadline', deadline)

    def component(self, key):
        for component in self.components:
            if component.key == key:
                return component
        raise KeyError(key)


@dataclass(frozen=True)
class Batch:
    """Samples sharing one threshold and per-station release calibration."""

    samples: tuple
    threshold: object
    releases: object = None
    deadlines: object = None

    def __post_init__(self):
        samples = tuple(self.samples)
        if not samples:
            raise ValueError('a batch needs at least one sample')
        if any(not isinstance(sample, Sample) for sample in samples):
            raise ValueError('batch samples must be Sample instances')
        keys = [sample.key for sample in samples]
        if len(set(keys)) != len(keys):
            raise ValueError('duplicate sample key in batch')
        threshold = time(self.threshold)
        releases = {} if self.releases is None else dict(self.releases)
        if any(not isinstance(value, Release) for value in releases.values()):
            raise ValueError('batch releases must be Release instances')
        deadlines = {} if self.deadlines is None else {
            key: time(value) for key, value in dict(self.deadlines).items()}
        if not deadlines.keys() <= set(keys):
            raise ValueError('deadline refers to no batch sample')
        object.__setattr__(self, 'samples', samples)
        object.__setattr__(self, 'threshold', threshold)
        object.__setattr__(self, 'releases', releases)
        object.__setattr__(self, 'deadlines', deadlines)

    def release_at(self, station, index):
        return self.releases.get(station, Release()).at(index)

    def release_time(self, sample):
        """Item release moment, using the existing per-round release convention."""
        return self.release_at(sample.station, sample.index)


@dataclass(frozen=True)
class Judgement:
    category: str | None
    low: Fraction
    high: Fraction

    @property
    def decided(self):
        return self.category is not None


def judge(components, delivered, threshold):
    """Judge a sample robustly over the declared intervals.

    ``delivered`` names the components whose exact value is known.  The result
    is positive when the smallest consistent total reaches the threshold and
    negative when the largest consistent total stays strictly below it.
    """
    threshold = time(threshold)
    delivered = frozenset(delivered)
    low = high = Fraction(0)
    for component in components:
        lower, upper = component.interval(component.key in delivered)
        low += lower
        high += upper
    if low >= threshold:
        return Judgement(POSITIVE, low, high)
    if high < threshold:
        return Judgement(NEGATIVE, low, high)
    return Judgement(None, low, high)


def total(sample):
    """Return the exact total when every component has a known value."""
    return sum((component.value for component in sample.components if component.value is not None),
               Fraction(0))
