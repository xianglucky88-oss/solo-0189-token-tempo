"""Deliver score components over enabled paths and decide samples early.

A component may be carried by several paths.  An enabled path that stays
available for the whole batch delivers the component once, at the item release
moment plus that path's delay; only the earliest received copy counts.  A
sample is decided as soon as its delivered components pin the class no matter
how the remaining components take values inside their declared intervals.
"""
from dataclasses import dataclass
from fractions import Fraction

from .availability import Availability
from .clock import time
from .scoring import Batch, judge


@dataclass(frozen=True)
class Path:
    """A delivery path with one exact nonnegative delay."""

    key: str
    delay: object = 0

    def __post_init__(self):
        if not isinstance(self.key, str) or not self.key:
            raise ValueError('paths need a nonempty key')
        delay = time(self.delay)
        if delay < 0:
            raise ValueError('path delay must be nonnegative')
        object.__setattr__(self, 'delay', delay)


@dataclass(frozen=True)
class Decision:
    """A sample decision: category, first deliverable moment and deadline."""

    key: str
    category: str | None
    moment: Fraction | None
    deadline: Fraction

    @property
    def decided(self):
        return self.category is not None

    @property
    def undecided(self):
        return self.category is None

    @property
    def on_time(self):
        return self.category is not None and self.moment <= self.deadline

    @property
    def late(self):
        return self.category is not None and self.moment > self.deadline

    @property
    def overdue(self):
        return not self.on_time

    @property
    def overdue_undecided(self):
        return self.category is None

    @property
    def overdue_decided(self):
        return self.category is not None and self.moment > self.deadline


class Paths:
    """Stable path table with integer ids for mask-based evaluation."""

    def __init__(self, paths):
        if isinstance(paths, dict):
            table = dict(paths)
        else:
            table = {path.key: path for path in paths}
        if any(not isinstance(path, Path) for path in table.values()):
            raise ValueError('path table must hold Path instances')
        self.table = table
        self.keys = tuple(sorted(table))
        self.id = {key: position for position, key in enumerate(self.keys)}

    def __len__(self):
        return len(self.keys)

    def mask(self, keys):
        value = 0
        for key in keys:
            try:
                value |= 1 << self.id[key]
            except KeyError as exc:
                raise ValueError(f'unknown path: {key}') from exc
        return value

    def names(self, mask):
        return tuple(key for key, position in self.id.items() if mask >> position & 1)

    def delay(self, key):
        return self.table[key].delay


def deadline_of(batch, sample):
    """Resolve a sample deadline from the sample, batch map, or its release.

    An explicit deadline always wins.  Without one the batch's deadline map is
    consulted, and as a last resort the item's release moment is the deadline,
    so a class must be pinned no later than the item is released.
    """
    if sample.deadline is not None:
        return sample.deadline
    mapped = batch.deadlines.get(sample.key)
    if mapped is not None:
        return mapped
    return batch.release_time(sample)


def _check_domains(availability, paths, batch):
    known = set(paths.keys)
    membership = {}
    for domain in availability.domains:
        missing = set(domain.paths) - known
        if missing:
            raise ValueError(f'fault domain {domain.key!r} names unknown paths: {sorted(missing)}')
        for path in domain.paths:
            if path in membership:
                raise ValueError(f'path {path!r} is shared by fault domains '
                                 f'{membership[path]!r} and {domain.key!r}')
            membership[path] = domain.key
    used = {path for sample in batch.samples for component in sample.components
            for path in component.paths}
    uncovered = used - set(membership)
    if uncovered:
        raise ValueError(f'paths without a fault domain: {sorted(uncovered)}')


class _Model:
    """Precomputed release moments and per-component path arrivals."""

    def __init__(self, batch, paths, availability=None):
        if not isinstance(paths, Paths):
            raise ValueError('expected a Paths table')
        missing = {path for sample in batch.samples for component in sample.components
                   for path in component.paths if path not in paths.id}
        if missing:
            raise ValueError(f'components refer to unknown paths: {sorted(missing)}')
        if availability is not None:
            _check_domains(availability, paths, batch)
        self.batch = batch
        self.paths = paths
        self.samples = []
        for sample in batch.samples:
            release = batch.release_time(sample)
            components = []
            for component in sample.components:
                arrivals = tuple((paths.id[name], release + paths.delay(name))
                                 for name in component.paths)
                components.append((component, arrivals))
            self.samples.append((sample, release, components))
        self.deadlines = {sample.key: deadline_of(batch, sample) for sample in batch.samples}

    def decide(self, release, components, available_mask, enabled_mask):
        active = enabled_mask & available_mask
        moments = {}
        for component, arrivals in components:
            if component.value is None:
                continue
            best = None
            for position, moment in arrivals:
                if active >> position & 1 and (best is None or moment < best):
                    best = moment
            if best is not None:
                moments[component.key] = best
        declared = judge([component for component, _ in components], (),
                         self.batch.threshold)
        if declared.decided:
            return declared.category, release
        for moment in sorted(set(moments.values())):
            delivered = {key for key, at in moments.items() if at <= moment}
            verdict = judge([component for component, _ in components], delivered,
                            self.batch.threshold)
            if verdict.decided:
                return verdict.category, moment
        return None, None


def model(batch, paths, availability=None):
    """Build a reusable evaluation model for repeated probability probes."""
    table = paths if isinstance(paths, Paths) else Paths(paths)
    return _Model(batch, table, availability)


def evaluate(batch, paths, availability, enabled, failed_domains=(), _model=None):
    """Evaluate the batch for one failure set; return ``Decision`` tuples.

    ``failed_domains`` names the fault domains that failed together for the
    whole batch.  Every path in such a domain is unavailable even if enabled.
    """
    model = _model or _Model(
        batch, paths if isinstance(paths, Paths) else Paths(paths), availability)
    enabled_mask = model.paths.mask(enabled)
    blocked = frozenset(path for key in failed_domains
                        for path in availability.domain(key).paths)
    available_mask = model.paths.mask(set(model.paths.keys) - blocked)
    decisions = []
    for sample, release, components in model.samples:
        category, moment = model.decide(release, components, available_mask, enabled_mask)
        decisions.append(Decision(sample.key, category, moment, model.deadlines[sample.key]))
    return tuple(decisions)


def probability(batch, paths, availability, enabled, _model=None):
    """Exact probability that every sample is decided by its deadline."""
    model = _model or _Model(
        batch, paths if isinstance(paths, Paths) else Paths(paths), availability)
    enabled_mask = model.paths.mask(enabled)
    all_paths = set(model.paths.keys)
    total = Fraction(0)
    for mode in availability.modes():
        blocked = frozenset(path for key in mode.failed
                            for path in availability.domain(key).paths)
        available_mask = model.paths.mask(all_paths - blocked)
        good = True
        for sample, release, components in model.samples:
            category, moment = model.decide(release, components, available_mask, enabled_mask)
            if category is None or moment > model.deadlines[sample.key]:
                good = False
                break
        if good:
            total += mode.probability
    return total
