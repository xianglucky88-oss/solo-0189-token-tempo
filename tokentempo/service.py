"""Serve a real batch from observed path arrivals rather than modelled delays.

The service pass uses the same early-decision rule as the calibrated planning
pass, but the delivery moments come from an actual arrival record keyed by
sample, component and path.  Only enabled paths are honoured and only the
first copy of each component counts.  Samples whose class is never pinned are
reported as undecided rather than being given a category.
"""
from dataclasses import dataclass
from fractions import Fraction

from .delivery import Decision, deadline_of
from .scoring import judge


def normalise(arrivals):
    """Flatten nested ``sample -> component -> path -> time`` maps to triples."""
    table = {}
    for outer, inner in dict(arrivals).items():
        if isinstance(outer, tuple):
            sample, component, path = outer
            table[(sample, component, path)] = inner
            continue
        for middle, rest in dict(inner).items():
            if isinstance(middle, tuple):
                component, path = middle
                table[(outer, component, path)] = rest
                continue
            for path, when in dict(rest).items():
                table[(outer, middle, path)] = when
    return table


def first_deliveries(sample, arrivals, enabled):
    """Earliest enabled arrival for each component of one sample."""
    enabled = frozenset(enabled)
    received = {}
    for (owner, component, path), when in arrivals.items():
        if owner != sample.key or path not in enabled:
            continue
        if component not in received or when < received[component]:
            received[component] = when
    return received


def decide(sample, received, threshold):
    """First moment at which the received copies pin the class."""
    components = sample.components
    declared = judge(components, (), threshold)
    if declared.decided:
        return declared.category, None
    for moment in sorted(set(received.values())):
        delivered = {key for key, at in received.items() if at <= moment}
        verdict = judge(components, delivered, threshold)
        if verdict.decided:
            return verdict.category, moment
    return None, None


def serve(batch, arrivals, enabled, deadline_of=deadline_of, *, domains=None):
    """Deliver every sample from actual arrivals, keeping the deadline rule."""
    table = normalise(arrivals)
    enabled = tuple(enabled)
    if domains is not None:
        _verify_domains(batch, table, enabled, domains)
    served = []
    for sample in batch.samples:
        received = first_deliveries(sample, table, enabled)
        category, moment = decide(sample, received, batch.threshold)
        if category is not None and moment is None:
            moment = batch.release_time(sample)
        deadline = deadline_of(batch, sample)
        served.append(Decision(sample.key, category, moment, deadline))
    return tuple(served)


def _verify_domains(batch, arrivals, enabled, domains):
    """Refuse a record where an enabled path reports inside a failed domain.

    A path that is enabled must deliver under the all-available mode, so every
    enabled path is in exactly one fault domain.  This guard only catches a
    record that contradicts the declared domain membership; the reconciliation
    itself trusts the observed times.
    """
    covered = {path for domain in domains.domains for path in domain.paths}
    stray = set(enabled) - covered
    if stray:
        raise ValueError(f'enabled paths without a fault domain: {sorted(stray)}')
    unknown = {sample for sample, component, path in arrivals
               if path in enabled and sample not in {item.key for item in batch.samples}}
    if unknown:
        raise ValueError(f'arrivals name unknown samples: {sorted(unknown)}')


@dataclass(frozen=True)
class Publication:
    key: str
    category: str
    moment: object

    def __post_init__(self):
        from .clock import time
        if not isinstance(self.key, str) or not self.key:
            raise ValueError('publications need a sample key')
        if self.category not in ('positive', 'negative'):
            raise ValueError('published category must be positive or negative')
        object.__setattr__(self, 'moment', time(self.moment))


def publications(records):
    """Collect published records from ``Publication`` or mapping entries."""
    result = {}
    for entry in records:
        if isinstance(entry, Publication):
            result[entry.key] = entry
        else:
            result[entry['key']] = Publication(entry['key'], entry['category'], entry['moment'])
    return result
