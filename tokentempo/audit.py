"""Reconcile published decisions against an independent arrival record.

An auditor receives the batch input list, the actual enabled path list and the
raw per-path arrival times.  It recomputes each sample's category and first
deliverable moment under the same early-decision rule and compares them with
what the service published.  A correct category with a wrong moment is still a
finding: the first deliverable moment may not be reported early or late.
Overdue-undecided samples are kept apart from samples that were decidable on
time but never published.
"""
from dataclasses import dataclass
from fractions import Fraction

from .deadlines import violations as deadline_violations
from .delivery import deadline_of as default_deadline
from .service import publications, serve

CORRECT = 'correct'
WRONG_CATEGORY = 'wrong_category'
EARLY = 'reported_early'
LATE = 'reported_late'
MISSED = 'missed_on_time'
MISSED_LATE = 'missed_late'
WITHHELD = 'overdue_undecided'


@dataclass(frozen=True)
class Finding:
    key: str
    kind: str
    expected_category: str | None
    published_category: str | None
    expected_moment: Fraction | None
    published_moment: Fraction | None
    deadline: Fraction

    @property
    def agrees(self):
        return self.kind == CORRECT

    @property
    def category_correct(self):
        return self.expected_category == self.published_category


def _kind(record, published):
    if record.undecided:
        return WITHHELD if published is None else WRONG_CATEGORY
    if published is None:
        return MISSED_LATE if record.late else MISSED
    if published.category != record.category:
        return WRONG_CATEGORY
    if published.moment < record.moment:
        return EARLY
    if published.moment > record.moment:
        return LATE
    return CORRECT


def compare(batch, arrivals, enabled, published, deadline_of=None):
    """Return one ``Finding`` per sample, in the batch's input order."""
    resolution = default_deadline if deadline_of is None else deadline_of
    served = serve(batch, arrivals, enabled, resolution)
    claimed = publications(published)
    unknown = set(claimed) - {sample.key for sample in batch.samples}
    if unknown:
        raise ValueError(f'published unknown samples: {sorted(unknown)}')
    findings = []
    for record in served:
        supplied = claimed.get(record.key)
        findings.append(Finding(
            record.key, _kind(record, supplied),
            record.category, None if supplied is None else supplied.category,
            record.moment, None if supplied is None else supplied.moment,
            record.deadline))
    return tuple(findings)


def report(batch, arrivals, enabled, published, deadline_of=None):
    """Group findings into the categories an after-action review needs."""
    findings = compare(batch, arrivals, enabled, published, deadline_of)
    return {
        'correct': tuple(f for f in findings if f.kind == CORRECT),
        'wrong_category': tuple(f for f in findings if f.kind == WRONG_CATEGORY),
        'reported_early': tuple(f for f in findings if f.kind == EARLY),
        'reported_late': tuple(f for f in findings if f.kind == LATE),
        'missed_on_time': tuple(f for f in findings if f.kind == MISSED),
        'missed_late': tuple(f for f in findings if f.kind == MISSED_LATE),
        'overdue_undecided': tuple(f for f in findings if f.kind == WITHHELD),
        'findings': findings,
    }


def deadline_audit(history, bounds):
    """Keep the existing fire-deadline replay check available unchanged."""
    return deadline_violations(history, bounds)


def replay_deadlines(batch, history):
    """Check sample deadlines with the ordinary firing-deadline replay pass.

    Each calibrated sample is pinned to its ``(station, round)`` label and its
    resolved deadline; the existing ``deadlines.violations`` routine then
    reports the samples whose actual firing time exceeded that deadline.  This
    is the ordinary, fire-time-only reconciliation path, usable on its own.
    """
    from .event import Label
    bounds = {Label(sample.station, sample.index): default_deadline(batch, sample)
              for sample in batch.samples}
    return deadline_violations(history, bounds)


def reconcile(batch, arrivals, enabled, published, history, deadline_of=None):
    """Combine the arrival audit with the ordinary replay deadline check.

    The first part re-derives categories and first deliverable moments from the
    raw arrivals; the second confirms that the calibrated firing times respect
    the same deadlines.  Both must pass for a review to accept the batch.
    """
    review = report(batch, arrivals, enabled, published, deadline_of)
    misses = replay_deadlines(batch, history)
    review['fire_deadline_misses'] = misses
    review['fire_deadlines_met'] = not misses
    review['consistent'] = (not misses and not review['wrong_category']
                            and not review['reported_early']
                            and not review['reported_late']
                            and not review['missed_on_time']
                            and not review['missed_late']
                            and not review['overdue_undecided'])
    return review
