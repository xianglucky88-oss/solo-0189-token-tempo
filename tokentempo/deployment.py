"""Choose the fewest enabled paths that meet a whole-batch punctuality target.

Enabling a path costs one item from the candidate list; the resulting list is
reported only when every strictly smaller list fails to reach the required
probability.  The reported minimum is therefore exact, not a heuristic subset.
"""
from dataclasses import dataclass
from fractions import Fraction
from itertools import combinations

from .delivery import evaluate, model, probability
from .scoring import Batch


def _ratio(value):
    if isinstance(value, bool) or not isinstance(value, (int, Fraction)):
        raise TypeError('expected an exact rational probability')
    return Fraction(value)


@dataclass(frozen=True)
class Target:
    """A required whole-batch on-time probability."""

    required: object

    def __post_init__(self):
        value = _ratio(self.required)
        if not 0 <= value <= 1:
            raise ValueError('required probability must lie between zero and one')
        object.__setattr__(self, 'required', value)

    def met(self, value):
        return value >= self.required


@dataclass(frozen=True)
class Choice:
    """Outcome of the minimum-size path search, with every probed probability.

    ``probed`` records ``(subset, probability)`` for each candidate list the
    search evaluated, so callers can prove minimality without recomputing.
    """

    reachable: bool
    enabled: tuple
    achieved: Fraction
    required: Fraction
    candidates: tuple
    exhaustive: Fraction
    probed: tuple

    def below(self):
        """Probed lists strictly smaller than the reported one."""
        if not self.reachable:
            return ()
        size = len(self.enabled)
        return tuple((subset, value) for subset, value in self.probed if len(subset) < size)

    def smaller_all_below(self):
        """True when every strictly smaller probed list is below the target.

        With no strictly smaller list (an empty minimum) this is vacuously
        true, which is the correct claim for a minimum of size zero.
        """
        return all(value < self.required for _, value in self.below())


def search(batch, paths, availability, target, candidates=None):
    """Find the smallest candidate set meeting the target, or report unreachable.

    ``paths`` maps every known path key to a path.  When ``candidates`` is
    omitted every path key is a candidate.  Subsets are tried in increasing
    size and lexicographic order, so the returned list is deterministic and its
    size is minimal.  When no list reaches the target the candidates are
    reported together with the exact probability of enabling them all.
    """
    required = target.required
    table = model(batch, paths, availability)
    known = table.paths.keys
    candidates = tuple(sorted(known if candidates is None else candidates))
    missing = set(candidates) - set(known)
    if missing:
        raise ValueError(f'candidates are not known paths: {sorted(missing)}')
    probed = {}
    exhaustive = probability(batch, table, availability, candidates, table)
    probed[candidates] = exhaustive
    for size in range(len(candidates) + 1):
        for subset in combinations(candidates, size):
            value = probed.get(subset)
            if value is None:
                value = probability(batch, table, availability, subset, table)
                probed[subset] = value
            if value >= required:
                return Choice(True, subset, value, required, candidates,
                              exhaustive, tuple(probed.items()))
    return Choice(False, candidates, exhaustive, required, candidates, exhaustive,
                  tuple(probed.items()))


def minimal(batch, paths, availability, target, candidates=None):
    """Search for the minimum list and prove it by rechecking every smaller one.

    Returns ``(choice, checks)``.  ``checks`` pairs every strictly smaller
    candidate list with its independently recomputed probability; they all fall
    below the target whenever a list of the reported size was found.
    """
    choice = search(batch, paths, availability, target, candidates)
    if not choice.reachable:
        return choice, ()
    table = model(batch, paths, availability)
    checks = []
    for size in range(len(choice.enabled)):
        for subset in combinations(choice.candidates, size):
            checks.append((subset, probability(batch, table, availability, subset, table)))
    return choice, tuple(checks)


@dataclass(frozen=True)
class Plan:
    """Enabling decision plus the per-sample service report for one batch."""

    choice: Choice
    decisions: tuple
    overdue_undecided: tuple
    overdue_decided: tuple

    @property
    def reachable(self):
        return self.choice.reachable

    @property
    def enabled(self):
        return self.choice.enabled


def plan(batch, paths, availability, target, candidates=None):
    """Search for a path list and report service under the chosen list.

    Samples that are never decided are listed separately from samples decided
    after their deadline, and from samples decided within it.
    """
    choice = search(batch, paths, availability, target, candidates)
    decisions = evaluate(batch, paths, availability, choice.enabled)
    return Plan(choice, decisions,
                tuple(record for record in decisions if record.overdue_undecided),
                tuple(record for record in decisions if record.overdue_decided))
