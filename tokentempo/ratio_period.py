"""Certify maximum cycle ratio without enumerating feedback cycles."""
from dataclasses import dataclass
from fractions import Fraction

from .critical_region import critical_regions
from .deadlock import Deadlock, witness
from .period import Cycle, summarize
from .ratio_oracle import RatioGraph


@dataclass(frozen=True)
class PeriodBounds:
    lower: Fraction
    upper: Fraction
    bottleneck: Cycle | None
    phases: tuple | None
    regions: tuple
    probes: int

    @property
    def exact(self):
        return self.lower == self.upper and self.phases is not None


def optimal_period(network, *, max_probes=256):
    """Return a closed period bracket or a witnessed exact optimum.

    The limit controls search probes. One final probe verifies a converged
    bracket and supplies the phase certificate.
    """
    if type(max_probes) is not int or max_probes < 0:
        raise ValueError('probe must have a nonnegative integer allowance')
    blocked = witness(network)
    if blocked:
        raise Deadlock(blocked)
    graph = RatioGraph.encode(network)
    lower, upper = Fraction(0), Fraction(graph.delay_limit)
    separation = Fraction(1, graph.denominator_limit**2)
    probes, critical = 0, None
    while upper - lower >= separation and probes < max_probes:
        middle = (lower + upper) / 2
        phases, cycle = graph.probe(middle)
        probes += 1
        if phases is not None:
            upper = middle
        else:
            critical = summarize(cycle)
            lower = critical.period * graph.scale
            if not middle < lower <= upper:
                raise ArithmeticError('positive-cycle witness violates the period bracket')
    if upper - lower >= separation:
        return PeriodBounds(lower / graph.scale, upper / graph.scale, critical, None, (), probes)
    # Distinct scaled cycle ratios have denominators bounded by the token sum.
    # The lower endpoint is a realized ratio (or the nonnegative floor).
    phases, _ = graph.probe(lower)
    if phases is None:
        raise ArithmeticError('recovered cycle ratio has no feasible phase assignment')
    period = lower / graph.scale
    regions = critical_regions(network, period, phases)
    return PeriodBounds(period, period, critical, phases, regions, probes)
