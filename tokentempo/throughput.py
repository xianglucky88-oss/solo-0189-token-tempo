"""Find a critical period with independent proof and partial lower bounds."""
from dataclasses import dataclass
from fractions import Fraction
from .cycles import scan
from .deadlock import Deadlock, witness
from .period import summarize
from .potentials import certificate


@dataclass(frozen=True)
class Throughput:
    period_floor: Fraction
    exact: bool
    bottlenecks: tuple
    phases: tuple | None
    scanned: int
    all_bottlenecks: bool

    @property
    def rate(self):
        if not self.exact or self.period_floor == 0:
            return None
        return 1 / self.period_floor


def throughput(network, max_edges=100000):
    blocked = witness(network)
    if blocked:
        raise Deadlock(blocked)
    result = scan(network, max_edges)
    cycles = tuple(summarize(path) for path in result.cycles)
    period = max((path.period for path in cycles), default=Fraction(0))
    phases = certificate(network, period)
    return Throughput(period, phases is not None, tuple(c for c in cycles if c.period == period),
                      phases, result.explored, result.complete)
