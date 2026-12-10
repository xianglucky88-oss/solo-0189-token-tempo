"""Express the feedback lower bound as delay per aggregate token."""
from dataclasses import dataclass
from fractions import Fraction


@dataclass(frozen=True)
class Cycle:
    channels: tuple
    total_delay: Fraction
    total_tokens: int

    @property
    def period(self):
        return self.total_delay / self.total_tokens


def summarize(edges):
    count = sum(edge.tokens for edge in edges)
    if count == 0:
        raise ValueError('token-free cycle cannot support periodic execution')
    return Cycle(tuple(edge.key for edge in edges), sum(edge.delay for edge in edges), count)
