"""Named delayed dependence with initial available tokens."""
from dataclasses import dataclass
from fractions import Fraction
from .clock import time


@dataclass(frozen=True)
class Channel:
    key: str
    source: str
    destination: str
    delay: Fraction
    tokens: int = 0

    def __post_init__(self):
        if any(not isinstance(x, str) or not x for x in (self.key, self.source, self.destination)):
            raise ValueError('channels need named endpoints and a key')
        delay = time(self.delay)
        if delay < 0 or type(self.tokens) is not int or self.tokens < 0:
            raise ValueError('negative delay or token count')
        object.__setattr__(self, 'delay', delay)
