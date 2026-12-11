"""Batch-scoped inputs: original samples, station windows, rules and preset tokens."""
from dataclasses import dataclass
from fractions import Fraction

from .clock import time


def _rational(value, label):
    try:
        return time(value)
    except TypeError as exc:
        raise TypeError(f'{label} must be an exact integer or Fraction') from None


@dataclass(frozen=True)
class Batch:
    """A batch of original samples; rounds are numbered by their sample position."""

    key: str
    inputs: tuple

    def __post_init__(self):
        if not isinstance(self.key, str) or not self.key:
            raise ValueError('batches need a nonempty key')
        inputs = tuple(_rational(value, 'sample score') for value in self.inputs)
        object.__setattr__(self, 'inputs', inputs)

    def __len__(self):
        return len(self.inputs)

    @property
    def rounds(self):
        return len(self.inputs)


@dataclass(frozen=True)
class BatchWindow:
    """Half-open [open, close) firing window of one batch at one station."""

    batch: str
    open: Fraction
    close: Fraction

    def __post_init__(self):
        if not isinstance(self.batch, str) or not self.batch:
            raise ValueError('windows need a batch key')
        start, stop = _rational(self.open, 'window open'), _rational(self.close, 'window close')
        if start < 0 or stop <= start:
            raise ValueError('windows need 0 <= open < close')
        object.__setattr__(self, 'open', start)
        object.__setattr__(self, 'close', stop)

    def contains(self, moment):
        return self.open <= moment < self.close


@dataclass(frozen=True)
class StationRule:
    """Rational scoring rule: bias + sample weight * score + channel weights * token scores."""

    station: str
    weights: tuple = ()
    bias: Fraction = Fraction(0)
    sample_weight: Fraction = Fraction(0)

    def __post_init__(self):
        if not isinstance(self.station, str) or not self.station:
            raise ValueError('rules need a station')
        weights = tuple((key, _rational(value, 'channel weight')) for key, value in self.weights)
        if any(not isinstance(key, str) or not key for key, _ in weights):
            raise ValueError('weights need channel keys')
        if len({key for key, _ in weights}) != len(weights):
            raise ValueError('duplicate channel weight')
        object.__setattr__(self, 'weights', weights)
        object.__setattr__(self, 'bias', _rational(self.bias, 'bias'))
        object.__setattr__(self, 'sample_weight', _rational(self.sample_weight, 'sample weight'))

    @property
    def weight_map(self):
        return dict(self.weights)


@dataclass(frozen=True)
class PresetToken:
    """An initial token with identity, availability time and payload score."""

    channel: str
    batch: str
    round: int
    available: Fraction
    score: Fraction

    def __post_init__(self):
        for value, label in ((self.channel, 'channel'), (self.batch, 'batch')):
            if not isinstance(value, str) or not value:
                raise ValueError(f'preset tokens need a {label}')
        if type(self.round) is not int or self.round < 0:
            raise ValueError('preset token round must be a nonnegative integer')
        available = _rational(self.available, 'availability')
        if available < 0:
            raise ValueError('preset token availability must be nonnegative')
        object.__setattr__(self, 'available', available)
        object.__setattr__(self, 'score', _rational(self.score, 'score'))


@dataclass(frozen=True)
class StationInput:
    """Everything one destination station delivers: windows, scoring rule and presets."""

    station: str
    windows: tuple = ()
    rule: StationRule | None = None
    presets: tuple = ()

    def __post_init__(self):
        if not isinstance(self.station, str) or not self.station:
            raise ValueError('station inputs need a station')
        rule = StationRule(self.station) if self.rule is None else self.rule
        if not isinstance(rule, StationRule) or rule.station != self.station:
            raise ValueError('station rule must name the same station')
        windows = tuple(self.windows)
        if any(not isinstance(window, BatchWindow) for window in windows):
            raise ValueError('windows must be BatchWindow records')
        ordered = tuple(sorted(windows, key=lambda window: (window.open, window.close)))
        if len({window.batch for window in ordered}) != len(ordered):
            raise ValueError('a station needs at most one window per batch')
        if any(left.close > right.open for left, right in zip(ordered, ordered[1:])):
            raise ValueError('batch windows at a station must not overlap')
        presets = tuple(self.presets)
        if any(not isinstance(token, PresetToken) for token in presets):
            raise ValueError('presets must be PresetToken records')
        object.__setattr__(self, 'windows', ordered)
        object.__setattr__(self, 'rule', rule)
        object.__setattr__(self, 'presets', presets)
