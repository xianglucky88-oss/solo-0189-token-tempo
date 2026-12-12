"""Reproducible calibrated batch for early classification and path planning."""
from fractions import Fraction

from .availability import Availability, Domain
from .delivery import Path
from .release import Release
from .scoring import Batch, Component, Sample


def paths():
    """Candidate delivery paths with pairwise-failing fault domains."""
    return {
        'fast': Path('fast', 2),
        'slow': Path('slow', 6),
        'backup': Path('backup', 5),
        'zed': Path('zed', 4),
        'gp': Path('gp', 3),
        'rp': Path('rp', 1),
        'ep': Path('ep', 2),
    }


def candidates():
    """Planning candidates; the extra service-only path is excluded."""
    return ('backup', 'fast', 'gp', 'rp', 'slow', 'zed')


def availability():
    """Independent domains; same-domain paths fail or survive together."""
    return Availability((
        Domain('uplink', ('fast', 'slow'), Fraction(3, 4)),
        Domain('mirror', ('backup',), Fraction(1, 2)),
        Domain('archive', ('zed',), Fraction(9, 10)),
        Domain('quorum', ('gp',), Fraction(4, 5)),
        Domain('local', ('rp',), Fraction(1)),
        Domain('spare', ('ep',), Fraction(1, 2)),
    ))


def batch():
    """Four samples whose classes can be pinned before every score arrives."""
    return Batch((
        Sample('alpha', 'edge-a', 0, (
            Component('alpha-x', 2, 6, 4, ('fast', 'slow')),
            Component('alpha-y', 0, 3, 2, ('backup',)),
        ), deadline=7),
        Sample('beta', 'edge-b', 0, (
            Component('beta-z', -5, 10, 3, ('zed',)),
        ), deadline=20),
        Sample('gamma', 'edge-c', 0, (
            Component('gamma-p', 1, 2, 2, ('gp',)),
            Component('gamma-q', 1, 2, 2, ('gp',)),
        ), deadline=5),
        Sample('delta', 'edge-d', 0, (
            Component('delta-r', 0, 1, 0, ('rp',)),
        ), deadline=2),
    ), 6, {'edge-d': Release()})


def service_batch():
    """The planning batch plus a sample whose second component never reports."""
    returned = batch()
    return Batch(returned.samples + (
        Sample('epsilon', 'edge-e', 0, (
            Component('epsilon-e', 0, 5, 5, ('ep',)),
            Component('epsilon-f', 0, 5, None, ('missing',)),
        ), deadline=4),
    ), returned.threshold, returned.releases)
