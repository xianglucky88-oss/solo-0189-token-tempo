"""Timed event graphs with exact replay and periodic throughput analysis."""
from .channels import Channel
from .model import Network
from .release import Release
from .ratio_period import optimal_period
from .replay import replay
from .throughput import throughput
from .journal_stream import (
    ContentContradiction,
    CoverageError,
    HandoffRejected,
    JournalFormatError,
    MissingBasis,
    StreamVerifier,
    TruncatedJournal,
    verify_stream,
)
from .journal_handoff import (
    ArchivePrefix,
    HandoffRegistry,
    Handoff,
    build_handoff,
    takeover,
    decode_handoff,
    encode_handoff,
)

__all__ = [
    'Channel', 'Network', 'Release', 'optimal_period', 'replay', 'throughput',
    # Streaming journal verification
    'StreamVerifier', 'verify_stream',
    'TruncatedJournal', 'JournalFormatError', 'CoverageError',
    'ContentContradiction', 'MissingBasis', 'HandoffRejected',
    # Batch / archive / takeover
    'ArchivePrefix', 'HandoffRegistry', 'Handoff',
    'build_handoff', 'takeover', 'decode_handoff', 'encode_handoff',
]
