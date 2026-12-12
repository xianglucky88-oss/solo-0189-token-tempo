"""Convenience alias module for the streaming journal verification API.

All streaming verification and batch/handoff names live in
:mod:`tokentempo.journal_stream` and :mod:`tokentempo.journal_handoff`;
this module re-exports them under one stable import path.
"""
from .journal_stream import (  # noqa: F401
    ContentContradiction,
    CoverageError,
    DeliveryOutcome,
    FeedResult,
    HandoffRejected,
    IncrementalWindowParser,
    Issue,
    JournalFormatError,
    MissingBasis,
    Progress,
    RoundProgress,
    StreamJournalError,
    StreamResult,
    StreamVerifier,
    StreamingVerifier,
    JournalStream,
    StreamJournal,
    JournalStreamVerifier,
    TruncatedJournal,
    Window,
    check_stream,
    coerce_window,
    inspect_stream,
    parse_journal_bytes,
    parse_window_bytes,
    stream_verify,
    verify_journal_stream,
    verify_stream,
    window_from_mapping,
    window_to_mapping,
)
from .journal_handoff import (  # noqa: F401
    ArchivePrefix,
    ArchiveRegistry,
    BatchRecord,
    Handoff,
    HandoffRegistry,
    build_handoff,
    decode_handoff,
    encode_handoff,
    resume,
    takeover,
)

__all__ = [
    'StreamVerifier', 'StreamingVerifier', 'JournalStream', 'StreamJournal',
    'JournalStreamVerifier', 'verify_stream', 'stream_verify', 'check_stream',
    'inspect_stream', 'verify_journal_stream',
    'IncrementalWindowParser', 'parse_journal_bytes', 'parse_window_bytes',
    'coerce_window', 'window_from_mapping', 'window_to_mapping', 'Window',
    'Progress', 'RoundProgress', 'Issue', 'DeliveryOutcome', 'FeedResult',
    'StreamResult', 'StreamJournalError', 'TruncatedJournal',
    'JournalFormatError', 'CoverageError', 'ContentContradiction',
    'MissingBasis', 'HandoffRejected',
    'ArchivePrefix', 'ArchiveRegistry', 'BatchRecord', 'HandoffRegistry',
    'Handoff', 'build_handoff', 'takeover', 'resume',
    'encode_handoff', 'decode_handoff',
]
