"""Stable batch identity, confirmed cursors, archive prefixes and takeover.

A duty-end verification session can hand its successor a compact
:class:`Handoff` bundle containing:

* the stable ``batch_id`` and a content digest of the identical network
  configuration, release convention and declared span;
* the confirmed cursor (exclusive boundary of the contiguous confirmed
  prefix);
* the archive prefix identity and its covered round range plus content
  digest;
* at most ``max(1, max channel tokens)`` recent confirmed rounds attached
  inline -- exactly the causal lookback the recurrence needs.

The successor calls :func:`takeover` (or :meth:`StreamVerifier.takeover`).
Wrong batch, wrong archive identity, or an archive coverage range that does
not match the confirmed record raises :class:`HandoffRejected`; the
previous end and its confirmations stay valid and untouched.
"""
from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping

from .event import Event
from .journal_stream import (
    ContentContradiction,
    CoverageError,
    HandoffRejected,
    ProgressListener,
    StreamVerifier,
    Window,
    cause_to_mapping,
    fingerprint_config,
    parse_journal_bytes,
    window_from_mapping,
    window_to_mapping,
)
from .model import Network
from .release import Release

__all__ = [
    'HANDOFF_SCHEMA', 'Handoff', 'BatchRecord', 'ArchivePrefix',
    'ArchiveRegistry', 'HandoffRegistry', 'build_handoff', 'encode_handoff',
    'decode_handoff', 'handoff_to_json', 'handoff_from_json', 'takeover',
    'resume', 'issue_handoff', 'accept_handoff',
]

HANDOFF_SCHEMA = 'tokentempo-handoff/1'


# ---------------------------------------------------------------------------
# Archive prefix
# ---------------------------------------------------------------------------

class ArchivePrefix:
    """An immutable confirmed original prefix, addressable by window.

    The archive is the byte/record prefix the previous end delivered and
    archived.  Windows cover a contiguous round range ``[first, stop)`` and
    can be re-read per window by the takeover end.
    """

    def __init__(self, archive_id: str, first: int, stop: int,
                 windows: Iterable[Window] = (), *,
                 digest: str | None = None, raw: bytes | None = None):
        if not isinstance(archive_id, str) or not archive_id:
            raise ValueError('archive_id must be a nonempty string')
        if type(first) is not int or type(stop) is not int or first < 0 or stop <= first:
            raise ValueError('archive coverage must be a nonempty [first, stop) range')
        windows = tuple(windows)
        pos = first
        for window in sorted(windows, key=lambda w: (w.first, w.stop)):
            if window.first != pos or window.stop <= window.first:
                raise ValueError(
                    f'archive windows must form a contiguous prefix starting at {first}; '
                    f'got [{window.first}, {window.stop}) while expecting {pos}')
            pos = window.stop
        if pos != stop:
            raise ValueError(f'archive windows end at {pos} but coverage declares stop={stop}')
        self.archive_id = archive_id
        self.first = first
        self.stop = stop
        self.windows = windows
        self.raw = raw
        if digest is not None:
            self.digest = digest
        elif raw is not None:
            self.digest = 'sha256:' + hashlib.sha256(raw).hexdigest()
        else:
            canonical = json.dumps(
                [window_to_mapping(w) for w in windows],
                ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8')
            self.digest = 'sha256:' + hashlib.sha256(canonical).hexdigest()

    @classmethod
    def from_bytes(cls, archive_id: str, data: bytes | str, *,
                   first: int | None = None, stop: int | None = None) -> 'ArchivePrefix':
        if isinstance(data, str):
            data = data.encode('utf-8')
        windows = parse_journal_bytes(data)
        if not windows:
            raise ValueError('archive bytes contain no windows')
        derived_first = min(w.first for w in windows)
        derived_stop = max(w.stop for w in windows)
        return cls(archive_id, first if first is not None else derived_first,
                   stop if stop is not None else derived_stop, windows, raw=data)

    def read_window(self, first: int | None = None, stop: int | None = None
                    ) -> Window | tuple[Window, ...]:
        """Read one exact window, the window containing a round, or all."""
        if first is None and stop is None:
            return self.windows
        if first is not None and stop is not None:
            for window in self.windows:
                if window.first == first and window.stop == stop:
                    return window
            raise KeyError(f'archive {self.archive_id} has no window [{first}, {stop})')
        round_index = first if first is not None else stop
        for window in self.windows:
            if window.first <= round_index < window.stop:
                return window
        raise KeyError(f'archive {self.archive_id} has no window covering round {round_index}')

    def event_index(self) -> dict[Any, Event]:
        return {event.label: event for window in self.windows for event in window.events}

    def all_events(self) -> tuple[Event, ...]:
        return tuple(event for window in self.windows for event in window.events)

    def coverage_tuple(self) -> tuple[int, int]:
        return (self.first, self.stop)

    def to_dict(self) -> dict[str, Any]:
        return {'archive_id': self.archive_id, 'first': self.first, 'stop': self.stop,
                'digest': self.digest,
                'windows': [window_to_mapping(w) for w in self.windows]}


class ArchiveRegistry:
    """In-process archive identity store keyed by ``archive_id``."""

    def __init__(self) -> None:
        self._archives: dict[str, ArchivePrefix] = {}

    def register(self, archive: ArchivePrefix) -> ArchivePrefix:
        self._archives[archive.archive_id] = archive
        return archive

    def get(self, archive_id: str) -> ArchivePrefix | None:
        return self._archives.get(archive_id)

    def __getitem__(self, archive_id: str) -> ArchivePrefix:
        return self._archives[archive_id]

    def __contains__(self, archive_id: object) -> bool:
        return archive_id in self._archives

    def ids(self) -> tuple[str, ...]:
        return tuple(sorted(self._archives))


@dataclass(frozen=True)
class BatchRecord:
    """The confirmed batch state a takeover must match."""

    batch_id: str
    config_digest: str
    span_first: int
    span_stop: int
    cursor: int
    archive_id: str
    archive_first: int
    archive_stop: int
    archive_digest: str | None
    generation: int
    peak_pending_events: int
    confirmed_windows: tuple[Window, ...] = field(default_factory=tuple)
    bundle: 'Handoff | None' = None


class HandoffRegistry:
    """Stable in-process registry of batches and their archive prefixes."""

    def __init__(self) -> None:
        self.archives = ArchiveRegistry()
        self.batches: dict[str, BatchRecord] = {}

    def register_archive(self, archive: ArchivePrefix) -> ArchivePrefix:
        return self.archives.register(archive)

    def record(self, record: BatchRecord) -> BatchRecord:
        self.batches[record.batch_id] = record
        return record

    def get_batch(self, batch_id: str) -> BatchRecord | None:
        return self.batches.get(batch_id)

    def get_archive(self, archive_id: str) -> ArchivePrefix | None:
        return self.archives.get(archive_id)


# ---------------------------------------------------------------------------
# Handoff bundle codec
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Handoff:
    """Cursor + batch identity + archive identity + capped recent events."""

    batch_id: str
    config_digest: str
    span_first: int
    span_stop: int
    cursor: int
    archive_id: str
    archive_first: int
    archive_stop: int
    archive_digest: str | None
    recent: tuple[Window, ...]
    schema: str = HANDOFF_SCHEMA

    def to_dict(self) -> dict[str, Any]:
        return {
            'schema': self.schema,
            'batch_id': self.batch_id,
            'config_digest': self.config_digest,
            'span': [self.span_first, self.span_stop],
            'cursor': self.cursor,
            'archive': {'id': self.archive_id,
                        'coverage': [self.archive_first, self.archive_stop],
                        'digest': self.archive_digest},
            'recent': [window_to_mapping(w) for w in self.recent],
        }

    def to_json(self, *, indent: int | None = 2) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, indent=indent,
                          sort_keys=False)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> 'Handoff':
        schema = data.get('schema', HANDOFF_SCHEMA)
        if schema != HANDOFF_SCHEMA:
            raise HandoffRejected('bad_schema', f'unsupported handoff schema {schema!r}')
        try:
            span_first, span_stop = (int(x) for x in data['span'])
            archive = data['archive']
            archive_first, archive_stop = (int(x) for x in archive['coverage'])
            recent = tuple(window_from_mapping(w) for w in data.get('recent', ()))
            return cls(
                batch_id=str(data['batch_id']),
                config_digest=str(data['config_digest']),
                span_first=span_first, span_stop=span_stop,
                cursor=int(data['cursor']),
                archive_id=str(archive['id']),
                archive_first=archive_first, archive_stop=archive_stop,
                archive_digest=archive.get('digest'),
                recent=recent, schema=HANDOFF_SCHEMA)
        except HandoffRejected:
            raise
        except (KeyError, TypeError, ValueError) as exc:
            raise HandoffRejected('malformed_bundle', str(exc)) from exc


def encode_handoff(bundle: Handoff) -> str:
    """Serialize a handoff bundle to a stable JSON string."""
    return bundle.to_json()


def decode_handoff(text: str | bytes | Mapping[str, Any]) -> Handoff:
    """Decode a JSON handoff bundle (or accept an already-mapping bundle)."""
    if isinstance(text, Mapping):
        return Handoff.from_dict(text)
    if isinstance(text, bytes):
        text = text.decode('utf-8')
    try:
        return Handoff.from_dict(json.loads(text))
    except json.JSONDecodeError as exc:
        raise HandoffRejected('malformed_bundle', f'invalid JSON: {exc}') from exc


handoff_to_json = encode_handoff
handoff_from_json = decode_handoff


# ---------------------------------------------------------------------------
# Issuing a handoff from a running session
# ---------------------------------------------------------------------------

def build_handoff(session: StreamVerifier, *,
                  archive: ArchivePrefix | None = None,
                  archive_id: str | None = None,
                  attach_rounds: int | None = None,
                  registry: HandoffRegistry | None = None) -> Handoff:
    """Create the handoff bundle for the session's confirmed cursor.

    The attached recent rounds are capped at
    ``max(1, max channel token distance)``; pass ``attach_rounds`` to choose a
    smaller number (never larger than the cap).
    """
    if session.cursor < session.span_first or session.cursor > session.span_stop:
        raise HandoffRejected('bad_cursor', f'cursor={session.cursor} outside span')

    cap = session.token_lookback
    confirmed_rounds = session.cursor - session.span_first
    if attach_rounds is None:
        chosen = min(cap, confirmed_rounds)
    else:
        if type(attach_rounds) is not int or attach_rounds < 0:
            raise ValueError('attach_rounds must be a nonnegative integer')
        if attach_rounds > cap:
            raise ValueError(
                f'attached rounds {attach_rounds} exceed the maximum token lookback '
                f'cap {cap}')
        chosen = min(attach_rounds, confirmed_rounds)

    recent: tuple[Window, ...] = ()
    if chosen > 0:
        events = session.recent_confirmed_events(chosen)
        recent_first = session.cursor - chosen
        recent = (Window(recent_first, session.cursor, events),)

    resolved_archive = archive
    if resolved_archive is None and registry is not None:
        aid = archive_id
        if aid is None:
            aid = session.archive_id
        if aid is not None:
            resolved_archive = registry.get_archive(aid)
    if archive_id is None and resolved_archive is not None:
        archive_id = resolved_archive.archive_id
    if archive_id is None:
        raise ValueError('a handoff requires the archive prefix identity '
                         '(archive_id or an ArchivePrefix)')

    archive_first = archive_stop = session.cursor
    archive_digest: str | None = None
    if resolved_archive is not None:
        if (resolved_archive.first, resolved_archive.stop) != (
                session.span_first, session.cursor):
            raise HandoffRejected(
                'archive_coverage_mismatch',
                f'archive covers [{resolved_archive.first}, {resolved_archive.stop}) '
                f'but confirmed cursor prefix is [{session.span_first}, {session.cursor})')
        if resolved_archive.archive_id != archive_id:
            raise HandoffRejected(
                'archive_identity_mismatch',
                f'provided archive id {resolved_archive.archive_id!r} != {archive_id!r}')
        archive_first, archive_stop = resolved_archive.first, resolved_archive.stop
        archive_digest = resolved_archive.digest
        if registry is not None:
            registry.register_archive(resolved_archive)
    else:
        # Identity-only handoff: coverage is the confirmed prefix itself.
        archive_first, archive_stop = session.span_first, session.cursor
        if archive_stop < archive_first:
            raise HandoffRejected('archive_coverage_mismatch', 'empty confirmed prefix')

    bundle = Handoff(
        batch_id=session.batch_id,
        config_digest=session.config_digest,
        span_first=session.span_first, span_stop=session.span_stop,
        cursor=session.cursor,
        archive_id=archive_id,
        archive_first=archive_first, archive_stop=archive_stop,
        archive_digest=archive_digest,
        recent=recent)

    if registry is not None:
        record = BatchRecord(
            batch_id=bundle.batch_id, config_digest=bundle.config_digest,
            span_first=bundle.span_first, span_stop=bundle.span_stop,
            cursor=bundle.cursor, archive_id=bundle.archive_id,
            archive_first=bundle.archive_first, archive_stop=bundle.archive_stop,
            archive_digest=bundle.archive_digest,
            generation=session.generation,
            peak_pending_events=session.peak_pending_events,
            confirmed_windows=session.confirmed_windows, bundle=bundle)
        registry.record(record)
    return bundle


def issue_handoff(session: StreamVerifier, **kwargs: Any) -> Handoff:
    """Alias for :func:`build_handoff`."""
    return build_handoff(session, **kwargs)


# ---------------------------------------------------------------------------
# Takeover
# ---------------------------------------------------------------------------

ArchiveInput = (ArchivePrefix | ArchiveRegistry | HandoffRegistry |
                Callable[[str, int, int], Any] | str | bytes | os.PathLike | None)


def _resolve_archive(archive: ArchiveInput, bundle: Handoff,
                     registry: HandoffRegistry | None) -> ArchivePrefix:
    if archive is None and registry is not None:
        archive = registry.get_archive(bundle.archive_id)
    if archive is None:
        raise HandoffRejected('archive_missing',
                              f'no archive prefix supplied for {bundle.archive_id!r}')
    if isinstance(archive, ArchivePrefix):
        return archive
    if isinstance(archive, ArchiveRegistry):
        found = archive.get(bundle.archive_id)
        if found is None:
            raise HandoffRejected('archive_identity_mismatch',
                                  f'registry has no archive {bundle.archive_id!r}')
        return found
    if isinstance(archive, HandoffRegistry):
        found = archive.get_archive(bundle.archive_id)
        if found is None:
            raise HandoffRejected('archive_identity_mismatch',
                                  f'registry has no archive {bundle.archive_id!r}')
        return found
    if callable(archive):
        try:
            produced = archive(bundle.archive_id, bundle.archive_first,
                               bundle.archive_stop)
        except HandoffRejected:
            raise
        except Exception as exc:  # reader failure is a basis/access failure
            raise HandoffRejected('archive_unreadable', str(exc)) from exc
        return _coerce_archive(produced, bundle)
    if isinstance(archive, (str, os.PathLike)):
        path = os.fspath(archive)
        if isinstance(path, str) and os.path.exists(path):
            with open(path, 'rb') as handle:
                return ArchivePrefix.from_bytes(bundle.archive_id, handle.read())
        # Treat a plain string/bytes as archive XML bytes below.
        if isinstance(archive, str):
            return ArchivePrefix.from_bytes(bundle.archive_id, archive)
    if isinstance(archive, bytes):
        return ArchivePrefix.from_bytes(bundle.archive_id, archive)
    raise HandoffRejected('archive_bad_input', f'unsupported archive input {type(archive)!r}')


def _coerce_archive(produced: Any, bundle: Handoff) -> ArchivePrefix:
    if isinstance(produced, ArchivePrefix):
        return produced
    if isinstance(produced, Window):
        return ArchivePrefix(bundle.archive_id, bundle.archive_first,
                             bundle.archive_stop, (produced,))
    if isinstance(produced, (list, tuple)) and all(isinstance(w, Window) for w in produced):
        return ArchivePrefix(bundle.archive_id, bundle.archive_first,
                             bundle.archive_stop, produced)
    if isinstance(produced, (bytes, str)):
        return ArchivePrefix.from_bytes(bundle.archive_id, produced)
    raise HandoffRejected('archive_bad_input', f'reader returned {type(produced)!r}')


def takeover(bundle: Handoff | Mapping[str, Any] | str | bytes,
             network: Network,
             releases: Mapping[str, Release] | None = None,
             *,
             archive: ArchiveInput = None,
             registry: HandoffRegistry | None = None,
             on_confirmed: Callable[[Window], None] | None = None,
             on_progress: ProgressListener | None = None) -> StreamVerifier:
    """Validate a handoff and return a new session continuing after cursor.

    On any identity/coverage mismatch :class:`HandoffRejected` is raised and
    no new confirming session is published; the previous session/record is
    not mutated.
    """
    if not isinstance(bundle, Handoff):
        bundle = decode_handoff(bundle)

    # 1. Same network configuration, release convention and declared span.
    digest = fingerprint_config(network, releases, bundle.span_first, bundle.span_stop)
    if digest != bundle.config_digest:
        raise HandoffRejected(
            'batch_config_mismatch',
            f'supplied configuration digest {digest} != bundle {bundle.config_digest}')
    if not (bundle.span_first <= bundle.cursor <= bundle.span_stop):
        raise HandoffRejected('cursor_outside_span', f'cursor={bundle.cursor}')

    # 2. Stable batch record, if the caller shares the issuing registry.
    generation = 1
    if registry is not None:
        record = registry.get_batch(bundle.batch_id)
        if record is not None:
            record_matches = (
                record.config_digest == bundle.config_digest
                and record.cursor == bundle.cursor
                and record.archive_id == bundle.archive_id
                and (record.archive_first, record.archive_stop)
                == (bundle.archive_first, bundle.archive_stop)
                and record.archive_digest == bundle.archive_digest)
            if not record_matches:
                raise HandoffRejected(
                    'batch_record_mismatch',
                    'bundle does not match the registered confirmed batch record')
            generation = record.generation + 1

    # 3. Archive identity and prefix coverage must match the confirmed record.
    prefix = _resolve_archive(archive, bundle, registry)
    if prefix.archive_id != bundle.archive_id:
        raise HandoffRejected('archive_identity_mismatch',
                              f'archive {prefix.archive_id!r} != bundle {bundle.archive_id!r}')
    if (prefix.first, prefix.stop) != (bundle.archive_first, bundle.archive_stop):
        raise HandoffRejected(
            'archive_coverage_mismatch',
            f'archive coverage [{prefix.first}, {prefix.stop}) != confirmed record '
            f'[{bundle.archive_first}, {bundle.archive_stop})')
    expected_coverage = (bundle.span_first, bundle.cursor)
    if (bundle.archive_first, bundle.archive_stop) != expected_coverage:
        raise HandoffRejected(
            'archive_coverage_mismatch',
            f'archive coverage [{bundle.archive_first}, {bundle.archive_stop}) '
            f'must equal the confirmed prefix {expected_coverage}')
    if bundle.archive_digest and prefix.digest != bundle.archive_digest:
        raise HandoffRejected('archive_digest_mismatch',
                              f'archive content digest {prefix.digest} != '
                              f'bundle {bundle.archive_digest}')

    # 4. Archive windows must themselves be complete and cover every station.
    from .journal_stream import window_coverage_problems
    for window in prefix.windows:
        problems = window_coverage_problems(
            network, window, cursor=window.first,
            span_first=bundle.span_first, span_stop=bundle.span_stop)
        # Coverage checks against cursor=window.first only flag range rules;
        # the important check here is per-window station completeness.
        hard = [p for p in problems if p.reason in (
            'missing_station', 'duplicate', 'unknown_station', 'bad_range',
            'event_outside_window', 'count_mismatch')]
        if hard:
            raise HandoffRejected('archive_coverage_mismatch',
                                  'archive window is not a complete confirmed window: '
                                  + '; '.join(p.reason for p in hard))

    archive_index = prefix.event_index()

    # 5. Attached recent rounds: capped and identical to the archive record.
    cap = max(1, max((edge.tokens for edge in network.channels), default=0))
    attached_rounds = 0
    for recent in bundle.recent:
        width = recent.stop - recent.first
        attached_rounds += width
        if recent.stop > bundle.cursor or recent.first < bundle.span_first:
            raise HandoffRejected('attachment_range_mismatch',
                                  f'attached window [{recent.first}, {recent.stop}) '
                                  'is outside the confirmed cursor prefix')
        if width > cap:
            raise HandoffRejected('attachment_too_large',
                                  f'attached {width} rounds exceeds cap {cap}')
        for event in recent.events:
            archived = archive_index.get(event.label)
            if archived is None:
                raise HandoffRejected(
                    'attachment_basis_missing',
                    f'attached event {event.label} is absent from the archive prefix')
            if archived != event:
                raise HandoffRejected(
                    'attachment_record_mismatch',
                    f'attached event {event.label} differs from the confirmed archive record')
    if attached_rounds > cap:
        raise HandoffRejected('attachment_too_large',
                              f'{attached_rounds} attached rounds exceed cap {cap}')

    # 6. Build the successor session seeded with the trusted prefix history.
    session = StreamVerifier(
        network, releases, span=(bundle.span_first, bundle.span_stop),
        batch_id=bundle.batch_id, cursor=bundle.cursor, generation=generation,
        on_confirmed=on_confirmed, on_progress=on_progress)
    session.archive_id = bundle.archive_id
    session.handoff_bundle = bundle
    session.seed_prefix(archive_index.values())
    return session


# Short names used by callers that speak the takeover vocabulary.
resume = takeover
accept_handoff = takeover
