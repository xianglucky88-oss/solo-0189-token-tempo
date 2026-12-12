"""Incremental streaming verification of XML replay windows.

This module extends the offline journal auditor with a byte-at-a-time
streaming session.  A caller may feed arbitrary byte chunks -- tags,
attribute values and even UTF-8 multibyte characters may be split across
chunks -- and may deliver complete windows out of round order inside a
declared verification span.

A window is confirmed only when the contiguous causal history reaching it
is complete and every firing time together with the full set of tied
causes equals the independent recurrence.  Confirmed windows are delivered
in round order as a contiguous prefix.

Five document-level failure classes are kept distinct:

* :class:`TruncatedJournal` -- the byte stream ended in the middle of a
  document, tag, attribute value or UTF-8 sequence (文档截断);
* :class:`JournalFormatError` -- XML is not well formed or the journal
  schema/lexical values are invalid (格式错);
* :class:`CoverageError` -- missing, duplicate or out-of-range rounds and
  station names (覆盖错);
* :class:`ContentContradiction` -- a time or the tied-cause set disagrees
  with the recomputed earliest schedule; the report names the earliest
  round/station and the expected value and all tied causes (内容矛盾);
* :class:`MissingBasis` -- coverage is present but the causal history the
  recurrence needs lies outside the confirmed cursor/archive prefix
  (缺依据).

The legacy whole-file entry points in :mod:`tokentempo.journal_check` remain
unchanged and usable.
"""
from __future__ import annotations

import hashlib
import json
import xml.parsers.expat as expat
from collections import deque
from dataclasses import dataclass, field
from fractions import Fraction
from typing import Any, Callable, Iterable, Mapping

from .adjacency import adjacency
from .deadlock import Deadlock, witness
from .event import Cause, Event, Label
from .journal_xml import JournalContent, Window, _element, _event, _index
from .model import Network
from .release import Release
from .zero_delay import order

__all__ = [
    # Errors / reports
    'StreamJournalError', 'TruncatedJournal', 'JournalFormatError',
    'CoverageError', 'ContentContradiction', 'MissingBasis',
    'HandoffRejected', 'CoverageProblem', 'Issue', 'Progress',
    'RoundProgress', 'DeliveryOutcome', 'FeedResult', 'StreamResult',
    # Parsing
    'IncrementalWindowParser', 'parse_journal_bytes', 'parse_window_bytes',
    'coerce_window', 'window_from_mapping', 'window_to_mapping',
    'event_to_mapping', 'cause_to_mapping', 'cause_from_mapping',
    'fingerprint_config', 'canonical_cause_order',
    # Session / functional API
    'StreamVerifier', 'StreamingVerifier', 'JournalStream', 'StreamJournal',
    'JournalStreamVerifier', 'StreamingJournalChecker', 'JournalStreamChecker',
    'StreamChecker', 'StreamingJournal', 'stream_verifier',
    'verify_stream', 'stream_verify', 'check_stream', 'inspect_stream',
    'verify_journal_stream', 'run_stream', 'stream_journal',
    'check_journal_stream', 'stream_check_journal',
    # Error aliases
    'JournalTruncated', 'JournalTruncation', 'MalformedJournal',
    'JournalFormat', 'CoverageViolation', 'CoverageFailure',
    'ReplayContradiction', 'ContradictionFailure',
    'MissingCausalBasis', 'MissingBasisError',
    'TakeoverRejected', 'HandoffError',
]

# Expat finalize error codes that mean "the input ended before the document
# was complete" rather than "the markup is illegal":
#   3 XML_ERROR_NO_ELEMENT_FOUND (empty/root never closed)
#   5 XML_ERROR_UNCLOSED_TOKEN
#   6 XML_ERROR_PARTIAL_CHAR (split UTF-8 sequence left at EOF)
_TRUNCATION_CODES = frozenset((3, 5, 6))


# ---------------------------------------------------------------------------
# Typed failure taxonomy
# ---------------------------------------------------------------------------

class StreamJournalError(Exception):
    """Base class for every streaming journal verification failure."""

    code = 'stream_error'
    category = '核验错误'

    def __init__(self, message: str = '', *, details: Mapping[str, Any] | None = None):
        super().__init__(message or self.category)
        self.message = message or self.category
        self.details = dict(details or {})

    def to_report(self) -> dict[str, Any]:
        return {'kind': self.code, 'category': self.category, 'message': self.message,
                **self.details}


class TruncatedJournal(StreamJournalError):
    """The transmitted byte stream ended before the journal document finished."""

    code = 'truncated'
    category = '文档截断'


class JournalFormatError(StreamJournalError):
    """The XML is not well formed or violates the journal record format."""

    code = 'format'
    category = '格式错'


class CoverageError(StreamJournalError):
    """Round/station coverage is missing, duplicated or out of the declared span."""

    code = 'coverage'
    category = '覆盖错'

    def __init__(self, problems: Iterable['CoverageProblem'], message: str | None = None):
        self.problems = tuple(problems)
        if not self.problems:
            raise ValueError('CoverageError requires at least one problem')
        first = self.problems[0]
        if message is None:
            where = f' round={first.round}' if first.round is not None else ''
            who = f' station={first.station}' if first.station else ''
            message = f'覆盖错误: {first.reason}{where}{who}: {first.detail}'.rstrip(': ')
        super().__init__(message, details={'problems': [p.to_dict() for p in self.problems]})


class ContentContradiction(StreamJournalError):
    """A delivered event disagrees with the independent earliest schedule."""

    code = 'contradiction'
    category = '内容矛盾'

    def __init__(self, *, round: int, station: str,
                 expected_time: Fraction, expected_causes: Iterable[Cause],
                 actual_time: Fraction | None = None,
                 actual_causes: Iterable[Cause] | None = None):
        self.round = round
        self.station = station
        self.expected_time = Fraction(expected_time)
        self.expected_causes = tuple(expected_causes)
        self.actual_time = None if actual_time is None else Fraction(actual_time)
        self.actual_causes = None if actual_causes is None else tuple(actual_causes)
        expected = ', '.join(_cause_brief(c) for c in self.expected_causes)
        message = (f'内容矛盾: 第 {round} 轮站点 {station} 的最早时刻应为 '
                   f'{self.expected_time}，全部并列原因: [{expected}]')
        super().__init__(message, details=self.report())

    def report(self) -> dict[str, Any]:
        return {
            'kind': self.code,
            'category': self.category,
            'round': self.round,
            'station': self.station,
            'expected_time': str(self.expected_time),
            'expected_causes': [cause_to_mapping(c) for c in self.expected_causes],
            'actual_time': None if self.actual_time is None else str(self.actual_time),
            'actual_causes': None if self.actual_causes is None
            else [cause_to_mapping(c) for c in self.actual_causes],
        }

    def to_report(self) -> dict[str, Any]:
        return self.report()


class MissingBasis(StreamJournalError):
    """The record is complete-looking but its causal history is not available."""

    code = 'missing_basis'
    category = '缺依据'

    def __init__(self, *, round: int, station: str, label: Label | None = None,
                 needed: str = '', message: str | None = None):
        self.round = round
        self.station = station
        self.label = label
        self.needed = needed
        where = f' ({label.station}#{label.index})' if label is not None else ''
        super().__init__(message or f'缺依据: 第 {round} 轮站点 {station} 的因果依据'
                                    f'{where} 不在已确认前缀或归档前缀中{needed}',
                         details={'round': round, 'station': station,
                                  'label': None if label is None else (label.station, label.index)})


class HandoffRejected(StreamJournalError):
    """A takeover request did not match the stable batch/archive record."""

    code = 'handoff_rejected'
    category = '接管拒绝'

    def __init__(self, reason: str, detail: str = ''):
        self.reason = reason
        super().__init__(f'接管被拒绝: {reason}' + (f' ({detail})' if detail else ''),
                         details={'reason': reason, 'detail': detail})


@dataclass(frozen=True)
class CoverageProblem:
    """One deterministic coverage finding."""

    reason: str  # missing_round | missing_station | duplicate | out_of_range |
                 # unknown_station | bad_range | event_outside_window |
                 # count_mismatch | before_cursor | crosses_cursor
    round: int | None = None
    station: str | None = None
    detail: str = ''
    identical: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {'reason': self.reason, 'round': self.round, 'station': self.station,
                'detail': self.detail, 'identical': self.identical}


@dataclass(frozen=True)
class Issue:
    """A collected (non-fatal-to-the-process) verification finding."""

    kind: str
    message: str
    round: int | None = None
    station: str | None = None
    details: Mapping[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {'kind': self.kind, 'message': self.message, 'round': self.round,
                'station': self.station, 'details': dict(self.details)}


# ---------------------------------------------------------------------------
# Serialization / canonical identities
# ---------------------------------------------------------------------------

_KIND_RANK = {'release': 0, 'order': 1, 'initial_token': 2, 'channel': 3}


def canonical_cause_order(causes: Iterable[Cause]) -> tuple[Cause, ...]:
    """Stable ordering for tied-cause reports (recurrence order is used live)."""
    return tuple(sorted(causes, key=lambda c: (
        _KIND_RANK.get(c.kind, 9), c.channel or '',
        c.predecessor.station if c.predecessor is not None else '',
        c.predecessor.index if c.predecessor is not None else -1)))


def _cause_brief(cause: Cause) -> str:
    if cause.kind == 'release':
        return 'release'
    if cause.kind == 'initial_token':
        return f'initial_token:{cause.channel}'
    pred = cause.predecessor
    if cause.kind == 'order':
        return f'order:{pred.station}#{pred.index}' if pred else 'order'
    return f'channel:{cause.channel}->{pred.station}#{pred.index}' if pred else f'channel:{cause.channel}'


def cause_to_mapping(cause: Cause) -> dict[str, Any]:
    data: dict[str, Any] = {'kind': cause.kind}
    if cause.channel is not None:
        data['channel'] = cause.channel
    if cause.predecessor is not None:
        data['station'] = cause.predecessor.station
        data['round'] = cause.predecessor.index
    return data


def cause_from_mapping(data: Mapping[str, Any]) -> Cause:
    kind = data.get('kind')
    if kind == 'release':
        return Cause('release')
    if kind == 'initial_token':
        channel = data.get('channel')
        if not isinstance(channel, str) or not channel:
            raise JournalFormatError('initial_token cause needs a channel')
        return Cause('initial_token', channel)
    if kind in ('order', 'channel'):
        station = data.get('station')
        raw_round = data.get('round')
        if not isinstance(station, str) or not station or raw_round is None:
            raise JournalFormatError(f'{kind} cause needs station and round')
        try:
            index = int(raw_round)
        except (TypeError, ValueError) as exc:
            raise JournalFormatError('invalid cause round') from exc
        if isinstance(raw_round, str) and (not raw_round.isascii() or not raw_round.isdecimal()):
            raise JournalFormatError('invalid cause round')
        channel = data.get('channel') if kind == 'channel' else None
        if kind == 'channel' and (not isinstance(channel, str) or not channel):
            raise JournalFormatError('channel cause needs a channel')
        return Cause(kind, channel, Label(station, index))
    raise JournalFormatError(f'unknown event cause: {kind!r}')


def event_to_mapping(event: Event) -> dict[str, Any]:
    return {'station': event.label.station, 'round': event.label.index,
            'time': str(event.time),
            'causes': [cause_to_mapping(c) for c in event.causes]}


def window_to_mapping(window: Window) -> dict[str, Any]:
    return {'first': window.first, 'stop': window.stop,
            'events': [event_to_mapping(e) for e in window.events]}


def window_from_mapping(data: Mapping[str, Any]) -> Window:
    try:
        first = int(data['first'])
        stop = int(data['stop'])
        raw_events = data['events']
    except (KeyError, TypeError, ValueError) as exc:
        raise JournalFormatError('invalid window record') from exc
    if not isinstance(raw_events, (list, tuple)):
        raise JournalFormatError('window events must be a list')
    events = []
    for raw in raw_events:
        station = raw.get('station')
        round_raw = raw.get('round')
        time_raw = raw.get('time')
        if not isinstance(station, str) or not station or round_raw is None or time_raw is None:
            raise JournalFormatError('invalid fire record')
        try:
            index = int(round_raw)
            when = Fraction(str(time_raw))
        except (TypeError, ValueError, ZeroDivisionError) as exc:
            raise JournalFormatError('invalid fire round or time') from exc
        causes = tuple(cause_from_mapping(c) for c in raw.get('causes', ()))
        events.append(Event(Label(station, index), when, causes))
    return Window(first, stop, tuple(events))


def _release_parts(release: Release) -> list[str]:
    return [str(release.start), str(release.cadence), [str(t) for t in release.times]]


def fingerprint_config(network: Network, releases: Mapping[str, Release] | None,
                       span_first: int, span_stop: int) -> str:
    """Stable content identity of the network, release convention and span."""
    releases = dict(releases or {})
    payload = {
        'stations': list(network.stations),
        # Channels are identity by key; sort so construction order cannot
        # change the stable batch identity of the same configuration.
        'channels': sorted(
            ([c.key, c.source, c.destination, str(c.delay), c.tokens]
             for c in network.channels), key=lambda row: row[0]),
        'releases': sorted((station, _release_parts(clock))
                           for station, clock in releases.items()),
        'span': [span_first, span_stop],
    }
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True,
                     separators=(',', ':')).encode('utf-8')
    return 'cfg-' + hashlib.sha256(raw).hexdigest()


def default_batch_id(config_digest: str) -> str:
    return 'batch-' + config_digest[4:20]


# ---------------------------------------------------------------------------
# Incremental byte parser
# ---------------------------------------------------------------------------

class _Node:
    """Minimal ElementTree-like node used with the shared journal decoders."""

    __slots__ = ('tag', 'attrib', 'children', 'text', 'tail')

    def __init__(self, tag: str, attrib: Mapping[str, str]):
        self.tag = tag
        self.attrib: dict[str, str] = dict(attrib)
        self.children: list['_Node'] = []
        self.text = ''
        self.tail = ''

    def get(self, key: str, default: str | None = None) -> str | None:
        return self.attrib.get(key, default)

    def __len__(self) -> int:
        return len(self.children)

    def __iter__(self):
        return iter(self.children)


def _expat_is_truncation(code: int) -> bool:
    return code in _TRUNCATION_CODES


class IncrementalWindowParser:
    """Feed arbitrary byte chunks; decode each ``<window>`` as it closes.

    The underlying expat parser is non-final for every ``feed`` call, so a
    multibyte UTF-8 sequence or a half-written tag/attribute at a chunk
    boundary is buffered until the next chunk.  ``close`` finalizes and
    turns premature EOF into :class:`TruncatedJournal`.
    """

    def __init__(self):
        self._parser = expat.ParserCreate()
        self._stack: list[_Node] = []
        self.root_tags: list[str] = []
        self.completed: list[Window] = []
        self.doctype_seen = False
        parser = self._parser
        parser.StartElementHandler = self._start_element
        parser.EndElementHandler = self._end_element
        parser.CharacterDataHandler = self._character_data
        parser.StartDoctypeDeclHandler = self._doctype

    # -- expat handlers ----------------------------------------------------
    def _doctype(self, name: str, system_id: str | None, public_id: str | None,
                 has_internal_subset: bool) -> None:
        self.doctype_seen = True
        raise JournalFormatError('journal XML does not allow document type declarations')

    def _start_element(self, name: str, attrs: dict[str, str]) -> None:
        node = _Node(name, attrs)
        if not self._stack:
            self.root_tags.append(name)
        else:
            self._stack[-1].children.append(node)
        self._stack.append(node)

    def _character_data(self, data: str) -> None:
        if not self._stack:
            return
        top = self._stack[-1]
        if top.children:
            top.children[-1].tail += data
        else:
            top.text += data

    def _end_element(self, name: str) -> None:
        node = self._stack.pop()
        if node.tag != name:  # expat normally raises tag mismatch first
            raise JournalFormatError(f'XML closing tag mismatch: {name!r}')
        if name == 'replay':
            if node.attrib:
                raise JournalFormatError('invalid replay record: unexpected attributes')
            if (node.text and node.text.strip()):
                raise JournalFormatError('unexpected text inside replay record')
            for child in node.children:
                if child.tag != 'window':
                    raise JournalFormatError(
                        f'replay document may only contain window elements, got <{child.tag}>')
        if name == 'window':
            self.completed.append(self._decode_window_node(node))

    @staticmethod
    def _decode_window_node(node: _Node) -> Window:
        try:
            _element(node, 'window', ('first', 'stop'))
            first = _index(node.get('first'))
            stop = _index(node.get('stop'))
            if stop <= first:
                raise JournalContent('window stop must be greater than first')
            events = tuple(_event(child) for child in node.children)
        except JournalContent as exc:
            raise JournalFormatError(str(exc)) from exc
        return Window(first, stop, events)

    # -- public feeding ----------------------------------------------------
    def feed(self, data: bytes | str) -> tuple[Window, ...]:
        if isinstance(data, str):
            data = data.encode('utf-8')
        before = len(self.completed)
        try:
            self._parser.Parse(data, False)
        except expat.ExpatError as exc:
            raise self._convert_error(exc, final=False) from exc
        return tuple(self.completed[before:])

    def close(self) -> tuple[Window, ...]:
        """Finalize the byte stream and return any windows decoded at EOF."""
        before = len(self.completed)
        try:
            self._parser.Parse(b'', True)
        except expat.ExpatError as exc:
            raise self._convert_error(exc, final=True) from exc
        if self.root_tags and self.root_tags[0] not in ('replay', 'window'):
            raise JournalFormatError(
                f'journal root must be <replay>, got <{self.root_tags[0]}>')
        return tuple(self.completed[before:])

    @staticmethod
    def _convert_error(exc: expat.ExpatError, *, final: bool) -> StreamJournalError:
        text = expat.ErrorString(exc.code)
        if final and _expat_is_truncation(exc.code):
            return TruncatedJournal(
                f'journal document is truncated at byte offset {exc.offset}: {text}')
        return JournalFormatError(f'invalid journal XML at byte offset {exc.offset}: {text}')


def parse_journal_bytes(data: bytes | str) -> tuple[Window, ...]:
    """Parse a complete journal document (or one bare window fragment)."""
    parser = IncrementalWindowParser()
    parser.feed(data)
    parser.close()
    return tuple(parser.completed)


def parse_window_bytes(data: bytes | str) -> Window:
    """Parse exactly one complete ``<window>`` fragment."""
    windows = parse_journal_bytes(data)
    if len(windows) != 1:
        raise JournalFormatError(f'expected one window fragment, found {len(windows)}')
    return windows[0]


def coerce_window(window: Window | Mapping[str, Any] | bytes | str) -> Window:
    """Normalize a window object, mapping or XML fragment into a ``Window``."""
    if isinstance(window, Window):
        return window
    if isinstance(window, Mapping):
        return window_from_mapping(window)
    if isinstance(window, (bytes, str)):
        return parse_window_bytes(window)
    raise JournalFormatError(f'unsupported window delivery: {type(window)!r}')


# ---------------------------------------------------------------------------
# Coverage validation
# ---------------------------------------------------------------------------

def window_coverage_problems(
    network: Network,
    window: Window,
    *,
    cursor: int,
    span_first: int,
    span_stop: int,
    known_labels: Mapping[Label, Window] | None = None,
) -> list[CoverageProblem]:
    """Return every coverage finding for one delivered window.

    ``cursor`` is the exclusive boundary of the already confirmed prefix in
    this session; the accepted receive range is ``[cursor, span_stop)``.
    """
    problems: list[CoverageProblem] = []
    stations = tuple(network.stations)
    station_order = {name: i for i, name in enumerate(stations)}
    first, stop = window.first, window.stop

    if type(first) is not int or type(stop) is not int:
        problems.append(CoverageProblem('bad_range', detail='round bounds must be integers'))
        return problems
    if first < 0 or stop <= first:
        problems.append(CoverageProblem(
            'bad_range', round=first,
            detail=f'invalid window range [{first}, {stop})'))
        return problems

    # Receive-range rules relative to the confirmed cursor and config span.
    if stop <= cursor:
        problems.append(CoverageProblem(
            'before_cursor', round=first,
            detail=f'window [{first}, {stop}) is already inside the confirmed prefix '
                   f'(cursor={cursor}); old windows must not be redelivered as new'))
    elif first < cursor < stop:
        problems.append(CoverageProblem(
            'crosses_cursor', round=first,
            detail=f'window [{first}, {stop}) crosses the confirmed cursor {cursor}; '
                   'resend the part after the cursor as its own window'))
    if first < span_first or stop > span_stop:
        problems.append(CoverageProblem(
            'out_of_range', round=first,
            detail=f'window [{first}, {stop}) is outside the declared configuration span '
                   f'[{span_first}, {span_stop})'))

    seen: set[tuple[int, str]] = set()
    received: set[tuple[int, str]] = set()
    for event in window.events:
        label = event.label
        key = (label.index, label.station)
        if not (first <= label.index < stop):
            problems.append(CoverageProblem(
                'event_outside_window', round=label.index, station=label.station,
                detail=f'fire is outside its window [{first}, {stop})'))
        if label.station not in station_order:
            problems.append(CoverageProblem(
                'unknown_station', round=label.index, station=label.station,
                detail='station name is not part of the network configuration'))
        if key in seen:
            problems.append(CoverageProblem(
                'duplicate', round=label.index, station=label.station,
                detail='duplicate fire identity inside the same window'))
        seen.add(key)
        received.add(key)
        if known_labels is not None and label in known_labels:
            owner = known_labels[label]
            identical = owner == window
            problems.append(CoverageProblem(
                'duplicate', round=label.index, station=label.station,
                detail=f'identity already accepted in window [{owner.first}, {owner.stop})',
                identical=identical))

    expected = {(r, station) for r in range(first, stop) for station in stations}
    usable_received = {(r, s) for (r, s) in received if s in station_order
                       and first <= r < stop}
    missing = sorted(expected - usable_received,
                     key=lambda key: (key[0], station_order[key[1]]))
    for round_index, station in missing:
        problems.append(CoverageProblem(
            'missing_station', round=round_index, station=station,
            detail='window does not contain exactly one fire for every station'))
    expected_count = len(stations) * (stop - first)
    if len(window.events) != expected_count and not missing:
        problems.append(CoverageProblem(
            'count_mismatch', round=first,
            detail=f'window has {len(window.events)} fires but coverage requires '
                   f'{expected_count}'))
    return problems


# ---------------------------------------------------------------------------
# Progress / delivery reports
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class RoundProgress:
    round: int
    received_stations: tuple[str, ...]
    confirmed_stations: tuple[str, ...]
    pending_events: int
    status: str  # missing | partial | received | confirmed | blocked

    def to_dict(self) -> dict[str, Any]:
        return {'round': self.round,
                'received_stations': list(self.received_stations),
                'confirmed_stations': list(self.confirmed_stations),
                'pending_events': self.pending_events, 'status': self.status}


@dataclass(frozen=True)
class Progress:
    batch_id: str
    generation: int
    span_first: int
    span_stop: int
    cursor: int
    start_cursor: int
    station_count: int
    span_rounds: int
    capacity: int
    period_capacity: int
    pending_events: int
    peak_pending_events: int
    confirmed_events: int
    confirmed_rounds: int
    prefix_events: int
    accepted_windows: int
    confirmed_windows: int
    rejected_windows: int
    received_rounds: int
    status: str
    rounds: tuple[RoundProgress, ...]
    issues: tuple[dict[str, Any], ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            'batch_id': self.batch_id, 'generation': self.generation,
            'span': [self.span_first, self.span_stop], 'cursor': self.cursor,
            'start_cursor': self.start_cursor,
            'station_count': self.station_count, 'span_rounds': self.span_rounds,
            'capacity': self.capacity, 'period_capacity': self.period_capacity,
            'pending_events': self.pending_events,
            'peak_pending_events': self.peak_pending_events,
            'confirmed_events': self.confirmed_events,
            'confirmed_rounds': self.confirmed_rounds,
            'prefix_events': self.prefix_events,
            'accepted_windows': self.accepted_windows,
            'confirmed_windows': self.confirmed_windows,
            'rejected_windows': self.rejected_windows,
            'received_rounds': self.received_rounds, 'status': self.status,
            'rounds': [r.to_dict() for r in self.rounds],
            'issues': list(self.issues),
        }

    def __getitem__(self, key: str) -> Any:
        return self.to_dict()[key]


@dataclass(frozen=True)
class DeliveryOutcome:
    status: str  # accepted | confirmed | rejected
    window: Window | None
    accepted_events: int = 0
    confirmed: tuple[Window, ...] = ()
    issue: StreamJournalError | None = None

    @property
    def ok(self) -> bool:
        return self.status != 'rejected'

    def to_dict(self) -> dict[str, Any]:
        return {'status': self.status,
                'window': None if self.window is None else window_to_mapping(self.window),
                'accepted_events': self.accepted_events,
                'confirmed': [window_to_mapping(w) for w in self.confirmed],
                'issue': None if self.issue is None else self.issue.to_report()}


@dataclass(frozen=True)
class FeedResult:
    windows: tuple[Window, ...]
    deliveries: tuple[DeliveryOutcome, ...]
    confirmed: tuple[Window, ...]

    @property
    def ok(self) -> bool:
        return all(d.ok for d in self.deliveries)


@dataclass(frozen=True)
class StreamResult:
    session: 'StreamVerifier'
    windows: tuple[Window, ...]
    progress: Progress
    peak_pending_events: int

    @property
    def confirmed_windows(self) -> tuple[Window, ...]:
        return self.windows


# ---------------------------------------------------------------------------
# Streaming verification session
# ---------------------------------------------------------------------------

ProgressListener = Callable[[Progress], None]
ConfirmListener = Callable[[Window], None]


class StreamVerifier:
    """Incremental window receiver and contiguous-round confirmation engine.

    Parameters
    ----------
    network:
        Independent timed-event graph (same configuration for the batch).
    releases:
        Optional per-station release clocks (the release convention).
    rounds / span:
        Declared pending-verification configuration span.  ``rounds=N`` means
        ``span=(0, N)``; alternatively pass ``span=(first, stop)``.
    batch_id:
        Stable batch identity.  When omitted a content-derived id is used so
        the same network/release/span configuration gets the same identity.
    cursor:
        Exclusive boundary of an already confirmed prefix (used by takeover).
        Defaults to ``span_first``.
    on_confirmed / on_progress:
        Optional listeners invoked in round order as windows confirm and after
        every ingestion.
    max_events:
        Event budget checked against the total span, mirroring the offline
        auditor.
    """

    def __init__(self,
                 network: Network,
                 releases: Mapping[str, Release] | None = None,
                 *,
                 rounds: int | None = None,
                 span: tuple[int, int] | None = None,
                 batch_id: str | None = None,
                 cursor: int | None = None,
                 generation: int = 1,
                 on_confirmed: ConfirmListener | None = None,
                 on_progress: ProgressListener | None = None,
                 max_events: int = 100000):
        if not isinstance(network, Network):
            raise TypeError('StreamVerifier requires a tokentempo.Network')
        if type(max_events) is not int or max_events < 0:
            raise ValueError('invalid event limit')
        self.network = network
        self.stations: tuple[str, ...] = tuple(network.stations)
        self.station_order = {name: i for i, name in enumerate(self.stations)}
        self.releases: dict[str, Release] = dict(releases or {})
        unknown = set(self.releases) - set(self.stations)
        if unknown:
            raise ValueError(f'release refers to unknown station: {sorted(unknown)}')

        topology, blocked = order(network)
        if blocked:
            # A token-free zero-delay cycle deadlocks the recurrence, exactly
            # as the finite replay does; this is a configuration error.
            raise Deadlock(witness(network))
        self.topology: tuple[str, ...] = topology
        self.incoming = adjacency(network, outgoing=False)
        self._default_release = Release()

        if span is not None:
            try:
                span_first, span_stop = span
            except (TypeError, ValueError) as exc:
                raise ValueError('span must be a (first, stop) pair') from exc
            if type(span_first) is not int or type(span_stop) is not int \
                    or span_first < 0 or span_stop <= span_first:
                raise ValueError('span must be a nonempty nonnegative [first, stop) range')
        else:
            if rounds is None:
                raise ValueError('declare the verification span via rounds= or span=')
            if type(rounds) is not int or rounds < 0:
                raise ValueError('rounds must be a nonnegative integer')
            span_first, span_stop = 0, rounds
        self.span_first, self.span_stop = span_first, span_stop
        self.span_rounds = span_stop - span_first
        self.station_count = len(self.stations)
        self.capacity = self.station_count * self.span_rounds
        if span_stop * self.station_count > max_events:
            raise ValueError('journal span exceeds the event limit')

        # Maximum round offset referenced through any channel token stock;
        # the handoff attachment may cover at most max(1, this) rounds.
        self.token_lookback = max(1, max((edge.tokens for edge in network.channels),
                                         default=0))

        self.config_digest = fingerprint_config(
            network, self.releases, span_first, span_stop)
        self.batch_id = batch_id or default_batch_id(self.config_digest)
        if not isinstance(self.batch_id, str) or not self.batch_id:
            raise ValueError('batch_id must be a nonempty string')
        self.generation = type(generation) is int and generation >= 1 and generation or 1

        if cursor is None:
            cursor = span_first
        if type(cursor) is not int or not (span_first <= cursor <= span_stop):
            raise ValueError('cursor must lie within the declared span')
        self.start_cursor = cursor
        self.cursor = cursor

        self._on_confirmed = on_confirmed
        self._progress_listeners: list[ProgressListener] = []
        if on_progress is not None:
            self._progress_listeners.append(on_progress)

        self._parser = IncrementalWindowParser()
        self._byte_ever_fed = False
        self._windows_by_key: dict[tuple[int, int], Window] = {}
        self._round_window: dict[int, Window] = {}
        self._known_labels: dict[Label, Window] = {}
        self._pending: dict[Label, Window] = {}
        self._confirmed_events: dict[Label, Event] = {}
        self._session_confirmed: set[Label] = set()
        self._prefix_labels: set[Label] = set()
        self._round_received: dict[int, set[str]] = {}
        self._round_confirmed: dict[int, set[str]] = {}
        self._confirmed_windows: list[Window] = []
        self._confirmed_queue: deque[Window] = deque()

        self.peak_pending_events = 0
        self.accepted_windows = 0
        self.rejected_windows = 0
        self.finished = False
        self.closed = False
        self.issues: list[Issue] = []
        self.coverage_problems: list[CoverageProblem] = []
        self.error: StreamJournalError | None = None
        self.contradiction: ContentContradiction | None = None
        self.basis_error: MissingBasis | None = None
        self.archive_id: str | None = None
        self.handoff_bundle: Any = None

    # -- progress ----------------------------------------------------------
    def add_progress_listener(self, listener: ProgressListener) -> None:
        self._progress_listeners.append(listener)

    def _record_issue(self, error: StreamJournalError) -> None:
        details = {k: v for k, v in error.details.items() if k != 'problems'}
        self.issues.append(Issue(error.code, error.message,
                                 round=getattr(error, 'round', None),
                                 station=getattr(error, 'station', None),
                                 details=details))

    def progress(self) -> Progress:
        round_rows = []
        for round_index in range(self.span_first, self.span_stop):
            received = self._round_received.get(round_index, set())
            confirmed = self._round_confirmed.get(round_index, set())
            pending = sum(1 for label in self._pending if label.index == round_index)
            if round_index in self._round_confirmed and \
                    len(self._round_confirmed[round_index]) == self.station_count:
                status = 'confirmed'
            elif pending:
                status = 'pending' if received else 'partial'
            elif received:
                status = 'partial'
            else:
                status = 'missing'
            if self.contradiction is not None and self.contradiction.round == round_index:
                status = 'blocked'
            round_rows.append(RoundProgress(
                round_index,
                tuple(self.stations[i] for i in sorted(
                    self.station_order[s] for s in received if s in self.station_order)),
                tuple(self.stations[i] for i in sorted(
                    self.station_order[s] for s in confirmed if s in self.station_order)),
                pending, status))
        if self.contradiction is not None:
            status = 'contradiction'
        elif self.basis_error is not None:
            status = 'missing_basis'
        elif self.coverage_problems:
            status = 'coverage_error'
        elif self.cursor >= self.span_stop:
            status = 'complete'
        elif self.finished:
            # Byte stream finalized but the declared span is not fully
            # covered: a normal end-of-file gap for the whole-file path, or
            # a deliberate handoff after a confirmed prefix.  The caller
            # decides via require_complete() / handoff.
            status = 'finished'
        else:
            status = 'running'
        return Progress(
            batch_id=self.batch_id, generation=self.generation,
            span_first=self.span_first, span_stop=self.span_stop,
            cursor=self.cursor, start_cursor=self.start_cursor,
            station_count=self.station_count, span_rounds=self.span_rounds,
            capacity=self.capacity,
            period_capacity=self.station_count * (self.span_stop - self.start_cursor),
            pending_events=len(self._pending),
            peak_pending_events=self.peak_pending_events,
            confirmed_events=len(self._session_confirmed),
            confirmed_rounds=self.cursor - self.start_cursor,
            prefix_events=len(self._prefix_labels),
            accepted_windows=self.accepted_windows,
            confirmed_windows=len(self._confirmed_windows),
            rejected_windows=self.rejected_windows,
            received_rounds=len(self._round_received),
            status=status, rounds=tuple(round_rows),
            issues=tuple(i.to_dict() for i in self.issues))

    def _emit_progress(self) -> None:
        snapshot = self.progress()
        for listener in tuple(self._progress_listeners):
            listener(snapshot)

    # -- prefix seeding (takeover) ----------------------------------------
    def seed_prefix(self, events: Iterable[Event] | Mapping[Label, Event]) -> None:
        """Load the validated confirmed archive/attachment history.

        Seeded events satisfy recurrence lookups but are never emitted as new
        confirmations by this end.
        """
        if isinstance(events, Mapping):
            items = events.items()
        else:
            items = ((event.label, event) for event in events)
        for label, event in items:
            if label not in self._confirmed_events:
                self._confirmed_events[label] = event
                self._prefix_labels.add(label)
                # The validated archive prefix is already confirmed batch
                # progress; reflect it in the per-round/station snapshot so a
                # takeover end publishes the full batch state without
                # re-emitting the old windows.
                self._round_received.setdefault(label.index, set()).add(label.station)
                self._round_confirmed.setdefault(label.index, set()).add(label.station)

    # -- byte / window ingestion -------------------------------------------
    def feed(self, data: bytes | str, *, strict: bool = False) -> FeedResult:
        """Feed one arbitrary byte chunk of the journal document."""
        if self.closed:
            raise StreamJournalError('this verification session has already been finished')
        self._byte_ever_fed = True
        if isinstance(data, str):
            data = data.encode('utf-8')
        windows = self._parser.feed(data)
        deliveries = [self._ingest_window(w) for w in windows]
        confirmed = tuple(w for d in deliveries for w in d.confirmed)
        self._emit_progress()
        if strict:
            self.raise_for_status()
        return FeedResult(windows=windows, deliveries=tuple(deliveries), confirmed=confirmed)

    def submit_window(self, window: Window | Mapping[str, Any] | bytes | str,
                     *, strict: bool = False) -> DeliveryOutcome:
        """Accept one complete window as an out-of-order delivery unit."""
        parsed = coerce_window(window)
        outcome = self._ingest_window(parsed)
        self._emit_progress()
        if strict and outcome.issue is not None:
            raise outcome.issue
        return outcome

    # Convenience aliases
    receive_window = submit_window
    accept_window = submit_window
    push_window = submit_window

    def _ingest_window(self, window: Window) -> DeliveryOutcome:
        problems = window_coverage_problems(
            self.network, window, cursor=self.cursor,
            span_first=self.span_first, span_stop=self.span_stop,
            known_labels=self._known_labels)
        if problems:
            error = CoverageError(problems)
            self.coverage_problems.extend(problems)
            self.rejected_windows += 1
            self.error = self.error or error
            self._record_issue(error)
            return DeliveryOutcome(status='rejected', window=window, issue=error)

        key = (window.first, window.stop)
        self._windows_by_key[key] = window
        for round_index in range(window.first, window.stop):
            self._round_window[round_index] = window
        self.accepted_windows += 1
        for event in window.events:
            label = event.label
            self._known_labels[label] = window
            self._pending[label] = window
            self._round_received.setdefault(label.index, set()).add(label.station)
        self.peak_pending_events = max(self.peak_pending_events, len(self._pending))

        confirmed = self._try_confirm()
        if confirmed:
            return DeliveryOutcome(status='confirmed', window=window,
                                   accepted_events=len(window.events),
                                   confirmed=tuple(confirmed))
        return DeliveryOutcome(status='accepted', window=window,
                               accepted_events=len(window.events))

    # -- causal recurrence and contiguous confirmation --------------------
    def _prior_time(self, label: Label, overlay: Mapping[Label, Fraction]) -> Fraction | None:
        if label in overlay:
            return overlay[label]
        event = self._confirmed_events.get(label)
        return None if event is None else event.time

    def _expected_round(self, round_index: int,
                        overlay: Mapping[Label, Fraction]) -> dict[str, tuple[Fraction, tuple[Cause, ...]]]:
        """Recompute earliest times and all tied causes for one round.

        Stations are evaluated in zero-delay topological order so same-round
        zero-token channels resolve against the upstream expected time.
        """
        round_times: dict[str, Fraction] = {}
        expected: dict[str, tuple[Fraction, tuple[Cause, ...]]] = {}
        for station in self.topology:
            bounds: dict[Cause, Fraction] = {
                Cause('release'): self.releases.get(station, self._default_release).at(round_index)}
            if round_index > 0:
                previous = Label(station, round_index - 1)
                when = self._prior_time(previous, overlay)
                if when is None:
                    raise MissingBasis(round=round_index, station=station, label=previous,
                                      needed='same-station previous-round firing')
                bounds[Cause('order', predecessor=previous)] = when
            for edge in self.incoming[station]:
                if round_index < edge.tokens:
                    bounds[Cause('initial_token', edge.key)] = Fraction(0)
                    continue
                predecessor = Label(edge.source, round_index - edge.tokens)
                if predecessor.index == round_index:
                    # Zero-token same-round dependence: topology guarantees the
                    # source station has already been evaluated.
                    when = round_times.get(edge.source)
                    if when is None:
                        raise MissingBasis(
                            round=round_index, station=station, label=predecessor,
                            needed='same-round zero-token predecessor')
                else:
                    when = self._prior_time(predecessor, overlay)
                    if when is None:
                        raise MissingBasis(
                            round=round_index, station=station, label=predecessor,
                            needed=f'channel {edge.key} predecessor history')
                bounds[Cause('channel', edge.key, predecessor)] = when + edge.delay
            earliest = max(bounds.values())
            tied = tuple(cause for cause, bound in bounds.items() if bound == earliest)
            round_times[station] = earliest
            expected[station] = (earliest, tied)
        return expected

    def _verify_window(self, window: Window) -> None:
        """Check every event of a contiguous window; raise on first mismatch."""
        overlay: dict[Label, Fraction] = {}
        for round_index in range(window.first, window.stop):
            submitted = {event.label.station: event
                         for event in window.events if event.label.index == round_index}
            try:
                expected_round = self._expected_round(round_index, overlay)
            except MissingBasis as exc:
                self.basis_error = exc
                self.error = self.error or exc
                self._record_issue(exc)
                raise
            for station in self.stations:  # report order: round then station order
                earliest, tied = expected_round[station]
                event = submitted.get(station)
                if event is None:  # coverage validation already prevents this
                    raise CoverageError([CoverageProblem(
                        'missing_station', round=round_index, station=station)])
                if event.time != earliest or set(event.causes) != set(tied):
                    contradiction = ContentContradiction(
                        round=round_index, station=station,
                        expected_time=earliest, expected_causes=tied,
                        actual_time=event.time, actual_causes=event.causes)
                    self.contradiction = contradiction
                    self.error = self.error or contradiction
                    self._record_issue(contradiction)
                    raise contradiction
            for station in self.stations:
                overlay[Label(station, round_index)] = expected_round[station][0]

    def _void_window(self, window: Window) -> None:
        for event in window.events:
            self._pending.pop(event.label, None)
            # Allow a corrected resend of the same identities after voiding.
            self._known_labels.pop(event.label, None)
        self._windows_by_key.pop((window.first, window.stop), None)
        for round_index in range(window.first, window.stop):
            self._round_window.pop(round_index, None)

    def _try_confirm(self) -> list[Window]:
        newly: list[Window] = []
        while self.cursor < self.span_stop:
            window = self._round_window.get(self.cursor)
            if window is None:
                break  # contiguous causal/coverage history has a gap
            try:
                self._verify_window(window)
            except ContentContradiction:
                self._void_window(window)
                break
            except MissingBasis:
                break
            for event in window.events:
                self._confirmed_events[event.label] = event
                self._session_confirmed.add(event.label)
                self._pending.pop(event.label, None)
                self._round_confirmed.setdefault(event.label.index, set()).add(
                    event.label.station)
            self.cursor = window.stop
            self._confirmed_windows.append(window)
            self._confirmed_queue.append(window)
            newly.append(window)
            if self._on_confirmed is not None:
                self._on_confirmed(window)
        return newly

    # -- output / lifecycle -------------------------------------------------
    def drain_confirmed(self) -> tuple[Window, ...]:
        """Return and clear the queued confirmed windows (round order)."""
        out = tuple(self._confirmed_queue)
        self._confirmed_queue.clear()
        return out

    @property
    def confirmed_windows(self) -> tuple[Window, ...]:
        return tuple(self._confirmed_windows)

    @property
    def pending_count(self) -> int:
        return len(self._pending)

    def raise_for_status(self) -> None:
        """Raise the earliest collected failure, if any."""
        if self.contradiction is not None:
            raise self.contradiction
        if self.basis_error is not None:
            raise self.basis_error
        if self.coverage_problems:
            raise CoverageError(self.coverage_problems)
        if self.error is not None:
            raise self.error

    def missing_rounds(self) -> tuple[int, ...]:
        """Rounds still without an accepted window after the cursor."""
        return tuple(r for r in range(self.cursor, self.span_stop)
                     if r not in self._round_window)

    def require_complete(self) -> None:
        """Raise :class:`CoverageError` if the declared span has round gaps."""
        missing = self.missing_rounds()
        if missing:
            problems = [CoverageProblem(
                'missing_round', round=r,
                detail='no complete accepted window covers this round in the '
                       'declared span') for r in missing]
            self.coverage_problems.extend(problems)
            error = CoverageError(problems)
            self.error = self.error or error
            self._record_issue(error)
            raise error

    def finish(self) -> Progress:
        """Finalize the XML byte stream and confirm the contiguous prefix.

        This does not treat an unreceived tail of the declared span as an
        error: a session may be finished deliberately at a handoff cursor.
        Whole-document verification calls :meth:`require_complete` afterwards.
        """
        if self.finished:
            return self.progress()
        self.finished = True
        # Sessions driven solely through submit_window never received bytes;
        # finalizing a fresh expat parser would report an empty document.
        trailing = self._parser.close() if self._byte_ever_fed else ()
        for window in trailing:
            self._ingest_window(window)
        self._try_confirm()
        self.closed = True
        self._emit_progress()
        return self.progress()

    # Alias used by callers that think in terms of closing the feed.
    close = finish
    eof = finish
    end = finish

    def __enter__(self) -> 'StreamVerifier':
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        if not self.finished:
            self.finish()
        return False

    # -- handoff support used by journal_handoff ---------------------------
    def recent_confirmed_events(self, rounds: int) -> tuple[Event, ...]:
        """Most recent ``rounds`` confirmed events in station/round order."""
        first = max(self.span_first, self.cursor - rounds)
        picked: list[Event] = []
        for round_index in range(first, self.cursor):
            for station in self.stations:
                event = self._confirmed_events.get(Label(station, round_index))
                if event is None:
                    raise StreamJournalError(
                        f'cannot attach round {round_index}: confirmed event missing')
                picked.append(event)
        return tuple(picked)


# Alternative class names for callers that prefer the feature vocabulary.
StreamingVerifier = StreamVerifier
JournalStream = StreamVerifier
StreamJournal = StreamVerifier
JournalStreamVerifier = StreamVerifier


def _iter_source_chunks(source: Any, chunk_size: int) -> Iterable[bytes]:
    if isinstance(source, (bytes, bytearray, memoryview)):
        data = bytes(source)
        if chunk_size and chunk_size > 0:
            for start in range(0, len(data), chunk_size):
                yield data[start:start + chunk_size]
        else:
            yield data
        return
    read = getattr(source, 'read', None)
    if read is None:
        raise TypeError('source must be bytes or a binary file-like object')
    size = chunk_size if chunk_size and chunk_size > 0 else 1 << 20
    while True:
        chunk = read(size)
        if not chunk:
            break
        if isinstance(chunk, str):
            chunk = chunk.encode('utf-8')
        yield chunk


def verify_stream(network: Network, source: bytes | Any,
                  releases: Mapping[str, Release] | None = None,
                  *,
                  rounds: int | None = None,
                  span: tuple[int, int] | None = None,
                  batch_id: str | None = None,
                  chunk_size: int = 4096,
                  on_confirm: ConfirmListener | None = None,
                  on_progress: ProgressListener | None = None,
                  max_events: int = 100000) -> StreamResult:
    """Feed a complete journal through the streaming session and verify it.

    This is the streaming counterpart of :func:`tokentempo.journal_check.inspect_journal`:
    chunks are parsed incrementally (so arbitrary byte/UTF-8 splits are
    accepted), windows may be ordered arbitrarily, and confirmed contiguous
    windows are available on the returned result.  Raises one of the typed
    :class:`StreamJournalError` subclasses for the first classified failure.
    """
    session = StreamVerifier(
        network, releases, rounds=rounds, span=span, batch_id=batch_id,
        on_confirmed=on_confirm, on_progress=on_progress, max_events=max_events)
    for chunk in _iter_source_chunks(source, chunk_size):
        session.feed(chunk)
    session.finish()
    session.raise_for_status()
    session.require_complete()
    return StreamResult(session=session, windows=session.confirmed_windows,
                        progress=session.progress(),
                        peak_pending_events=session.peak_pending_events)


# Functional aliases.
stream_verify = verify_stream
check_stream = verify_stream
inspect_stream = verify_stream
verify_journal_stream = verify_stream
run_stream = verify_stream


def stream_verifier(network: Network, releases: Mapping[str, Release] | None = None,
                    **kwargs: Any) -> StreamVerifier:
    """Construct a :class:`StreamVerifier` (functional constructor alias)."""
    return StreamVerifier(network, releases, **kwargs)


# Additional vocabulary aliases for callers and alternative test entry points.
stream_journal = verify_stream
check_journal_stream = verify_stream
stream_check_journal = verify_stream

StreamingJournalChecker = StreamVerifier
JournalStreamChecker = StreamVerifier
StreamChecker = StreamVerifier
StreamingJournal = StreamVerifier

JournalTruncated = TruncatedJournal
JournalTruncation = TruncatedJournal
MalformedJournal = JournalFormatError
JournalFormat = JournalFormatError
CoverageViolation = CoverageError
CoverageFailure = CoverageError
ReplayContradiction = ContentContradiction
ContradictionFailure = ContentContradiction
MissingCausalBasis = MissingBasis
MissingBasisError = MissingBasis
TakeoverRejected = HandoffRejected
HandoffError = HandoffRejected



