"""Behavioral tests for the streaming journal verification and handoff layer.

Run with:  python3 -m unittest discover -s tests -v
"""
from __future__ import annotations

import dataclasses
import io
import os
import sys
import tempfile
import unittest
from fractions import Fraction
from xml.etree import ElementTree as ET

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tokentempo import Channel, Network, Release, replay  # noqa: E402
from tokentempo.event import Cause, Event, Label  # noqa: E402
from tokentempo.journal_check import inspect_journal  # noqa: E402
from tokentempo.journal_export import _fire, write_journal  # noqa: E402
from tokentempo.journal_handoff import (  # noqa: E402
    ArchivePrefix, HandoffRegistry, build_handoff, decode_handoff,
    encode_handoff, takeover,
)
from tokentempo.journal_stream import (  # noqa: E402
    ContentContradiction, CoverageError, HandoffRejected, JournalFormatError,
    MissingBasis, StreamVerifier, TruncatedJournal, Window,
    parse_journal_bytes, verify_stream, window_from_mapping, window_to_mapping,
)
from tokentempo.benchmark_cases import pipeline  # noqa: E402


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

def tie_network():
    """Acyclic zero-delay chain with parallel tied arcs and a token-3 credit."""
    stations = ('s0', 's1', 's2')
    channels = (
        Channel('a', 's0', 's1', Fraction(2), 0),
        Channel('b', 's0', 's1', Fraction(2), 0),
        Channel('c', 's1', 's2', Fraction(1), 0),
        Channel('fb', 's2', 's0', Fraction(1, 2), 3),
    )
    releases = {'s0': Release(cadence=1), 's1': Release(cadence=3)}
    return Network(stations, channels), releases


def utf8_network():
    stations = ('进站', '编码', '发布')
    channels = (
        Channel('入线', '进站', '编码', Fraction(1, 2), 0),
        Channel('出线', '编码', '发布', 1, 0),
        Channel('回执', '发布', '进站', Fraction(1, 3), 2),
    )
    releases = {'进站': Release(cadence=Fraction(2, 3))}
    return Network(stations, channels), releases


def journal_bytes(network, releases, rounds, width, *, case_history=None):
    history = case_history or replay(network, rounds, releases)
    buf = io.BytesIO()
    write_journal(history, buf, rounds_per_window=width)
    return buf.getvalue()


def rebuild_document(windows, root_tag='replay'):
    root = ET.Element(root_tag)
    for window in windows:
        node = ET.SubElement(root, 'window',
                             {'first': str(window.first), 'stop': str(window.stop)})
        for event in window.events:
            _fire(event, node)
    return ET.tostring(root, encoding='utf-8')


def cut_chunks(data, sizes):
    pos = 0
    for size in sizes:
        yield data[pos:pos + size]
        pos += size
    if pos < len(data):
        yield data[pos:]


# ---------------------------------------------------------------------------
# Byte transport: arbitrary splits including UTF-8
# ---------------------------------------------------------------------------

class TestByteSplitting(unittest.TestCase):
    def test_byte_at_a_time_matches_offline_pipeline(self):
        net, rel = pipeline()
        data = journal_bytes(net, rel, 12, 4)
        expected = inspect_journal(net, io.BytesIO(data), rel)
        result = verify_stream(net, data, rel, rounds=12, chunk_size=1)
        self.assertEqual([w.events for w in result.windows],
                         [w.events for w in expected])
        self.assertEqual(result.progress.status, 'complete')
        self.assertEqual(result.progress.pending_events, 0)

    def test_every_small_chunk_size_and_utf8(self):
        net, rel = utf8_network()
        data = journal_bytes(net, rel, 6, 2)
        expected = replay(net, 6, rel)
        for chunk in (1, 2, 3, 5, 11, 64):
            result = verify_stream(net, data, rel, rounds=6, chunk_size=chunk)
            got = {e.label: e for w in result.windows for e in w.events}
            for label, event in expected.by_label.items():
                self.assertEqual(got[label], event, f'chunk={chunk} label={label}')
        # The multibyte station names actually occur in the bytes.
        self.assertIn('编码'.encode('utf-8'), data)

    def test_split_inside_every_utf8_sequence_region(self):
        net, rel = utf8_network()
        data = journal_bytes(net, rel, 4, 2)
        # Feed with a cut at every byte position around the first CJK run.
        marker = '进站'.encode('utf-8')
        at = data.find(marker)
        self.assertGreater(at, 0)
        for cut in range(at, at + len(marker)):
            session = StreamVerifier(net, rel, rounds=4)
            session.feed(data[:cut])
            session.feed(data[cut:])
            session.finish()
            session.raise_for_status()
            session.require_complete()
            self.assertEqual(len(session.confirmed_windows), 2, f'cut={cut}')

    def test_file_like_source_and_confirm_callback_order(self):
        net, rel = tie_network()
        data = journal_bytes(net, rel, 4, 2)
        seen = []
        result = verify_stream(net, io.BytesIO(data), rel, rounds=4,
                               chunk_size=37, on_confirm=lambda w: seen.append((w.first, w.stop)))
        self.assertEqual(seen, [(0, 2), (2, 4)])
        self.assertEqual([(w.first, w.stop) for w in result.windows], seen)


# ---------------------------------------------------------------------------
# Out-of-order windows and contiguous round delivery
# ---------------------------------------------------------------------------

class TestOutOfOrder(unittest.TestCase):
    def test_reversed_window_objects_deliver_contiguous_prefix(self):
        net, rel = pipeline()
        data = journal_bytes(net, rel, 12, 4)
        windows = parse_journal_bytes(data)
        by_range = {(w.first, w.stop): w for w in windows}
        session = StreamVerifier(net, rel, rounds=12, batch_id='ooo')
        outcomes = []
        for key in ((8, 12), (4, 8), (0, 4)):
            outcome = session.submit_window(by_range[key])
            outcomes.append((key[0], outcome.status, len(outcome.confirmed)))
        self.assertEqual([o[1] for o in outcomes],
                         ['accepted', 'accepted', 'confirmed'])
        self.assertEqual([o[2] for o in outcomes], [0, 0, 3])
        self.assertEqual([w.first for w in session.confirmed_windows], [0, 4, 8])
        self.assertEqual(session.cursor, 12)
        # All 288 events were pending at once before the chain released.
        self.assertEqual(session.peak_pending_events, 24 * 12)
        self.assertEqual(session.pending_count, 0)

    def test_reordered_document_blocks_still_deliver_by_round(self):
        net, rel = tie_network()
        data = journal_bytes(net, rel, 4, 2)
        windows = parse_journal_bytes(data)
        reversed_doc = rebuild_document(list(reversed(windows)))
        result = verify_stream(net, reversed_doc, rel, rounds=4, chunk_size=100)
        self.assertEqual([(w.first, w.stop) for w in result.windows],
                         [(0, 2), (2, 4)])

    def test_drain_queue_and_progress_by_round_station(self):
        net, rel = tie_network()
        windows = parse_journal_bytes(journal_bytes(net, rel, 4, 2))
        session = StreamVerifier(net, rel, rounds=4)
        session.submit_window(windows[1])  # [2,4) first
        self.assertEqual(session.drain_confirmed(), ())
        progress = session.progress()
        self.assertEqual(progress.pending_events, 6)
        row2 = next(r for r in progress.rounds if r.round == 2)
        self.assertEqual(row2.received_stations, ('s0', 's1', 's2'))
        self.assertEqual(row2.pending_events, 3)
        self.assertEqual(row2.status, 'pending')
        session.submit_window(windows[0])  # [0,2) triggers the chain
        drained = session.drain_confirmed()
        self.assertEqual([w.first for w in drained], [0, 2])
        progress = session.progress()
        self.assertEqual(progress.status, 'complete')
        self.assertEqual(progress.confirmed_events, 12)
        self.assertEqual(progress.peak_pending_events, 12)
        # Queue is empty after draining but the history remains published.
        self.assertEqual(session.drain_confirmed(), ())
        self.assertEqual([w.first for w in session.confirmed_windows], [0, 2])

    def test_duplicate_identity_counted_once_and_reported(self):
        net, rel = pipeline()
        windows = parse_journal_bytes(journal_bytes(net, rel, 12, 4))
        future = next(w for w in windows if w.first == 8)
        session = StreamVerifier(net, rel, rounds=12)
        first = session.submit_window(future)
        second = session.submit_window(future)
        self.assertTrue(first.ok)
        self.assertFalse(second.ok)
        self.assertEqual(second.issue.code, 'coverage')
        self.assertTrue(any(p.reason == 'duplicate' for p in second.issue.problems))
        self.assertEqual(session.pending_count, 96)
        self.assertEqual(session.peak_pending_events, 96)
        self.assertEqual(session.rejected_windows, 1)

    def test_rejected_window_can_be_corrected_and_resent(self):
        net, rel = tie_network()
        good = parse_journal_bytes(journal_bytes(net, rel, 2, 1))[0]  # [0,1)
        mapping = window_to_mapping(good)
        mapping['events'] = [e for e in mapping['events'] if e['station'] != 's2']
        broken = window_from_mapping(mapping)
        session = StreamVerifier(net, rel, rounds=2)
        rejected = session.submit_window(broken)
        self.assertEqual(rejected.status, 'rejected')
        self.assertEqual(session.accepted_windows, 0)
        # The gap is still open; the corrected complete window is accepted.
        accepted = session.submit_window(good)
        self.assertEqual(accepted.status, 'confirmed')
        self.assertEqual([w.first for w in session.confirmed_windows], [0])
        # Filling the remaining round completes the span.  The earlier
        # rejection remains in the audit log; recovery is visible through
        # outcomes and the cursor rather than through a terminal exception.
        second = parse_journal_bytes(journal_bytes(net, rel, 2, 1))[1]
        final_outcome = session.submit_window(second)
        self.assertEqual(final_outcome.status, 'confirmed')
        session.finish()
        self.assertEqual(session.cursor, 2)
        self.assertTrue(any(i.kind == 'coverage' for i in session.issues))
        self.assertEqual([w.first for w in session.confirmed_windows], [0, 1])

    def test_public_aliases_and_package_exports(self):
        import tokentempo
        from tokentempo.journal_stream import (
            StreamingVerifier, JournalStream, StreamJournal,
            verify_stream as vs1, stream_verify as vs2, check_stream as vs3,
            inspect_stream as vs4,
        )
        from tokentempo.journal_streaming import (
            StreamVerifier as SV2, takeover as tk2,
        )
        self.assertIs(StreamingVerifier, StreamVerifier)
        self.assertIs(JournalStream, StreamVerifier)
        self.assertIs(StreamJournal, StreamVerifier)
        self.assertIs(vs1, vs2)
        self.assertIs(vs2, vs3)
        self.assertIs(vs3, vs4)
        self.assertIs(SV2, StreamVerifier)
        self.assertTrue(callable(tk2))
        for name in ('StreamVerifier', 'verify_stream', 'CoverageError',
                     'ContentContradiction', 'TruncatedJournal',
                     'JournalFormatError', 'MissingBasis', 'HandoffRejected',
                     'ArchivePrefix', 'HandoffRegistry', 'build_handoff',
                     'takeover'):
            self.assertTrue(hasattr(tokentempo, name), name)


# ---------------------------------------------------------------------------
# The five distinguishable failure classes
# ---------------------------------------------------------------------------

class TestFailureClasses(unittest.TestCase):
    def _session_feed(self, net, rel, data, rounds=4):
        session = StreamVerifier(net, rel, rounds=rounds)
        session.feed(data)
        return session

    def test_truncation_prefixes(self):
        net, rel = utf8_network()
        data = journal_bytes(net, rel, 6, 2)
        cuts = [0, 1, 7, len(data) // 2, len(data) - 30]
        for cut in cuts:
            with self.subTest(cut=cut):
                session = StreamVerifier(net, rel, rounds=6)
                session.feed(data[:cut])
                with self.assertRaises(TruncatedJournal) as ctx:
                    session.finish()
                self.assertEqual(ctx.exception.code, 'truncated')
                self.assertEqual(ctx.exception.category, '文档截断')

    def test_truncated_multibyte_at_eof(self):
        net, rel = utf8_network()
        data = journal_bytes(net, rel, 4, 2)
        marker = '发布'.encode('utf-8')
        at = data.rfind(marker)
        cut = at + 2  # leave a partial 3-byte UTF-8 sequence
        session = StreamVerifier(net, rel, rounds=4)
        session.feed(data[:cut])
        with self.assertRaises(TruncatedJournal):
            session.finish()

    def test_format_errors(self):
        net, rel = tie_network()
        cases = {
            'malformed_xml': b'<replay><window><a></b></window></replay>',
            'wrong_root': b'<journal><window first="0" stop="1"/></journal>',
            'missing_attrs': b'<replay><window></window></replay>',
            'bad_round': b'<replay><window first="x" stop="1"/></replay>',
            'bad_time': ('<replay><window first="0" stop="1">'
                         '<fire station="s0" round="0" time="soon">'
                         '<cause kind="release"/></fire></window></replay>').encode(),
            'unknown_cause': ('<replay><window first="0" stop="1">'
                              '<fire station="s0" round="0" time="0">'
                              '<cause kind="bogus"/></fire></window></replay>').encode(),
            'doctype': b'<!DOCTYPE replay><replay/>',
            'duplicate_attribute': b'<replay><window first="0" first="1" stop="2"/></replay>',
            'unexpected_child': b'<replay><foo/></replay>',
        }
        for name, payload in cases.items():
            with self.subTest(name=name):
                with self.assertRaises(JournalFormatError) as ctx:
                    verify_stream(net, payload, rel, rounds=4, chunk_size=0)
                self.assertEqual(ctx.exception.code, 'format')
                self.assertEqual(ctx.exception.category, '格式错')

    def test_coverage_missing_rounds(self):
        net, rel = pipeline()
        windows = parse_journal_bytes(journal_bytes(net, rel, 12, 4))
        gapped = rebuild_document([w for w in windows if w.first in (0, 8)])
        with self.assertRaises(CoverageError) as ctx:
            verify_stream(net, gapped, rel, rounds=12)
        reasons = [(p.reason, p.round) for p in ctx.exception.problems]
        self.assertIn(('missing_round', 4), reasons)
        self.assertIn(('missing_round', 7), reasons)
        self.assertEqual(ctx.exception.category, '覆盖错')

    def test_coverage_missing_station_fire(self):
        net, rel = tie_network()
        window = parse_journal_bytes(journal_bytes(net, rel, 2, 1))[0]
        from tokentempo.journal_stream import window_to_mapping
        mapping = window_to_mapping(window)
        # Drop the s2 fire entirely.
        mapping['events'] = [e for e in mapping['events']
                             if not (e['station'] == 's2' and e['round'] == 0)]
        broken = window_from_mapping(mapping)
        session = StreamVerifier(net, rel, rounds=2)
        outcome = session.submit_window(broken)
        self.assertEqual(outcome.status, 'rejected')
        self.assertTrue(any(p.reason == 'missing_station' and p.station == 's2'
                            for p in outcome.issue.problems))

    def test_coverage_duplicate_windows_in_document(self):
        net, rel = tie_network()
        window = parse_journal_bytes(journal_bytes(net, rel, 2, 2))[0]
        doc = rebuild_document([window, window])
        with self.assertRaises(CoverageError) as ctx:
            verify_stream(net, doc, rel, rounds=2)
        self.assertTrue(any(p.reason == 'duplicate' for p in ctx.exception.problems))

    def test_coverage_out_of_range_round_and_unknown_station(self):
        net, rel = tie_network()
        session = StreamVerifier(net, rel, rounds=4)
        outcome = session.submit_window(Window(12, 14, ()))
        self.assertEqual(outcome.status, 'rejected')
        self.assertTrue(any(p.reason == 'out_of_range' for p in outcome.issue.problems))

        bad_event = Event(Label('ghost', 0), Fraction(0), (Cause('release'),))
        outcome2 = session.submit_window(Window(0, 1, (bad_event,)))
        self.assertEqual(outcome2.status, 'rejected')
        self.assertTrue(any(p.reason == 'unknown_station' and p.station == 'ghost'
                            for p in outcome2.issue.problems))

    def test_content_contradiction_reports_earliest_and_all_tied_causes(self):
        net, rel = tie_network()
        windows = parse_journal_bytes(journal_bytes(net, rel, 4, 2))
        # Corrupt round-1 s1 (a three-way tie: release + channels a + b).
        target = Label('s1', 1)
        corrupted_events = []
        for w in windows:
            events = []
            for event in w.events:
                if event.label == target:
                    events.append(dataclasses.replace(event, time=Fraction(99)))
                else:
                    events.append(event)
            corrupted_events.append(Window(w.first, w.stop, tuple(events)))
        session = StreamVerifier(net, rel, rounds=4)
        session.submit_window(corrupted_events[0])  # [0,2) contains round 1
        with self.assertRaises(ContentContradiction) as ctx:
            session.raise_for_status()
        report = ctx.exception.report()
        self.assertEqual(report['round'], 1)
        self.assertEqual(report['station'], 's1')
        self.assertEqual(report['expected_time'], '3')
        expected_kinds = {(c['kind'], c.get('channel')) for c in report['expected_causes']}
        self.assertEqual(expected_kinds,
                         {('release', None), ('channel', 'a'), ('channel', 'b')})
        # The full tied predecessor labels are present.
        channel_causes = [c for c in report['expected_causes'] if c['kind'] == 'channel']
        self.assertEqual({(c['channel'], c['station'], c['round']) for c in channel_causes},
                         {('a', 's0', 1), ('b', 's0', 1)})
        self.assertEqual(ctx.exception.category, '内容矛盾')

    def test_content_contradiction_picks_earliest_round_then_station_order(self):
        net, rel = tie_network()
        windows = parse_journal_bytes(journal_bytes(net, rel, 4, 2))
        # Corrupt round 1 at s2 (later station) and round 0 at s0 (earlier).
        bad = {Label('s2', 1): Fraction(123), Label('s0', 0): Fraction(777)}
        rebuilt = []
        for w in windows:
            events = []
            for event in w.events:
                if event.label in bad:
                    events.append(dataclasses.replace(event, time=bad[event.label]))
                else:
                    events.append(event)
            rebuilt.append(Window(w.first, w.stop, tuple(events)))
        session = StreamVerifier(net, rel, rounds=4)
        session.submit_window(rebuilt[0])
        with self.assertRaises(ContentContradiction) as ctx:
            session.raise_for_status()
        self.assertEqual((ctx.exception.round, ctx.exception.station), (0, 's0'))
        self.assertEqual(ctx.exception.expected_time, Fraction(0))

    def test_cause_set_contradiction_lists_expected_ties(self):
        net, rel = tie_network()
        windows = parse_journal_bytes(journal_bytes(net, rel, 4, 2))
        target = Label('s1', 1)
        rebuilt = []
        for w in windows:
            events = []
            for event in w.events:
                if event.label == target:
                    events.append(dataclasses.replace(
                        event, causes=(Cause('release'),)))  # drop tied channels
                else:
                    events.append(event)
            rebuilt.append(Window(w.first, w.stop, tuple(events)))
        session = StreamVerifier(net, rel, rounds=4)
        session.submit_window(rebuilt[0])
        with self.assertRaises(ContentContradiction) as ctx:
            session.raise_for_status()
        self.assertEqual(len(ctx.exception.expected_causes), 3)
        self.assertEqual(len(ctx.exception.actual_causes), 1)

    def test_missing_basis_for_unanchored_span(self):
        net, rel = tie_network()
        history = replay(net, 8, rel)
        events = tuple(history.by_label[Label(s, r)]
                       for r in range(4, 8) for s in net.stations)
        unanchored = Window(4, 8, events)
        session = StreamVerifier(net, rel, span=(4, 8))
        outcome = session.submit_window(unanchored)
        self.assertEqual(outcome.status, 'accepted')
        with self.assertRaises(MissingBasis) as ctx:
            session.finish()
            session.raise_for_status()
        self.assertEqual(ctx.exception.code, 'missing_basis')
        self.assertEqual(ctx.exception.round, 4)
        self.assertEqual(ctx.exception.category, '缺依据')


class TestHandoff(unittest.TestCase):
    def _pipeline_setup(self, *, rounds=12, width=4, handoff=8):
        net, rel = pipeline()
        full = journal_bytes(net, rel, rounds, width)
        windows = parse_journal_bytes(full)
        prefix = journal_bytes(net, rel, handoff, width)
        archive = ArchivePrefix.from_bytes('archive-prefix-001', prefix)
        registry = HandoffRegistry()
        first = StreamVerifier(net, rel, rounds=rounds, batch_id='batch-handoff')
        first.feed(prefix)
        first.finish()
        first.raise_for_status()
        bundle = build_handoff(first, archive=archive, registry=registry)
        suffix = rebuild_document([w for w in windows if w.first >= handoff])
        return net, rel, windows, archive, registry, first, bundle, suffix

    def test_happy_path_takeover_continues_after_cursor(self):
        net, rel, windows, archive, registry, first, bundle, suffix = self._pipeline_setup()
        self.assertEqual(first.cursor, 8)
        self.assertEqual([w.first for w in first.confirmed_windows], [0, 4])
        self.assertEqual(bundle.cursor, 8)
        self.assertEqual((bundle.archive_first, bundle.archive_stop), (0, 8))
        # Pipeline's maximum channel token stock is 2 -> cap max(1,2)=2.
        self.assertEqual(first.token_lookback, 2)
        self.assertEqual(sum(w.stop - w.first for w in bundle.recent), 2)

        encoded = encode_handoff(bundle)
        decoded = decode_handoff(encoded)
        self.assertEqual(decoded.to_dict(), bundle.to_dict())

        second = takeover(decoded, net, rel, archive=archive, registry=registry)
        self.assertEqual(second.batch_id, 'batch-handoff')
        self.assertEqual(second.start_cursor, 8)
        self.assertEqual(second.generation, 2)
        self.assertEqual(len(second._prefix_labels), 8 * len(net.stations))
        # The successor's progress publishes the archived prefix as confirmed
        # rounds even though it never re-emits those windows.
        progress_b_before = second.progress()
        self.assertEqual(progress_b_before.period_capacity, 4 * len(net.stations))
        prefix_rows = [r for r in progress_b_before.rounds if r.round < 8]
        self.assertTrue(all(r.status == 'confirmed' for r in prefix_rows))
        second.feed(suffix)
        second.finish()
        second.raise_for_status()
        second.require_complete()
        self.assertEqual([w.first for w in second.confirmed_windows], [8])
        self.assertEqual(second.cursor, 12)
        progress_b = second.progress()
        self.assertEqual(progress_b.confirmed_rounds, 4)
        self.assertLessEqual(progress_b.peak_pending_events,
                             progress_b.period_capacity)
        # The first end's confirmations and registry record stay valid.
        self.assertEqual([w.first for w in first.confirmed_windows], [0, 4])
        record = registry.get_batch('batch-handoff')
        self.assertEqual(record.cursor, 8)
        self.assertEqual([w.first for w in record.confirmed_windows], [0, 4])

    def test_archive_can_be_reread_per_window_and_via_reader(self):
        net, rel, windows, archive, registry, first, bundle, suffix = self._pipeline_setup()
        w04 = archive.read_window(0, 4)
        self.assertIsInstance(w04, Window)
        self.assertEqual((w04.first, w04.stop), (0, 4))
        containing = archive.read_window(6)
        self.assertEqual((containing.first, containing.stop), (4, 8))

        def reader(archive_id, first_round, stop_round):
            self.assertEqual(archive_id, 'archive-prefix-001')
            return archive

        second = takeover(bundle, net, rel, archive=reader, registry=registry)
        self.assertEqual(second.cursor, 8)

    def test_attachment_cap_is_enforced(self):
        net, rel = tie_network()
        prefix = journal_bytes(net, rel, 4, 2)
        archive = ArchivePrefix.from_bytes('arch-tie', prefix)
        session = StreamVerifier(net, rel, span=(0, 4), batch_id='tie-batch')
        session.feed(prefix)
        session.finish()
        session.raise_for_status()
        self.assertEqual(session.token_lookback, 3)  # fb has tokens=3
        bundle = build_handoff(session, archive=archive)
        self.assertLessEqual(sum(w.stop - w.first for w in bundle.recent), 3)
        with self.assertRaises(ValueError):
            build_handoff(session, archive=archive, attach_rounds=99)

    def test_wrong_batch_config_rejected_and_old_results_remain(self):
        net, rel, _windows, archive, registry, first, bundle, suffix = self._pipeline_setup()
        altered = dict(rel)
        altered[net.stations[0]] = Release(cadence=Fraction(1, 99))
        with self.assertRaises(HandoffRejected) as ctx:
            takeover(bundle, net, altered, archive=archive, registry=registry)
        self.assertEqual(ctx.exception.reason, 'batch_config_mismatch')
        self.assertEqual([w.first for w in first.confirmed_windows], [0, 4])
        self.assertIsNotNone(registry.get_batch('batch-handoff'))

    def test_wrong_archive_identity_rejected(self):
        net, rel, _windows, archive, registry, first, bundle, suffix = self._pipeline_setup()
        wrong = ArchivePrefix.from_bytes('archive-other', archive.raw)
        with self.assertRaises(HandoffRejected) as ctx:
            takeover(bundle, net, rel, archive=wrong, registry=registry)
        self.assertEqual(ctx.exception.reason, 'archive_identity_mismatch')

    def test_archive_coverage_mismatch_rejected(self):
        net, rel, _windows, archive, registry, first, bundle, suffix = self._pipeline_setup()
        short_bytes = journal_bytes(net, rel, 4, 4)
        short = ArchivePrefix.from_bytes('archive-prefix-001', short_bytes)
        with self.assertRaises(HandoffRejected) as ctx:
            takeover(bundle, net, rel, archive=short, registry=registry)
        self.assertEqual(ctx.exception.reason, 'archive_coverage_mismatch')

    def test_archive_digest_and_registry_record_mismatch_rejected(self):
        net, rel, _windows, archive, registry, first, bundle, suffix = self._pipeline_setup()
        tampered = dataclasses.replace(bundle, archive_digest='sha256:deadbeef')
        # Without a shared registry the archive content digest is checked.
        with self.assertRaises(HandoffRejected) as ctx:
            takeover(tampered, net, rel, archive=archive)
        self.assertEqual(ctx.exception.reason, 'archive_digest_mismatch')
        # With the issuing registry present, the bundle must match the record.
        with self.assertRaises(HandoffRejected) as ctx:
            takeover(tampered, net, rel, archive=archive, registry=registry)
        self.assertEqual(ctx.exception.reason, 'batch_record_mismatch')

        forged_cursor = dataclasses.replace(bundle, cursor=4)
        with self.assertRaises(HandoffRejected) as ctx:
            takeover(forged_cursor, net, rel, archive=archive, registry=registry)
        self.assertEqual(ctx.exception.reason, 'batch_record_mismatch')
        # The original confirmed record and first end remain valid.
        self.assertEqual(registry.get_batch(bundle.batch_id).cursor, 8)
        self.assertEqual([w.first for w in first.confirmed_windows], [0, 4])

    def test_old_window_is_not_redelivered_by_takeover_end(self):
        net, rel, windows, archive, registry, first, bundle, suffix = self._pipeline_setup()
        second = takeover(bundle, net, rel, archive=archive, registry=registry)
        old = next(w for w in windows if w.first == 0)
        outcome = second.submit_window(old)
        self.assertEqual(outcome.status, 'rejected')
        self.assertEqual(outcome.issue.code, 'coverage')
        self.assertEqual(outcome.issue.problems[0].reason, 'before_cursor')
        self.assertEqual(second.confirmed_windows, ())

    def test_unconfirmed_half_window_is_not_trusted(self):
        net, rel = pipeline()
        rounds, width, handoff = 12, 4, 8
        full = journal_bytes(net, rel, rounds, width)
        windows = parse_journal_bytes(full)
        # Deterministic cut: end of the [4,8) window plus 400 bytes inside the
        # not-yet-complete [8,12) window.
        end_48 = full.find(b'</window>', full.find(b'first="4"')) + len(b'</window>')
        cut = end_48 + 400
        partial_stream = full[:cut]
        archive_bytes = journal_bytes(net, rel, handoff, width)
        archive = ArchivePrefix.from_bytes('archive-prefix-001', archive_bytes)
        registry = HandoffRegistry()
        first = StreamVerifier(net, rel, rounds=rounds, batch_id='batch-half')
        for chunk in cut_chunks(partial_stream, [1000, 1000, 1000, 1000, 1000, 1000]):
            first.feed(chunk)
        # Deliberately do NOT finish/close: the tail window is still in flight.
        self.assertEqual(first.cursor, 8)
        self.assertNotIn(8, first._round_window)
        bundle = build_handoff(first, archive=archive, registry=registry)
        second = takeover(bundle, net, rel, archive=archive, registry=registry)
        suffix = rebuild_document([w for w in windows if w.first >= handoff])
        second.feed(suffix)
        second.finish()
        second.raise_for_status()
        second.require_complete()
        self.assertEqual([w.first for w in second.confirmed_windows], [8])

    def test_handoff_json_is_utf8_safe(self):
        net, rel = utf8_network()
        data = journal_bytes(net, rel, 4, 2)
        archive = ArchivePrefix.from_bytes('arch-中文', data)
        session = StreamVerifier(net, rel, rounds=4, batch_id='批次-1')
        session.feed(data)
        session.finish()
        session.raise_for_status()
        session.require_complete()
        bundle = build_handoff(session, archive=archive)
        text = encode_handoff(bundle)
        self.assertIn('批次-1', text)
        again = decode_handoff(text)
        self.assertEqual(again.batch_id, '批次-1')
        self.assertEqual(again.archive_id, 'arch-中文')


# ---------------------------------------------------------------------------
# Peak accounting / capacity and whole-file regression
# ---------------------------------------------------------------------------

class TestProgressAndRegression(unittest.TestCase):
    def test_peak_capacity_is_station_count_times_span_rounds(self):
        net, rel = tie_network()  # 3 stations, span 8 rounds -> cap 24
        session = StreamVerifier(net, rel, rounds=8)
        windows = parse_journal_bytes(journal_bytes(net, rel, 8, 8))
        self.assertEqual(len(windows), 1)
        session.submit_window(windows[0])  # one window, all 24 events, confirms
        progress = session.progress()
        self.assertEqual(progress.capacity, 24)
        self.assertEqual(progress.peak_pending_events, 24)
        self.assertLessEqual(progress.peak_pending_events, progress.capacity)

    def test_each_end_has_independent_peak_after_takeover(self):
        setup = TestHandoff()._pipeline_setup()
        net, rel, windows, archive, registry, first, bundle, suffix = setup
        second = takeover(bundle, net, rel, archive=archive, registry=registry)
        second.feed(suffix)
        second.finish()
        second.raise_for_status()
        self.assertEqual(first.peak_pending_events, 96)   # one 4-round window
        self.assertEqual(second.peak_pending_events, 96)
        self.assertEqual(second.progress().capacity, 288)
        self.assertEqual(second.progress().period_capacity, 96)

    def test_legacy_whole_file_inspector_still_works(self):
        net, rel = pipeline()
        data = journal_bytes(net, rel, 12, 4)
        windows = inspect_journal(net, io.BytesIO(data), rel)
        self.assertEqual([(w.first, w.stop) for w in windows], [(0, 4), (4, 8), (8, 12)])

    def test_cli_verify_exit_codes(self):
        import subprocess
        net, rel = pipeline()
        good = journal_bytes(net, rel, 8, 4)
        proc = subprocess.run(
            [sys.executable, '-m', 'tokentempo.journal_stream_demo', 'verify',
             '--case', 'pipeline', '--rounds', '8', '--chunk', '37'],
            input=good, capture_output=True, cwd='/workspace')
        self.assertEqual(proc.returncode, 0, proc.stderr.decode())
        lines = [json_loads(line) for line in proc.stdout.decode().splitlines() if line]
        self.assertEqual(len(lines), 2)
        self.assertEqual([rec['first'] for rec in lines], [0, 4])

        bad = good[: len(good) // 2]
        proc = subprocess.run(
            [sys.executable, '-m', 'tokentempo.journal_stream_demo', 'verify',
             '--case', 'pipeline', '--rounds', '8'],
            input=bad, capture_output=True, cwd='/workspace')
        self.assertEqual(proc.returncode, 3)  # truncated
        self.assertIn(b'truncated', proc.stderr)

        contradiction_doc = self._mutate_time_doc(good)
        proc = subprocess.run(
            [sys.executable, '-m', 'tokentempo.journal_stream_demo', 'verify',
             '--case', 'pipeline', '--rounds', '8'],
            input=contradiction_doc, capture_output=True, cwd='/workspace')
        self.assertEqual(proc.returncode, 5)  # content contradiction

    @staticmethod
    def _mutate_time_doc(data):
        windows = parse_journal_bytes(data)
        w0 = windows[0]
        events = list(w0.events)
        events[0] = dataclasses.replace(events[0], time=Fraction(999))
        bad = Window(w0.first, w0.stop, tuple(events))
        return rebuild_document([bad, *windows[1:]])

    def test_cli_handoff_demo_and_rejection(self):
        import subprocess
        env = dict(os.environ, PYTHONPATH='/workspace')
        proc = subprocess.run(
            [sys.executable, '-m', 'tokentempo.journal_stream_demo', 'handoff-demo',
             '--case', 'pipeline', '--rounds', '12', '--window', '4',
             '--handoff-rounds', '8'],
            capture_output=True, cwd='/workspace', env=env)
        self.assertEqual(proc.returncode, 0, proc.stderr.decode())
        report = json_loads(proc.stdout.decode())
        self.assertFalse(report['rejected'])
        self.assertEqual(report['first_end_confirmed_windows'], [0, 4])
        self.assertEqual(report['takeover_end_confirmed_windows'], [8])

        proc = subprocess.run(
            [sys.executable, '-m', 'tokentempo.journal_stream_demo', 'handoff-demo',
             '--case', 'pipeline', '--rounds', '12', '--window', '4',
             '--handoff-rounds', '8', '--bad', 'batch'],
            capture_output=True, cwd='/workspace', env=env)
        self.assertEqual(proc.returncode, 7)
        report = json_loads(proc.stdout.decode())
        self.assertTrue(report['rejected'])
        self.assertEqual(report['reason'], 'batch_config_mismatch')


def json_loads(text):
    import json
    return json.loads(text)


if __name__ == '__main__':
    unittest.main(verbosity=2)
