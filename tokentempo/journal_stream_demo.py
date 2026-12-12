"""Command line for incremental journal verification and handoff walkthrough.

Examples
--------
Verify a journal while feeding it in small chunks (records are printed as
soon as contiguous windows confirm)::

    python3 -m tokentempo.journal_stream_demo verify \\
        --case pipeline --rounds 12 --chunk 64 < /tmp/tempo.xml

Stress arbitrary byte splits one byte at a time::

    python3 -m tokentempo.journal_stream_demo verify \\
        --case pipeline --rounds 12 --byte < /tmp/tempo.xml

Exercise the full batch/archive/takeover flow::

    python3 -m tokentempo.journal_stream_demo handoff-demo \\
        --case pipeline --rounds 12 --window 4 --handoff-rounds 8
"""
from __future__ import annotations

import argparse
import io
import json
import sys
from fractions import Fraction
from xml.etree import ElementTree as ET

from .benchmark_cases import CASES
from .event import Cause
from .journal_export import _fire, as_record, write_journal
from .journal_handoff import (
    ArchivePrefix, HandoffRegistry, build_handoff, takeover,
)
from .journal_stream import (
    ContentContradiction,
    CoverageError,
    HandoffRejected,
    JournalFormatError,
    MissingBasis,
    StreamJournalError,
    StreamVerifier,
    TruncatedJournal,
    verify_stream,
)
from .release import Release
from .replay import replay

# Distinct process exit codes for the five document failure classes plus
# handoff rejection.  Success is 0; usage/runtime errors are 1/2.
EXIT_OK = 0
EXIT_FORMAT = 2
EXIT_TRUNCATED = 3
EXIT_COVERAGE = 4
EXIT_CONTRADICTION = 5
EXIT_MISSING_BASIS = 6
EXIT_HANDOFF = 7

_EXIT_BY_CODE = {
    'format': EXIT_FORMAT,
    'truncated': EXIT_TRUNCATED,
    'coverage': EXIT_COVERAGE,
    'contradiction': EXIT_CONTRADICTION,
    'missing_basis': EXIT_MISSING_BASIS,
    'handoff_rejected': EXIT_HANDOFF,
}


def _emit_record(window, stream) -> None:
    stream.write(json.dumps(as_record(window), ensure_ascii=False) + '\n')
    stream.flush()


def run_verify(args: argparse.Namespace) -> int:
    network, releases = CASES[args.case]()
    out = sys.stdout
    progress_lines = []

    def on_confirm(window):
        _emit_record(window, out)

    def on_progress(snapshot):
        if args.progress:
            progress_lines.append(snapshot.to_dict())

    try:
        if args.byte:
            session = StreamVerifier(
                network, releases, rounds=args.rounds, batch_id=args.batch_id,
                on_confirmed=on_confirm, on_progress=on_progress)
            data = sys.stdin.buffer.read()
            for index in range(len(data)):
                session.feed(data[index:index + 1])
            session.finish()
            session.raise_for_status()
            session.require_complete()
            result_windows = session.confirmed_windows
            progress = session.progress()
            peak = session.peak_pending_events
        else:
            source = sys.stdin.buffer
            result = verify_stream(
                network, source, releases, rounds=args.rounds,
                batch_id=args.batch_id, chunk_size=args.chunk,
                on_confirm=on_confirm, on_progress=on_progress)
            result_windows = result.windows
            progress = result.progress
            peak = result.peak_pending_events
    except StreamJournalError as exc:
        code = getattr(exc, 'code', 'stream_error')
        sys.stderr.write(f'{code}: {exc.message}\n')
        if args.progress:
            sys.stderr.write(json.dumps({'error': exc.to_report()}, ensure_ascii=False) + '\n')
        return _EXIT_BY_CODE.get(code, 1)
    except (ValueError, TypeError) as exc:
        sys.stderr.write(f'usage/config: {exc}\n')
        return 2

    if args.progress:
        sys.stderr.write(json.dumps(progress.to_dict(), ensure_ascii=False) + '\n')
    sys.stderr.write(
        f'ok: batch={progress.batch_id} confirmed_windows={len(result_windows)} '
        f'cursor={progress.cursor}/{progress.span_stop} '
        f'peak_pending={peak}/{progress.capacity}\n')
    return EXIT_OK


def _build_suffix_document(windows, first_round: int) -> bytes:
    root = ET.Element('replay')
    for window in windows:
        if window.first >= first_round:
            node = ET.SubElement(root, 'window',
                                 {'first': str(window.first), 'stop': str(window.stop)})
            for event in window.events:
                _fire(event, node)
    return ET.tostring(root, encoding='utf-8')


def run_handoff_demo(args: argparse.Namespace) -> int:
    network, releases = CASES[args.case]()
    rounds = args.rounds
    width = args.window
    handoff_rounds = args.handoff_rounds
    if handoff_rounds % width:
        # Align the archive to whole writer windows when possible; otherwise
        # the stream session still supports arbitrary window ranges.
        pass

    history = replay(network, rounds, releases)
    full_buf = io.BytesIO()
    write_journal(history, full_buf, rounds_per_window=width)
    full_bytes = full_buf.getvalue()
    from .journal_stream import parse_journal_bytes
    all_windows = parse_journal_bytes(full_bytes)

    prefix_history = replay(network, handoff_rounds, releases)
    prefix_buf = io.BytesIO()
    write_journal(prefix_history, prefix_buf, rounds_per_window=width)
    prefix_bytes = prefix_buf.getvalue()
    archive = ArchivePrefix.from_bytes('archive-prefix-001', prefix_bytes)

    registry = HandoffRegistry()
    session_a = StreamVerifier(network, releases, rounds=rounds,
                               batch_id=args.batch_id or 'demo-batch')
    if args.byte:
        for i in range(len(prefix_bytes)):
            session_a.feed(prefix_bytes[i:i + 1])
    else:
        session_a.feed(prefix_bytes)
    session_a.finish()
    session_a.raise_for_status()

    bundle = build_handoff(session_a, archive=archive, registry=registry)

    bad = args.bad
    takeover_releases = releases
    bad_archive = archive
    if bad == 'batch':
        altered = dict(releases)
        first_station = network.stations[0]
        altered[first_station] = Release(cadence=Fraction(1, 99))
        takeover_releases = altered
    elif bad == 'archive-id':
        bad_archive = ArchivePrefix.from_bytes('archive-wrong-id', prefix_bytes)
    elif bad == 'archive-coverage':
        short = replay(network, max(1, handoff_rounds - width), releases)
        short_buf = io.BytesIO()
        write_journal(short, short_buf, rounds_per_window=width)
        bad_archive = ArchivePrefix.from_bytes('archive-prefix-001',
                                               short_buf.getvalue())

    try:
        session_b = takeover(bundle, network, takeover_releases,
                             archive=bad_archive, registry=registry)
    except HandoffRejected as exc:
        report = {'rejected': True, 'reason': exc.reason, 'message': exc.message,
                  'original_batch_still_valid':
                      [w.first for w in session_a.confirmed_windows]}
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return EXIT_HANDOFF

    suffix_bytes = _build_suffix_document(all_windows, handoff_rounds)
    if args.byte:
        for i in range(len(suffix_bytes)):
            session_b.feed(suffix_bytes[i:i + 1])
    else:
        session_b.feed(suffix_bytes)
    session_b.finish()
    session_b.raise_for_status()
    session_b.require_complete()

    report = {
        'rejected': False,
        'batch_id': bundle.batch_id,
        'cursor': session_b.cursor,
        'span': [session_b.span_first, session_b.span_stop],
        'lookback_cap': session_b.token_lookback,
        'attached_rounds': [w.stop - w.first for w in bundle.recent],
        'archive': {'id': archive.archive_id, 'coverage': archive.coverage_tuple(),
                    'digest': archive.digest},
        'first_end_confirmed_windows': [w.first for w in session_a.confirmed_windows],
        'takeover_end_confirmed_windows': [w.first for w in session_b.confirmed_windows],
        'peak_pending_first_end': session_a.peak_pending_events,
        'peak_pending_takeover_end': session_b.peak_pending_events,
        'capacity': session_b.capacity,
        'first_end_still_valid': [w.first for w in session_a.confirmed_windows],
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return EXIT_OK


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog='python3 -m tokentempo.journal_stream_demo',
        description='Streaming XML replay-window verification with batch handoff.')
    sub = parser.add_subparsers(dest='command', required=True)

    verify = sub.add_parser('verify', help='stream-verify a journal from stdin')
    verify.add_argument('--case', choices=sorted(CASES), default='pipeline')
    verify.add_argument('--rounds', type=int, default=12)
    verify.add_argument('--chunk', type=int, default=4096,
                        help='feed chunk size in bytes (default 4096)')
    verify.add_argument('--byte', action='store_true',
                        help='feed one byte at a time (arbitrary split stress)')
    verify.add_argument('--batch-id', default=None)
    verify.add_argument('--progress', action='store_true',
                        help='write a final progress JSON snapshot to stderr')
    verify.set_defaults(func=run_verify)

    handoff = sub.add_parser('handoff-demo', help='run the full handoff scenario')
    handoff.add_argument('--case', choices=sorted(CASES), default='pipeline')
    handoff.add_argument('--rounds', type=int, default=12)
    handoff.add_argument('--window', type=int, default=4)
    handoff.add_argument('--handoff-rounds', type=int, default=8)
    handoff.add_argument('--byte', action='store_true')
    handoff.add_argument('--batch-id', default=None)
    handoff.add_argument('--bad', choices=('none', 'batch', 'archive-id',
                                            'archive-coverage'), default='none')
    handoff.set_defaults(func=run_handoff_demo)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == '__main__':
    raise SystemExit(main())
