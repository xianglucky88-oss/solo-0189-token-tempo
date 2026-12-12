"""Produce or verify a replay journal with a reproducible timed-event graph."""
import argparse
import json
import sys

from .benchmark_cases import CASES
from .journal_check import inspect_journal
from .journal_export import as_record, write_journal
from .journal_xml import JournalContent, JournalSyntax
from .replay import replay


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('case', choices=CASES)
    modes = parser.add_subparsers(dest='command', required=True)
    write = modes.add_parser('write')
    write.add_argument('--rounds', type=int, default=12)
    write.add_argument('--window', type=int, default=4)
    modes.add_parser('verify')

    stream = modes.add_parser('stream',
                              help='stream-verify stdin, confirming contiguous windows early')
    stream.add_argument('--rounds', type=int, default=12)
    stream.add_argument('--chunk', type=int, default=4096)
    stream.add_argument('--byte', action='store_true')
    stream.add_argument('--batch-id', default=None)
    stream.add_argument('--progress', action='store_true')

    handoff = modes.add_parser('handoff',
                               help='run the batch/archive/takeover walkthrough')
    handoff.add_argument('--rounds', type=int, default=12)
    handoff.add_argument('--window', type=int, default=4)
    handoff.add_argument('--handoff-rounds', type=int, default=8)
    handoff.add_argument('--byte', action='store_true')
    handoff.add_argument('--batch-id', default=None)
    handoff.add_argument('--bad', choices=('none', 'batch', 'archive-id',
                                           'archive-coverage'), default='none')

    args = parser.parse_args()
    network, releases = CASES[args.case]()

    if args.command == 'stream':
        from .journal_stream_demo import run_verify
        stream_args = argparse.Namespace(
            case=args.case, rounds=args.rounds, chunk=args.chunk, byte=args.byte,
            batch_id=args.batch_id, progress=args.progress)
        raise SystemExit(run_verify(stream_args))

    if args.command == 'handoff':
        from .journal_stream_demo import run_handoff_demo
        handoff_args = argparse.Namespace(
            case=args.case, rounds=args.rounds, window=args.window,
            handoff_rounds=args.handoff_rounds, byte=args.byte,
            batch_id=args.batch_id, bad=args.bad)
        raise SystemExit(run_handoff_demo(handoff_args))

    try:
        if args.command == 'write':
            history = replay(network, args.rounds, releases)
            write_journal(history, sys.stdout.buffer, rounds_per_window=args.window)
        else:
            windows = inspect_journal(network, sys.stdin.buffer, releases)
            for window in windows:
                print(json.dumps(as_record(window), ensure_ascii=False))
    except JournalSyntax as exc:
        parser.exit(2, f'syntax: {exc}\n')
    except JournalContent as exc:
        parser.exit(3, f'content: {exc}\n')
    except ValueError as exc:
        parser.exit(2, f'{exc}\n')


if __name__ == '__main__':
    main()
