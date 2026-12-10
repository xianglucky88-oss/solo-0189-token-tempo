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
    args = parser.parse_args()
    network, releases = CASES[args.case]()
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
