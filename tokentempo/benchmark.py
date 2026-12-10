"""Measure the public replay and inventory workflow on reproducible inputs."""
import argparse
import cProfile
from hashlib import sha256
import json
import platform
import pstats
from statistics import median
import sys
from time import perf_counter_ns

from .benchmark_cases import CASES
from .buffers import inventory
from .replay import replay
from .replay_audit import check


def _workflow(network, rounds, releases):
    start = perf_counter_ns()
    history = replay(network, rounds, releases)
    replayed = perf_counter_ns()
    reports = inventory(network, history)
    finished = perf_counter_ns()
    return history, reports, {
        'total': finished - start,
        'replay': replayed - start,
        'inventory': finished - replayed,
    }


def _signature(history, reports):
    digest = sha256()

    def record(*fields):
        digest.update(repr(fields).encode('utf-8') + b'\n')

    record('rounds', history.rounds)
    for event in history.events:
        record('event', event.label.station, event.label.index, str(event.time))
        for cause in event.causes:
            before = cause.predecessor
            predecessor = None if before is None else (before.station, before.index)
            record('cause', cause.kind, cause.channel, predecessor)
    for key, report in sorted(reports.items()):
        record('channel', key, report['peak'], report['remaining'])
        for timestamp, level in report['timeline']:
            record('inventory', str(timestamp), level)
    return digest.hexdigest()


def measure(case, rounds, repeats):
    if type(repeats) is not int or repeats < 1:
        raise ValueError('expected at least one timed repeat')
    network, releases = CASES[case]()
    history, reports, _ = _workflow(network, rounds, releases)
    check(network, history, releases, reports)
    signature = _signature(history, reports)
    event_count = len(history.events)
    timeline_points = sum(len(report['timeline']) for report in reports.values())
    del history, reports

    samples = []
    for _ in range(repeats - 1):
        history, reports, elapsed = _workflow(network, rounds, releases)
        samples.append(elapsed)
        del history, reports
    history, reports, elapsed = _workflow(network, rounds, releases)
    samples.append(elapsed)
    check(network, history, releases, reports)
    if _signature(history, reports) != signature:
        raise ValueError('benchmark output changed between observations')

    return {
        'case': case,
        'rounds': rounds,
        'stations': len(network.stations),
        'channels': len(network.channels),
        'events': event_count,
        'inventory_points': timeline_points,
        'sha256': signature,
        'python': platform.python_version(),
        'implementation': platform.python_implementation(),
        'platform': platform.platform(),
        'samples_ns': samples,
        'median_ns': {phase: median(sample[phase] for sample in samples) for phase in samples[0]},
    }


def measure_peak_rss(case, rounds):
    """Read the process high-water mark before verification and reporting."""
    if sys.platform not in {'darwin', 'linux'}:
        raise RuntimeError('peak RSS is supported on macOS and Linux')
    import resource

    multiplier = 1 if sys.platform == 'darwin' else 1024
    network, releases = CASES[case]()
    before = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * multiplier
    history, reports, _ = _workflow(network, rounds, releases)
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * multiplier
    check(network, history, releases, reports)
    return {
        'case': case,
        'rounds': rounds,
        'events': len(history.events),
        'peak_rss_bytes': peak,
        'setup_peak_rss_bytes': before,
        'sha256': _signature(history, reports),
        'python': platform.python_version(),
        'platform': platform.platform(),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('case', choices=CASES)
    parser.add_argument('--rounds', type=int, default=120)
    parser.add_argument('--repeats', type=int, help='number of timing samples (default: 5)')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--profile', action='store_true', help='print a separate workflow profile to stderr')
    mode.add_argument('--memory', action='store_true', help='report peak RSS from one fresh Linux or macOS process')
    args = parser.parse_args()
    if args.memory:
        if args.repeats is not None or sys.platform not in {'darwin', 'linux'}:
            parser.error('--memory needs macOS or Linux and measures a single run')
        print(json.dumps(measure_peak_rss(args.case, args.rounds)))
        return
    repeats = 5 if args.repeats is None else args.repeats
    report = measure(args.case, args.rounds, repeats)
    print(json.dumps(report))
    if args.profile:
        network, releases = CASES[args.case]()
        profiler = cProfile.Profile()
        profiler.runcall(_workflow, network, args.rounds, releases)
        pstats.Stats(profiler, stream=sys.stderr).strip_dirs().sort_stats('cumulative').print_stats(20)


if __name__ == '__main__':
    main()
