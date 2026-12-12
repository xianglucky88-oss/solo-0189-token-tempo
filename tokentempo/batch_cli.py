"""Plan and audit calibrated batches over fault domains, offline.

Input JSON (planning) describes the calibrated batch, the candidate paths, the
fault domains and the required whole-batch probability::

    {
      "threshold": "5",
      "samples": [{"key": "s1", "station": "edge-a", "index": 0,
                   "deadline": "7",
                   "components": [{"key": "c1", "lower": "0", "upper": "4",
                                   "value": "3", "paths": ["fast", "slow"]}]}],
      "releases": {"edge-a": {"start": "0", "cadence": "1"}},
      "paths": {"fast": "2", "slow": "6"},
      "domains": [{"key": "uplink", "paths": ["fast", "slow"],
                   "availability": "3/4"}],
      "candidates": ["fast", "slow"],
      "required": "27/80"
    }

The service mode additionally accepts an ``enabled`` list and an ``arrivals``
map of ``[sample, component, path] -> time`` plus a ``published`` list.  The
audit output separates early and late first-moment reports from wrong
categories, missed on-time samples and overdue-undecided samples.
"""
import argparse
from fractions import Fraction
import json
import sys

from .audit import report as audit_report
from .availability import Availability, Domain
from .clock import time
from .delivery import Path, evaluate, probability
from .deployment import Target, minimal
from .release import Release
from .scoring import Batch, Component, Sample
from .service import Publication, serve


def _rational(value):
    if value is None:
        return None
    if isinstance(value, str):
        return Fraction(value)
    return value


def _batch(payload):
    samples = []
    for row in payload['samples']:
        components = tuple(Component(item['key'], _rational(item['lower']),
                                     _rational(item['upper']),
                                     _rational(item.get('value')),
                                     tuple(item.get('paths', ())))
                           for item in row['components'])
        samples.append(Sample(row['key'], row['station'], row['index'], components,
                              _rational(row.get('deadline'))))
    releases = {station: _release(spec) for station, spec in payload.get('releases', {}).items()}
    deadlines = {key: _rational(value) for key, value in payload.get('deadlines', {}).items()}
    return Batch(tuple(samples), _rational(payload['threshold']), releases, deadlines)


def _release(spec):
    return Release(_rational(spec.get('start', 0)), _rational(spec.get('cadence', 0)),
                   tuple(_rational(value) for value in spec.get('times', ())))


def _paths(payload):
    return {key: Path(key, _rational(delay)) for key, delay in payload['paths'].items()}


def _availability(payload):
    return Availability(tuple(Domain(row['key'], tuple(row['paths']),
                                     _rational(row['availability']))
                              for row in payload['domains']))


def _arrivals(payload):
    """Accept triple-keyed or nested ``sample -> component -> path`` JSON."""
    table = {}
    for outer, inner in dict(payload).items():
        if isinstance(outer, (list, tuple)):
            sample, component, path = outer
            table[(sample, component, path)] = _rational(inner)
            continue
        for middle, rest in dict(inner).items():
            for path, when in dict(rest).items():
                table[(outer, middle, path)] = _rational(when)
    return table


def _decision(record):
    return {'key': record.key, 'category': record.category,
            'moment': None if record.moment is None else str(record.moment),
            'deadline': str(record.deadline), 'on_time': record.on_time}


def _choice(choice, checks):
    return {
        'reachable': choice.reachable,
        'enabled': list(choice.enabled),
        'achieved': str(choice.achieved),
        'required': str(choice.required),
        'exhaustive': str(choice.exhaustive),
        'size': len(choice.enabled),
        'probed': [[list(subset), str(value)] for subset, value in choice.probed],
        'smaller_checked': [[list(subset), str(value)] for subset, value in checks],
        'smaller_all_below': all(value < choice.required for _, value in checks) if checks else
                             choice.smaller_all_below(),
    }


def plan_document(payload):
    batch, table, domains = _batch(payload), _paths(payload), _availability(payload)
    candidates = payload.get('candidates')
    choice, checks = minimal(batch, table, domains, Target(_rational(payload['required'])),
                             candidates)
    document = {'plan': _choice(choice, checks)}
    if choice.reachable:
        decisions = evaluate(batch, table, domains, choice.enabled)
        document['service'] = [_decision(record) for record in decisions]
        document['overdue_undecided'] = [record.key for record in decisions
                                         if record.overdue_undecided]
        document['overdue_decided'] = [record.key for record in decisions
                                       if record.overdue_decided]
    return document


def probability_document(payload):
    batch, table, domains = _batch(payload), _paths(payload), _availability(payload)
    enabled = tuple(payload.get('enabled', ()))
    value = probability(batch, table, domains, enabled)
    required = _rational(payload['required'])
    return {'enabled': list(enabled), 'probability': str(value),
            'required': str(required), 'met': value >= required}


def service_document(payload):
    batch, table, domains = _batch(payload), _paths(payload), _availability(payload)
    enabled = tuple(payload.get('enabled', ()))
    chosen = payload.get('candidates')
    if payload.get('required') is not None:
        choice, checks = minimal(batch, table, domains, Target(_rational(payload['required'])),
                                 chosen)
        if not enabled:
            enabled = choice.enabled
    arrivals = _arrivals(payload.get('arrivals', {}))
    served = serve(batch, arrivals, enabled)
    published = [Publication(row['key'], row['category'], _rational(row['moment']))
                 for row in payload.get('published', ())]
    findings = audit_report(batch, arrivals, enabled, published)
    return {
        'enabled': list(enabled),
        'served': [_decision(record) for record in served],
        'overdue_undecided': [f.key for f in findings['overdue_undecided']],
        'missed_on_time': [f.key for f in findings['missed_on_time']],
        'missed_late': [f.key for f in findings['missed_late']],
        'reported_early': [f.key for f in findings['reported_early']],
        'reported_late': [f.key for f in findings['reported_late']],
        'wrong_category': [f.key for f in findings['wrong_category']],
        'correct': [f.key for f in findings['correct']],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('mode', choices=('plan', 'probability', 'service'))
    parser.add_argument('source', nargs='?', default='-',
                        help='JSON input file, or - for standard input')
    args = parser.parse_args()
    stream = sys.stdin if args.source == '-' else open(args.source, encoding='utf-8')
    try:
        payload = json.load(stream)
    finally:
        if stream is not sys.stdin:
            stream.close()
    if args.mode == 'plan':
        document = plan_document(payload)
    elif args.mode == 'probability':
        document = probability_document(payload)
    else:
        document = service_document(payload)
    print(json.dumps(document, ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
