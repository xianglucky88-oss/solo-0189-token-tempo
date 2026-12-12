"""Demonstrate exact early classification, path planning and service audit."""
import sys
from fractions import Fraction

from .audit import report as audit_report
from .batch_cases import availability, batch, candidates, paths, service_batch
from .deployment import Target, minimal, plan
from .delivery import evaluate
from .service import Publication, serve


def _show_plan():
    calibrated, table, domains = batch(), paths(), availability()
    target = Fraction(27, 80)
    choice, checks = minimal(calibrated, table, domains, Target(target))
    assert choice.reachable
    assert choice.achieved == target == choice.exhaustive
    assert all(value < target for _, value in checks)
    assert choice.enabled == ('backup', 'fast', 'zed')
    service = plan(calibrated, table, domains, Target(target))
    assert [record.key for record in service.overdue_undecided] == []
    moments = {record.key: record.moment for record in service.decisions}
    assert moments == {'alpha': Fraction(5), 'beta': Fraction(4),
                       'gamma': Fraction(0), 'delta': Fraction(0)}
    print({'enabled': choice.enabled, 'probability': str(choice.achieved),
           'checked_smaller': len(checks)})


def _show_unreachable():
    calibrated, table, domains = batch(), paths(), availability()
    target = Fraction(1)
    roster = candidates()
    choice, checks = minimal(calibrated, table, domains, Target(target), roster)
    assert not choice.reachable and checks == ()
    assert choice.exhaustive == Fraction(27, 80)
    assert choice.enabled == tuple(sorted(roster))
    print({'reachable': choice.reachable, 'exhaustive': str(choice.exhaustive),
           'enabled_all': list(choice.enabled)})


def _show_service():
    calibrated, table, domains = service_batch(), paths(), availability()
    enabled = ('backup', 'fast', 'zed', 'ep')
    arrivals = {
        ('alpha', 'alpha-x', 'fast'): 2,
        ('alpha', 'alpha-y', 'backup'): 5,
        ('beta', 'beta-z', 'zed'): 4,
        ('gamma', 'gamma-p', 'gp'): 0,
        ('gamma', 'gamma-q', 'gp'): 0,
        ('delta', 'delta-r', 'rp'): 0,
        ('epsilon', 'epsilon-e', 'ep'): 3,
    }
    served = serve(calibrated, arrivals, enabled)
    undecided = [record.key for record in served if record.undecided]
    assert undecided == ['epsilon']
    assert [record.key for record in served if record.overdue_undecided] == ['epsilon']
    published = [Publication('alpha', 'positive', 5), Publication('beta', 'negative', 6),
                 Publication('gamma', 'negative', 0), Publication('delta', 'negative', 0),
                 Publication('epsilon', 'positive', 0)]
    findings = audit_report(calibrated, arrivals, enabled, published)
    kinds = {finding.key: finding.kind for finding in findings['findings']}
    assert kinds == {'alpha': 'correct', 'beta': 'reported_late',
                     'gamma': 'correct', 'delta': 'correct',
                     'epsilon': 'wrong_category'}
    assert [f.key for f in findings['reported_late']] == ['beta']
    assert [f.key for f in findings['wrong_category']] == ['epsilon']
    # epsilon was published wrongly, so it is a wrong category; if it had been
    # left unpublished it would instead be the overdue-undecided finding.
    unpublished = audit_report(calibrated, arrivals, enabled,
                               [row for row in published if row.key != 'epsilon'])
    assert [f.key for f in unpublished['overdue_undecided']] == ['epsilon']
    # Skipping gamma and delta must read as missed on time, not as overdue.
    skipped = [Publication('alpha', 'positive', 5), Publication('beta', 'negative', 4)]
    gap = audit_report(calibrated, arrivals, enabled, skipped)
    assert [f.key for f in gap['missed_on_time']] == ['gamma', 'delta']
    assert [f.key for f in gap['overdue_undecided']] == ['epsilon']
    print({'late': [f.key for f in findings['reported_late']],
           'wrong_category': [f.key for f in findings['wrong_category']],
           'overdue_undecided': [f.key for f in unpublished['overdue_undecided']],
           'missed_on_time': [f.key for f in gap['missed_on_time']]})


def _show_before_any_arrival():
    calibrated, table, domains = batch(), paths(), availability()
    service = plan(calibrated, table, domains, Target(Fraction(1, 20)))
    assert service.decisions is not None
    pinned = [(d.key, d.category, d.moment) for d in service.decisions if d.moment == 0]
    assert pinned == [('gamma', 'negative', Fraction(0)), ('delta', 'negative', Fraction(0))]
    # These two are fixed by their declared intervals alone: disabling every
    # path must not change their class, proving the class is not dependent on
    # any component that has not arrived.
    bare = evaluate(calibrated, table, domains, ())
    for record in bare:
        if record.key in ('gamma', 'delta'):
            assert record.category == 'negative' and record.moment == 0
    print({'pinned_before_arrival': [(key, category, str(moment))
                                     for key, category, moment in pinned]})


def run(name):
    if name == 'classify':
        _show_plan()
    elif name == 'unreachable':
        _show_unreachable()
    elif name == 'service':
        _show_service()
    elif name == 'before':
        _show_before_any_arrival()
    else:
        raise ValueError(name)


if __name__ == '__main__':
    run(sys.argv[1])
