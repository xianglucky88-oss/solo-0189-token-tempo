"""Demonstrate finite replay, feedback proofs and deadline analysis offline."""
from fractions import Fraction
import sys
from . import Channel, Network, Release, replay, throughput, optimal_period
from .aggregate import cause_counts
from .aligned import compare
from .bottleneck import valid_cycle
from .buffers import inventory
from .conservation import conserve
from .critical import channel_slack
from .deadlines import violations
from .deadlock import Deadlock
from .event import Label
from .event_budget import bounded_prefix
from .event_window import window
from .metrics import observed
from .periodic import steady
from .potentials import valid
from .scenario import revise
from .sensitivity import proposals
from .trace import causal_closure, critical_chain
from .verify import verify


def model():
    return Network(('ingest', 'encode', 'release'), (Channel('compute', 'ingest', 'encode', 3),
                   Channel('reuse', 'encode', 'ingest', 2, 2), Channel('publish', 'encode', 'release', 2)))


def run(name):
    network = model()
    if name == 'replay':
        clocks = {'ingest': Release(0, 1)}
        result = replay(network, 6, clocks)
        event = Label('release', 4)
        assert verify(network, result, clocks) and result.by_label[event].time == 15
        assert len(critical_chain(result, event)) > 4 and causal_closure(result, event)
        print(observed(result, 'release'), cause_counts(result))
    elif name == 'throughput':
        result = throughput(network)
        assert result.exact and result.period_floor == Fraction(5, 2) and result.rate == Fraction(2, 5)
        assert all(valid_cycle(network, cycle) for cycle in result.bottlenecks)
        assert valid(network, result.period_floor, result.phases)
        assert channel_slack(network, result)['reuse'] == 0
        print(steady(result, 2))
    elif name == 'deadlock':
        try:
            replay(revise(network, {'reuse': {'tokens': 0}}), 2)
        except Deadlock as problem:
            assert set(problem.channels) == {'compute', 'reuse'}
            print(problem.channels)
        else:
            raise AssertionError('token-free feedback did not fail')
    elif name == 'revisions':
        changes = {'reuse': {'tokens': 3}}
        previous, following, delta = compare(network, revise(network, changes), 10)
        assert delta[Label('release', 8)] < 0
        options = proposals(network, [('increase', changes), ('remove', {'reuse': {'tokens': 0}})])
        assert options[0][1] == Fraction(-5, 6) and options[1][1] is None
        print(options)
    elif name == 'buffers':
        result = replay(network, 4)
        profiles = inventory(network, result)
        assert conserve(network, result) and profiles['reuse']['remaining'] == 2
        assert violations(result, {Label('release', 2): 7})[0][1] == 3
        print(profiles, window(result, 0, 1))
    elif name == 'limits':
        report, unserved = bounded_prefix(network, 20, 10)
        assert report.rounds == 3 and unserved == 17
        partial = throughput(network, 0)
        assert not partial.exact and partial.scanned == 0
        print(partial)
    elif name == 'ratio':
        graph = Network(('x', 'y'), (Channel('xy', 'x', 'y', 3), Channel('yx', 'y', 'x', 2, 2)))
        partial = optimal_period(graph, max_probes=0)
        solved = optimal_period(graph)
        assert solved.exact and solved.lower == Fraction(5, 2) and partial.lower <= solved.lower <= partial.upper
        assert valid(graph, solved.lower, solved.phases) and solved.regions[0].channels == ('xy', 'yx')
        print(solved.lower, solved.regions)
    else:
        raise ValueError(name)


if __name__ == '__main__':
    run(sys.argv[1])
