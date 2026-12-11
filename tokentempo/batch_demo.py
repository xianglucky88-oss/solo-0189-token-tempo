"""Demonstrate batch-scoped replay with cross-batch preset tokens and voids."""
from fractions import Fraction

from .batch_audit import check, check_handoff
from .batch_central import replay_central
from .batch_replay import replay_batches
from .batches import Batch, BatchWindow, PresetToken, StationInput, StationRule


def model():
    """Two stations with a token-carrying link in each direction."""
    from .channels import Channel
    from .model import Network
    return Network(('lookup', 'rank'), (
        Channel('request', 'lookup', 'rank', Fraction(1, 2), 1),
        Channel('credit', 'rank', 'lookup', Fraction(1, 3), 1),
    ))


def inputs():
    batches = (
        Batch('b1', (Fraction(2), Fraction(3), Fraction(5))),
        Batch('b2', (Fraction(7), Fraction(11), Fraction(13))),
    )
    stations = (
        StationInput('lookup', (
            BatchWindow('b1', Fraction(0), Fraction(3)),
            BatchWindow('b2', Fraction(5), Fraction(9)),
        ), StationRule('lookup', weights=(('credit', Fraction(1, 4)),), bias=1,
                       sample_weight=Fraction(2)), (
            PresetToken('credit', 'b1', 0, Fraction(0), Fraction(3)),
            # A b2 token may arrive before b2 opens; it must wait, not be used by b1.
            PresetToken('credit', 'b2', 0, Fraction(4), Fraction(100)),
        )),
        StationInput('rank', (
            BatchWindow('b1', Fraction(0), Fraction(3)),
            # b2's window shuts exactly when lookup emits request round 2, so
            # that in-flight token closes after the window and is voided late.
            BatchWindow('b2', Fraction(5), Fraction(35, 6)),
        ), StationRule('rank', weights=(('request', Fraction(3)),), bias=Fraction(-1)), (
            PresetToken('request', 'b1', 0, Fraction(0), Fraction(5)),
            PresetToken('request', 'b2', 0, Fraction(0), Fraction(17)),
        )),
    )
    return batches, stations


def run():
    network = model()
    batches, stations = inputs()
    incremental = replay_batches(network, batches, stations)
    report = check(network, incremental, batches, stations)
    central = replay_central(network, batches, stations)
    assert incremental.firings == central.firings
    assert incremental.tokens == central.tokens
    assert incremental.delivery == central.delivery
    for handoff in (('lookup', 'rank'), ('rank', 'lookup')):
        check_handoff(network, batches, stations, handoff)
    print('reconciled', report)
    print('delivery', [(d.station, d.batch, d.round, str(d.time), str(d.score), d.reason)
                       for d in incremental.delivery])
    print('voided', [(t.channel, t.batch, t.round, t.reason) for t in incremental.voided])
    print('latest', incremental.latest_token.key, incremental.latest_token.available,
          incremental.latest_token.status)


if __name__ == '__main__':
    run()
