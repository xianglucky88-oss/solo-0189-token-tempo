"""Randomized checks that every station handoff reproduces the central replay."""
import random
from fractions import Fraction

from .batch_audit import check, check_handoff
from .batch_central import replay_central
from .batch_replay import replay_batches
from .batches import Batch, BatchWindow, PresetToken, StationInput, StationRule
from .channels import Channel
from .model import Network


def _network(rng, size):
    stations = tuple(f's{index}' for index in range(size))
    channels = []
    for target in range(1, size):
        for source in range(target):
            if rng.random() < 0.35:
                channels.append(Channel(f'{source}-{target}', stations[source], stations[target],
                                        Fraction(rng.randrange(0, 4), rng.randrange(1, 4)),
                                        rng.randrange(0, 2)))
    if not channels:
        channels.append(Channel('0-1', stations[0], stations[1], Fraction(1), 0))
    # Add a credit return from the sink to keep presets meaningful.
    channels.append(Channel('credit', stations[-1], stations[0], Fraction(1, 2), 1))
    return Network(stations, channels)


def _inputs(rng, network, batches):
    windows, rules, presets = [], [], []
    for station in network.stations:
        incoming = [edge for edge in network.channels if edge.destination == station]
        station_windows, station_presets = [], []
        cursor = 0
        for batch in batches:
            start = cursor + rng.randrange(0, 2)
            stop = start + rng.randrange(1, 7)
            station_windows.append(BatchWindow(batch.key, start, stop))
            cursor = stop + rng.randrange(0, 3)
            for edge in incoming:
                for position in range(min(edge.tokens, len(batch.inputs))):
                    if rng.random() < 0.5:
                        station_presets.append(PresetToken(
                            edge.key, batch.key, position,
                            Fraction(rng.randrange(0, 10), rng.randrange(1, 4)),
                            Fraction(rng.randrange(0, 9))))
        weights = tuple((edge.key, Fraction(rng.randrange(0, 4), rng.randrange(1, 4)))
                        for edge in incoming if rng.random() < 0.6)
        rules.append(StationRule(station, weights,
                                 Fraction(rng.randrange(0, 5), rng.randrange(1, 3)),
                                 Fraction(rng.randrange(0, 3), rng.randrange(1, 3))))
        presets.append(tuple(station_presets))
        windows.append(tuple(station_windows))
    return tuple(StationInput(station, tuple(w), rule, p)
                 for station, w, rule, p in zip(network.stations, windows, rules, presets))


def run(seed):
    rng = random.Random(seed)
    network = _network(rng, rng.randrange(2, 6))
    batches = tuple(Batch(f'b{index}', tuple(Fraction(rng.randrange(0, 12))
                                             for _ in range(rng.randrange(0, 5))))
                    for index in range(rng.randrange(1, 4)))
    stations = _inputs(rng, network, batches)
    incremental = replay_batches(network, batches, stations)
    reference = replay_central(network, batches, stations)
    assert incremental.firings == reference.firings, seed
    assert incremental.missed == reference.missed, seed
    assert incremental.tokens == reference.tokens, seed
    assert incremental.delivery == reference.delivery, seed
    check(network, incremental, batches, stations)
    for _ in range(3):
        handoff = list(network.stations)
        rng.shuffle(handoff)
        check_handoff(network, batches, stations, handoff)
    return len(incremental.firings), len(incremental.voided)


if __name__ == '__main__':
    for seed in range(500):
        run(seed)
    print('ok')
