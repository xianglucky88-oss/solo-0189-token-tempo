"""Replay batch-scoped rounds through channels with identified preset tokens.

A batch numbers its original samples as rounds.  Each station opens a
half-open window per batch; a round fires at the least time that is inside
its station window, no earlier than the previous fired round of the same
batch at that station, and no earlier than the tokens it consumes have
arrived.  A token is identified by ``(channel, batch, round)`` and is the
single token reserved for that destination round.  Rounds before
``channel.tokens`` need a declared preset token; later rounds receive a
token from the firing of the upstream round ``round - tokens``.

Batches are replayed independently, so a token of an old batch still in
flight cannot be consumed by a newer batch.  A token that arrives before
its own batch window opens waits for the window to open.  A round whose
tokens arrive at or after its window closes, or whose upstream producer
missed, is reported as missed; tokens that are never consumed stay in their
original batch as voided records.
"""
from dataclasses import dataclass
from fractions import Fraction
from heapq import heapify, heappop, heappush
from types import MappingProxyType

from .batches import Batch, StationInput, StationRule
from .deadlock import Deadlock, witness
from .event import Label
from .zero_delay import order


@dataclass(frozen=True)
class TokenRecord:
    """One channel token identity with its final disposition."""

    channel: str
    batch: str
    round: int
    score: Fraction
    available: Fraction
    origin: str
    producer: Label | None
    status: str
    reason: str | None = None
    consumer: Label | None = None

    @property
    def key(self):
        return self.channel, self.batch, self.round

    @property
    def used(self):
        return self.status == 'used'

    @property
    def voided(self):
        return self.status == 'void'


@dataclass(frozen=True)
class Firing:
    station: str
    batch: str
    round: int
    time: Fraction
    score: Fraction
    inputs: tuple

    @property
    def label(self):
        return Label(self.station, self.round)

    @property
    def token_keys(self):
        return tuple(token.key for _, token in self.inputs)


@dataclass(frozen=True)
class Missed:
    station: str
    batch: str
    round: int
    reason: str
    earliest: Fraction | None = None
    missing: tuple = ()

    @property
    def label(self):
        return Label(self.station, self.round)


@dataclass(frozen=True)
class Delivery:
    """One exit record per sample identity, delivered or explicitly missed."""

    station: str
    batch: str
    round: int
    time: Fraction | None
    score: Fraction | None
    reason: str | None = None

    @property
    def delivered(self):
        return self.reason is None


@dataclass(frozen=True)
class BatchHistory:
    batches: tuple
    stations: tuple
    firings: tuple
    missed: tuple
    tokens: tuple
    delivery: tuple
    exit_stations: tuple
    horizon: Fraction
    by_label: object

    @property
    def used(self):
        return tuple(token for token in self.tokens if token.used)

    @property
    def voided(self):
        return tuple(token for token in self.tokens if token.voided)

    @property
    def latest_token(self):
        """The latest token by availability, whether used or voided."""
        return max(self.tokens, key=lambda item: (item.available, item.channel, item.batch,
                                                  item.round), default=None)

    @property
    def late_tokens(self):
        return tuple(token for token in self.tokens if token.reason == 'late')

    def firing(self, batch, station, round):
        return self.by_label.get((batch, station, round))


def validate(network, batches, stations):
    """Check batch inputs against the network and return normalized copies."""
    known = set(network.stations)
    if not isinstance(batches, (tuple, list)) or not isinstance(stations, (tuple, list)):
        raise ValueError('batches and station inputs must be sequences')
    batches = tuple(batches)
    if any(not isinstance(batch, Batch) for batch in batches):
        raise ValueError('expected Batch records')
    if len({batch.key for batch in batches}) != len(batches):
        raise ValueError('duplicate batch key')
    stations = tuple(stations)
    if any(not isinstance(entry, StationInput) for entry in stations):
        raise ValueError('expected StationInput records')
    if len({entry.station for entry in stations}) != len(stations):
        raise ValueError('duplicate station input')
    if any(entry.station not in known for entry in stations):
        raise ValueError('station input refers to an unknown station')
    channels = {edge.key: edge for edge in network.channels}
    batch_map = {batch.key: batch for batch in batches}
    for entry in stations:
        incoming = {edge.key for edge in network.channels if edge.destination == entry.station}
        if not entry.rule.weight_map.keys() <= incoming:
            raise ValueError('rule weights must name incoming channels of their station')
        for token in entry.presets:
            edge = channels.get(token.channel)
            if edge is None or edge.destination != entry.station:
                raise ValueError('preset token must use an incoming channel of its station')
            if token.batch not in batch_map:
                raise ValueError('preset token refers to an unknown batch')
            if token.round >= len(batch_map[token.batch]):
                raise ValueError('preset token round is outside its batch')
            if token.round >= edge.tokens:
                raise ValueError('preset token duplicates a produced channel position')
    return (tuple(sorted(batches, key=lambda batch: batch.key)),
            tuple(sorted(stations, key=lambda entry: entry.station)), batch_map)


def preset_index(stations):
    index = {}
    for entry in stations:
        for token in entry.presets:
            key = (token.channel, token.batch, token.round)
            if key in index:
                raise ValueError('duplicate preset token identity')
            index[key] = token
    return index


def channels_by_endpoint(network):
    incoming = {station: [] for station in network.stations}
    outgoing = {station: [] for station in network.stations}
    for edge in network.channels:
        incoming[edge.destination].append(edge)
        outgoing[edge.source].append(edge)
    for edges in incoming.values():
        edges.sort(key=lambda edge: edge.key)
    for edges in outgoing.values():
        edges.sort(key=lambda edge: edge.key)
    return incoming, outgoing


def windows_by_station(stations):
    return {(entry.station, window.batch): window
            for entry in stations for window in entry.windows}


def resolve_exits(network, topology, outgoing, exit_stations):
    if exit_stations is None:
        sinks = tuple(station for station in topology if not outgoing[station])
        return sinks if sinks else tuple(topology)
    exit_stations = tuple(exit_stations)
    if (not exit_stations or len(set(exit_stations)) != len(exit_stations) or
            not set(exit_stations) <= set(network.stations)):
        raise ValueError('exit stations must be distinct network stations')
    return exit_stations


def score_round(rule, sample, consumed):
    total = rule.bias + rule.sample_weight * sample
    weights = rule.weight_map
    for channel, token in consumed:
        total += weights.get(channel, Fraction(0)) * token.score
    return total


def least_time(window, previous, arrivals):
    bounds = [window.open] + ([previous] if previous is not None else [])
    bounds.extend(arrival for arrival, _ in arrivals)
    return max(bounds)


def round_order(active, zero_edges, rank):
    """Kahn on same-round zero-token edges, breaking ready ties by handoff rank."""
    debts = dict.fromkeys(active, 0)
    for source, destination in zero_edges:
        if destination in debts and source in debts:
            debts[destination] += 1
    ready = [(rank.get(station, len(rank)), station) for station, debt in debts.items() if not debt]
    heapify(ready)
    ordered = []
    while ready:
        _, station = heappop(ready)
        ordered.append(station)
        for source, destination in zero_edges:
            if source == station and destination in debts:
                debts[destination] -= 1
                if not debts[destination]:
                    heappush(ready, (rank.get(destination, len(rank)), destination))
    return tuple(ordered)


def used(token, consumer):
    return TokenRecord(token.channel, token.batch, token.round, token.score,
                       token.available, token.origin, token.producer, 'used', None, consumer)


def emitted_of(firing, edge):
    """Token record emitted by a firing, voided until a consumer claims it."""
    return TokenRecord(edge.key, firing.batch, firing.round + edge.tokens, firing.score,
                       firing.time + edge.delay, 'produced', firing.label, 'void')


def _voided(token, reason):
    return TokenRecord(token.channel, token.batch, token.round, token.score,
                       token.available, token.origin, token.producer, 'void', reason)


def finish_ledger(network, batches, stations, presets, windows, firings):
    """Derive every token record from the firings; unused tokens become voided.

    This is the final reconciliation state: all declared windows are closed
    at ``close`` and every token emitted by a firing has arrived, so even the
    latest in-flight token receives a used or voided disposition.
    """
    length = {batch.key: len(batch.inputs) for batch in batches}
    ledger = {}
    for firing in firings:
        for _, token in firing.inputs:
            ledger[token.key] = used(token, firing.label)
    for entry in stations:
        for preset in entry.presets:
            key = (preset.channel, preset.batch, preset.round)
            if key in ledger:
                continue
            window = windows.get((entry.station, preset.batch))
            if window is None:
                reason = 'no_window'
            elif preset.available >= window.close:
                reason = 'late'
            else:
                reason = 'unused'
            ledger[key] = TokenRecord(preset.channel, preset.batch, preset.round,
                                      preset.score, preset.available, 'preset', None,
                                      'void', reason)
    for firing in firings:
        for edge in network.channels:
            if edge.source != firing.station:
                continue
            key = (edge.key, firing.batch, firing.round + edge.tokens)
            if key in ledger:
                continue
            token = emitted_of(firing, edge)
            destination = windows.get((edge.destination, firing.batch))
            if token.round >= length[firing.batch]:
                ledger[key] = _voided(token, 'no_round')
            elif destination is None:
                ledger[key] = _voided(token, 'no_window')
            elif token.available >= destination.close:
                ledger[key] = _voided(token, 'late')
            else:
                ledger[key] = _voided(token, 'unused')
    return tuple(sorted(ledger.values(), key=lambda item: (item.channel, item.batch, item.round)))


def delivery_records(batches, exit_stations, firings, missed):
    fired = {(item.batch, item.station, item.round): item for item in firings}
    failed = {(item.batch, item.station, item.round): item for item in missed}
    records = []
    for station in sorted(exit_stations):
        for batch in batches:
            for index in range(len(batch.inputs)):
                firing = fired.get((batch.key, station, index))
                if firing is not None:
                    records.append(Delivery(station, batch.key, index, firing.time, firing.score))
                else:
                    problem = failed.get((batch.key, station, index))
                    reason = 'no_window' if problem is None else problem.reason
                    records.append(Delivery(station, batch.key, index, None, None, reason))
    return tuple(records)


def assemble(network, batches, stations, presets, windows, exit_stations, firings, missed):
    """Shared finalization: ledger, ordered records and exit delivery."""
    tokens = finish_ledger(network, batches, stations, presets, windows, firings)
    firings = sorted(firings, key=lambda item: (item.time, item.batch, item.station, item.round))
    missed = sorted(missed, key=lambda item: (item.batch, item.station, item.round))
    delivery = delivery_records(batches, exit_stations, firings, missed)
    horizon = max([Fraction(0)] + [window.close for window in windows.values()] +
                  [token.available for token in tokens] + [item.time for item in firings])
    by_label = {(item.batch, item.station, item.round): item for item in firings}
    return BatchHistory(batches, stations, tuple(firings), tuple(missed), tokens,
                        delivery, tuple(sorted(exit_stations)), horizon,
                        MappingProxyType(by_label))


def replay_batches(network, batches, stations, *, exit_stations=None, handoff=None):
    """Replay all batches and reconcile every token by channel, batch and round.

    ``handoff`` may permute station names to break ties between stations that
    are independent within a round.  Rounds are still evaluated in causal
    (zero-token) order, so every handoff yields the same firing times,
    scores and token dispositions.
    """
    batches, stations, _ = validate(network, batches, stations)
    presets = preset_index(stations)
    topology, blocked = order(network)
    if blocked:
        raise Deadlock(witness(network))
    if handoff is None:
        rank = {station: index for index, station in enumerate(topology)}
    else:
        handoff = tuple(handoff)
        if len(handoff) != len(network.stations) or set(handoff) != set(network.stations):
            raise ValueError('handoff must permute the network stations')
        rank = {station: index for index, station in enumerate(handoff)}
    incoming, outgoing = channels_by_endpoint(network)
    windows = windows_by_station(stations)
    rules = {entry.station: entry.rule for entry in stations}
    exit_stations = resolve_exits(network, topology, outgoing, exit_stations)
    zero_edges = [(edge.source, edge.destination) for edge in network.channels if not edge.tokens]

    firings, missed = [], []
    for batch in batches:
        length = len(batch.inputs)
        active = tuple(station for station in topology if (station, batch.key) in windows)
        sequence = round_order(active, zero_edges, rank)
        last, fired = {}, {}
        for index in range(length):
            for station in sequence:
                window = windows[station, batch.key]
                rule = rules.get(station, StationRule(station))
                consumed, arrivals, missing = [], [], []
                for edge in incoming[station]:
                    if index < edge.tokens:
                        preset = presets.get((edge.key, batch.key, index))
                        if preset is None:
                            missing.append(edge.key)
                            continue
                        token = TokenRecord(edge.key, batch.key, index, preset.score,
                                            preset.available, 'preset', None, 'void')
                    else:
                        upstream = fired.get((edge.source, index - edge.tokens))
                        if upstream is None:
                            missing.append(edge.key)
                            continue
                        token = emitted_of(upstream, edge)
                    consumed.append((edge.key, token))
                    arrivals.append((token.available, edge.key))
                earliest = least_time(window, last.get(station), arrivals)
                if missing:
                    missed.append(Missed(station, batch.key, index, 'missing_token',
                                         earliest, tuple(sorted(missing))))
                elif earliest >= window.close:
                    reason = 'late_token' if any(a >= window.close for a, _ in arrivals) else 'window_closed'
                    missed.append(Missed(station, batch.key, index, reason, earliest))
                else:
                    firing = Firing(station, batch.key, index, earliest,
                                    score_round(rule, batch.inputs[index], consumed),
                                    tuple(consumed))
                    firings.append(firing)
                    fired[station, index] = firing
                    last[station] = earliest

    return assemble(network, batches, stations, presets, windows, exit_stations,
                    firings, missed)
