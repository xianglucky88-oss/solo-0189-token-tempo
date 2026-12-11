"""Audit a batch replay and reconcile token, channel and exit records.

The auditor needs only the network and the batch inputs.  It recomputes the
central event-time replay as an independent reference, then checks the
supplied history against it: every firing time, score and consumed token,
every missed round and every exit delivery record.  Finally it reconciles
the token ledger by channel, batch and round: every consumed identity is
``used`` exactly once with a matching consumer, every identity that is not
used has a ``void`` reason, and the closure includes the latest in-flight
token once all declared windows have closed.
"""
from fractions import Fraction

from .batch_central import replay_central
from .batch_replay import replay_batches


REASONS = frozenset({'no_round', 'no_window', 'late', 'unused'})


def _previous(fired, batch, station, index):
    for earlier in range(index - 1, -1, -1):
        firing = fired.get((batch, station, earlier))
        if firing is not None:
            return firing
    return None


def check_records(network, history):
    """Recompute firing times and scores from the recorded tokens alone."""
    from .batch_replay import score_round
    from .batches import StationRule

    by_key = {edge.key: edge for edge in network.channels}
    incoming = {station: [] for station in network.stations}
    for edge in network.channels:
        incoming[edge.destination].append(edge)
    for edges in incoming.values():
        edges.sort(key=lambda edge: edge.key)
    windows = {(entry.station, window.batch): window
               for entry in history.stations for window in entry.windows}
    rules = {entry.station: entry.rule for entry in history.stations}
    batches = {batch.key: batch for batch in history.batches}
    fired = {(item.batch, item.station, item.round): item for item in history.firings}
    for firing in history.firings:
        batch = batches[firing.batch]
        window = windows[firing.station, firing.batch]
        edges = incoming[firing.station]
        if tuple(key for key, _ in firing.inputs) != tuple(edge.key for edge in edges):
            raise ValueError(f'{firing.station}/{firing.round} does not consume one token per channel')
        arrivals = []
        consumed = []
        for edge, (key, token) in zip(edges, firing.inputs):
            if token.key != (edge.key, firing.batch, firing.round):
                raise ValueError(f'{edge.key} token identity is not the round position')
            if token.available > firing.time:
                raise ValueError(f'{edge.key} arrives after its firing')
            arrivals.append(token.available)
            consumed.append((edge.key, token))
        previous = _previous(fired, firing.batch, firing.station, firing.round)
        bounds = [window.open] + arrivals
        if previous is not None:
            bounds.append(previous.time)
        if firing.time != max(bounds):
            raise ValueError(f'{firing.station}/{firing.round} is not the least feasible time')
        if not window.open <= firing.time < window.close:
            raise ValueError('a fired round lies outside its batch window')
        rule = rules.get(firing.station, StationRule(firing.station))
        if firing.score != score_round(rule, batch.inputs[firing.round], consumed):
            raise ValueError(f'{firing.station}/{firing.round} score disagrees with the rule')
    for missed in history.missed:
        window = windows[missed.station, missed.batch]
        deps, arrivals = [], []
        for edge in incoming[missed.station]:
            if missed.round < edge.tokens:
                declared = next((token for entry in history.stations
                                 for token in entry.presets
                                 if (token.channel, token.batch, token.round) ==
                                 (edge.key, missed.batch, missed.round)), None)
                if declared is None:
                    deps.append(edge.key)
                    continue
                arrivals.append(declared.available)
            else:
                producer = fired.get((missed.batch, edge.source, missed.round - edge.tokens))
                if producer is None:
                    deps.append(edge.key)
                else:
                    arrivals.append(producer.time + edge.delay)
        previous = _previous(fired, missed.batch, missed.station, missed.round)
        bounds = [window.open] + arrivals
        if previous is not None:
            bounds.append(previous.time)
        earliest = max(bounds)
        if deps:
            expected = ('missing_token', tuple(sorted(deps)))
        elif earliest >= window.close:
            if any(arrival >= window.close for arrival in arrivals):
                expected = ('late_token', ())
            else:
                expected = ('window_closed', ())
        else:
            raise ValueError(f'{missed.station}/{missed.round} could have fired')
        if (missed.reason, missed.missing) != expected or missed.earliest != earliest:
            raise ValueError(f'{missed.station}/{missed.round} miss reason disagrees')
    covered = {(item.batch, item.station, item.round) for item in history.firings}
    covered |= {(item.batch, item.station, item.round) for item in history.missed}
    expected = {(batch.key, entry.station, index) for batch in history.batches
                for entry in history.stations for index in range(len(batch.inputs))
                if (entry.station, batch.key) in windows}
    if covered != expected:
        raise ValueError('firings and misses do not cover every in-window round once')
    return {'checked_rounds': len(covered)}


def reconcile(history):
    """Report the final reconciliation state once all windows have closed."""
    return {
        'horizon': history.horizon,
        'latest_token': history.latest_token.key if history.latest_token else None,
        'latest_available': history.latest_token.available if history.latest_token else None,
        'latest_status': history.latest_token.status if history.latest_token else None,
        'used': len(history.used),
        'voided': len(history.voided),
        'late': len(history.late_tokens),
    }


def check_tokens(history):
    """Verify the ledger is a total, non-overlapping partition of identities."""
    seen = set()
    for token in history.tokens:
        if token.key in seen:
            raise ValueError(f'duplicate token identity {token.key}')
        seen.add(token.key)
        if token.status == 'used':
            if token.consumer is None or token.reason is not None:
                raise ValueError(f'used token {token.key} needs a consumer and no reason')
        elif token.status == 'void':
            if token.consumer is not None or token.reason not in REASONS:
                raise ValueError(f'voided token {token.key} needs a known reason')
        else:
            raise ValueError(f'unknown token status {token.status}')
    consumed = {key for firing in history.firings for key in firing.token_keys}
    used = {token.key for token in history.used}
    if consumed != used:
        raise ValueError('consumed token identities do not match used records')
    for firing in history.firings:
        for _, token in firing.inputs:
            if token.batch != firing.batch:
                raise ValueError('firing consumes a token from another batch')
            if token.available > firing.time:
                raise ValueError('firing precedes a token arrival')
            if not isinstance(token.score, Fraction):
                raise ValueError('token score must be rational')
    return {'identities': len(seen), 'used': len(used),
            'voided': len(history.voided), 'late': len(history.late_tokens)}


def check_channels(history, network):
    """Reconcile each produced/preset token against its channel and batch."""
    by_key = {edge.key: edge for edge in network.channels}
    fired = {(item.batch, item.station, item.round): item for item in history.firings}
    presets = {(token.channel, token.batch, token.round): token
               for entry in history.stations for token in entry.presets}
    lengths = {batch.key: len(batch.inputs) for batch in history.batches}
    windows = {(entry.station, window.batch): window
               for entry in history.stations for window in entry.windows}
    for token in history.tokens:
        edge = by_key.get(token.channel)
        if edge is None:
            raise ValueError(f'ledger names unknown channel {token.channel}')
        if token.batch not in lengths:
            raise ValueError(f'token {token.key} names an unknown batch')
        if token.round >= lengths[token.batch] + edge.tokens:
            raise ValueError(f'token {token.key} is past every producible position')
        if token.origin == 'preset':
            declared = presets.get((token.channel, token.batch, token.round))
            if declared is None or token.producer is not None:
                raise ValueError(f'preset token {token.key} has no declaration')
            if declared.score != token.score or declared.available != token.available:
                raise ValueError(f'preset token {token.key} disagrees with its declaration')
            if token.round >= edge.tokens:
                raise ValueError(f'preset token {token.key} occupies a produced position')
        elif token.origin == 'produced':
            producer = token.producer
            firing = fired.get((token.batch, producer.station, producer.index))
            if firing is None or firing.station != edge.source:
                raise ValueError(f'produced token {token.key} has no real producer')
            if firing.round + edge.tokens != token.round or token.score != firing.score:
                raise ValueError(f'produced token {token.key} disagrees with its producer')
            if token.available != firing.time + edge.delay:
                raise ValueError(f'produced token {token.key} has the wrong arrival time')
            window = windows.get((edge.destination, token.batch))
            if token.round >= lengths[token.batch]:
                expected = 'no_round'
            elif window is None:
                expected = 'no_window'
            elif token.available >= window.close:
                expected = 'late'
            else:
                expected = 'unused'
            if token.voided and token.reason != expected:
                raise ValueError(f'voided token {token.key} says {token.reason}, expected {expected}')
        else:
            raise ValueError(f'unknown token origin {token.origin}')
    for entry in history.stations:
        for preset in entry.presets:
            if (preset.channel, preset.batch, preset.round) not in {
                    token.key for token in history.tokens}:
                raise ValueError('declared preset token is missing from the ledger')
    return {'channels': len({token.channel for token in history.tokens}),
            'batches': len({token.batch for token in history.tokens})}


def check_delivery(history):
    """Every sample identity reaches the exit exactly once, delivered or missed."""
    keys = [(record.station, record.batch, record.round) for record in history.delivery]
    if len(keys) != len(set(keys)):
        raise ValueError('duplicate exit delivery record')
    for batch in history.batches:
        for station in history.exit_stations:
            for index in range(len(batch.inputs)):
                record = next((item for item in history.delivery
                               if item.station == station and item.batch == batch.key
                               and item.round == index), None)
                if record is None:
                    raise ValueError(f'missing exit record for {station}/{batch.key}/{index}')
                firing = history.firing(batch.key, station, index)
                if firing is not None:
                    if not record.delivered or record.time != firing.time or record.score != firing.score:
                        raise ValueError('exit record disagrees with the firing')
                elif record.delivered:
                    raise ValueError('exit record claims a delivery that did not fire')
    return {'records': len(history.delivery),
            'delivered': sum(1 for record in history.delivery if record.delivered)}


def check(network, history, batches, stations, *, exit_stations=None):
    """Recompute the reference replay and reconcile every level."""
    reference = replay_central(network, batches, stations, exit_stations=exit_stations)
    if history.batches != reference.batches or history.exit_stations != reference.exit_stations:
        raise ValueError('history does not match the audited batch input')
    if history.firings != reference.firings:
        raise ValueError('firing times, scores or inputs disagree with the reference replay')
    if history.missed != reference.missed:
        raise ValueError('missed rounds disagree with the reference replay')
    if history.delivery != reference.delivery:
        raise ValueError('exit deliveries disagree with the reference replay')
    if history.tokens != reference.tokens:
        raise ValueError('token ledger disagrees with the reference replay')
    return {
        'firings': len(history.firings),
        'missed': len(history.missed),
        **check_tokens(history),
        **check_channels(history, network),
        **check_records(network, history),
        **check_delivery(history),
        'reconciliation': reconcile(history),
    }


def check_handoff(network, batches, stations, handoff, *, exit_stations=None):
    """Verify one inter-station handoff order reproduces the central replay."""
    incremental = replay_batches(network, batches, stations,
                                 exit_stations=exit_stations, handoff=handoff)
    return check(network, incremental, batches, stations, exit_stations=exit_stations)
