"""Reference replay: decide all batch firings in one global event-time order.

``replay_batches`` walks one batch at a time, round by round, station by
station in causal order.  This reference plans every ``(batch, station,
round)`` decision up front, then decides them with a priority queue keyed by
the candidate firing time, merging all batches into a single event-time
stream.  Each decision's least time is a maximum over already-decided
predecessors, so the outcome does not depend on the order in which equally
eligible decisions are taken.  It is therefore the reference that any
inter-station handoff order must reproduce.

As in the incremental replay, only a fired round advances a station's order
constraint; a missed round leaves the next round's lower bound unchanged.
"""
from heapq import heappop, heappush

from .batches import StationRule
from .batch_replay import (Firing, Missed, TokenRecord, assemble,
                           channels_by_endpoint, emitted_of, least_time,
                           preset_index, resolve_exits, score_round, validate,
                           windows_by_station)
from .deadlock import Deadlock, witness
from .zero_delay import order


def _predecessors(batch, station, index, incoming, windows, presets):
    """All decided nodes this decision waits for, plus preset/missing inputs."""
    nodes, presets_here, missing = [], [], []
    for edge in incoming[station]:
        if index < edge.tokens:
            preset = presets.get((edge.key, batch, index))
            if preset is None:
                missing.append(edge.key)
            else:
                presets_here.append((edge.key, TokenRecord(
                    edge.key, batch, index, preset.score, preset.available,
                    'preset', None, 'void')))
        else:
            source, source_round = edge.source, index - edge.tokens
            if (source, batch) not in windows:
                missing.append(edge.key)
            else:
                nodes.append((batch, source, source_round))
    if index:
        nodes.append((batch, station, index - 1))
    return tuple(nodes), tuple(presets_here), tuple(missing)


def replay_central(network, batches, stations, *, exit_stations=None):
    """Replay all batches from one event-time-ordered decision queue."""
    batches, stations, _ = validate(network, batches, stations)
    presets = preset_index(stations)
    topology, blocked = order(network)
    if blocked:
        raise Deadlock(witness(network))
    incoming, outgoing = channels_by_endpoint(network)
    windows = windows_by_station(stations)
    rules = {entry.station: entry.rule for entry in stations}
    exit_stations = resolve_exits(network, topology, outgoing, exit_stations)
    nodes, waiting, dependants, ready = {}, {}, {}, []
    for batch in batches:
        for station in topology:
            if (station, batch.key) not in windows:
                continue
            for index in range(len(batch.inputs)):
                node = (batch.key, station, index)
                deps, here, missing = _predecessors(batch.key, station, index,
                                                    incoming, windows, presets)
                nodes[node] = (batch, station, index, deps, here, missing)
                waiting[node] = len(deps)
                for dep in deps:
                    dependants.setdefault(dep, []).append(node)
    if any(dep not in nodes for node in nodes for dep in nodes[node][3]):
        raise ValueError('a decision depends on a round outside its batch window')

    for node, count in waiting.items():
        if not count:
            heappush(ready, (nodes[node][0].inputs[nodes[node][2]], node))

    fired, missed = {}, []

    def priority(node):
        batch, station, index, deps, here, _ = nodes[node]
        window = windows[station, batch.key]
        parts = [window.open] + [token.available for _, token in here]
        for dep in deps:
            if dep[1] == station and dep[2] == index - 1:
                continue
            upstream = fired.get(dep)
            if upstream is not None:
                for edge in incoming[station]:
                    if dep == (batch.key, edge.source, index - edge.tokens):
                        parts.append(upstream.time + edge.delay)
        previous = _previous_firing(fired, batch.key, station, index)
        if previous is not None:
            parts.append(previous.time)
        return max(parts)

    while ready:
        _, node = heappop(ready)
        batch, station, index, deps, here, missing = nodes[node]
        window = windows[station, batch.key]
        consumed = list(here)
        arrivals = [token.available for _, token in consumed]
        missing = list(missing)
        for edge in incoming[station]:
            if index < edge.tokens:
                continue
            firing = fired.get((batch.key, edge.source, index - edge.tokens))
            if firing is None:
                missing.append(edge.key)
                continue
            token = emitted_of(firing, edge)
            consumed.append((edge.key, token))
            arrivals.append(token.available)
        consumed.sort(key=lambda item: item[0])
        previous = _previous_firing(fired, batch.key, station, index)
        earliest = least_time(window, previous.time if previous is not None else None,
                              list(zip(arrivals, (key for key, _ in consumed))))
        if missing:
            missed.append(Missed(station, batch.key, index, 'missing_token',
                                 earliest, tuple(sorted(missing))))
        elif earliest >= window.close:
            reason = 'late_token' if any(a >= window.close for a in arrivals) else 'window_closed'
            missed.append(Missed(station, batch.key, index, reason, earliest))
        else:
            rule = rules.get(station, StationRule(station))
            fired[node] = Firing(station, batch.key, index, earliest,
                                 score_round(rule, batch.inputs[index], consumed),
                                 tuple(consumed))
        for dependant in dependants.get(node, ()):
            waiting[dependant] -= 1
            if not waiting[dependant]:
                heappush(ready, (priority(dependant), dependant))
    return assemble(network, batches, stations, presets, windows, exit_stations,
                    list(fired.values()), missed)


def _previous_firing(fired, batch, station, index):
    for earlier in range(index - 1, -1, -1):
        firing = fired.get((batch, station, earlier))
        if firing is not None:
            return firing
    return None
