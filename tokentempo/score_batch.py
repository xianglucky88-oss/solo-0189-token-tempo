"""Shared staging capacity for batches of signed partial scores.

The device receives a batch list at a fixed beat.  Every partial score has a
stable identity, a designated output, an exact arrival time, a signed integer
value and a non-negative byte footprint.  Each output declares:

* the accumulation order its items must follow (a permutation of its items);
* the finite executable time slots available to that output;
* the round deadline;
* the inclusive saturated accumulator bounds (device limits).

All outputs share one staging byte pool.  At any timestamp all arrivals first
occupy space; only afterwards do the slot firings consume items (the same
instant arrival-then-consume rule used by :mod:`tokentempo.buffers`).  Staged
items may be retained across many periods.

Exact minimum capacity
----------------------
Scheduling is decomposable per output because a slot constrains only one
output (at most one item of that output per slot) and outputs have independent
accumulators.  For each output the ordered items are assigned to the
componentwise-earliest feasible slots by an ordered greedy scan.  This schedule
is pointwise earliest: for *any* legal schedule the j-th item's slot is not
earlier than the greedy j-th slot (induction along the prescribed order).
Consequently every item's staged interval ``[arrival, processed]`` under the
greedy plan is contained in the interval under any other legal plan, so the
greedy plan minimizes the occupancy byte sum at every moment and therefore the
shared peak.

The peak moment of the greedy sweep yields a concrete lower-bound witness:
every item counted in the arrival-first peak at that moment must still occupy
space there under every legal arrangement.  The reported capacity is thus
minimal and no arrangement under any smaller capacity exists.  If the greedy
scan cannot place an item inside its slots/deadline, no legal arrangement
exists and the batch is reported infeasible with concrete reasons.

The module is standard-library only and uses :class:`fractions.Fraction` for
exact time coordinates, matching the rest of the package.
"""
from __future__ import annotations

import hashlib
import json
from bisect import bisect_left, bisect_right
from collections import defaultdict
from dataclasses import dataclass, field
from fractions import Fraction
from pathlib import Path
from types import MappingProxyType
from typing import Any, Mapping, Sequence

SCHEMA = 'tokentempo.score_batch/1'

__all__ = [
    'SCHEMA', 'ManifestError', 'InfeasibleBatch',
    'ScoreItem', 'OutputDevice', 'Batch',
    'Assignment', 'Moment', 'ItemScore', 'Plan', 'BatchSolution',
    'ExecutionEntry', 'ExecutionRecord',
    'as_time', 'time_text', 'as_int', 'saturate', 'id_equal',
    'manifest_from_dict', 'read_manifest', 'load_manifest',
    'solve_batch', 'solve', 'minimum_capacity', 'schedule_batch',
    'sweep_occupancy', 'materialize_record', 'execute_batch', 'execute_plan',
    'solutions_equal', 'reconcile', 'contiguous_groups',
    'solve_sharded', 'shard_consistency', 'demo_batch',
    'solution_to_dict', 'record_to_dict', 'batch_to_dict', 'write_json',
    'coerce_assignments', 'canonical_json',
]


class ManifestError(ValueError):
    """The batch manifest violates the input contract."""


class InfeasibleBatch(RuntimeError):
    """Raised when an execution is requested for a batch that cannot be scheduled."""

    def __init__(self, reasons: Sequence[str]):
        self.reasons = tuple(reasons)
        super().__init__('batch is infeasible: ' + '; '.join(self.reasons))


# ---------------------------------------------------------------------------
# Exact scalar helpers
# ---------------------------------------------------------------------------

def as_time(value: Any, what: str = 'time') -> Fraction:
    """Coerce an exact time coordinate (int/Fraction/rational string) to Fraction."""
    if isinstance(value, bool):
        raise ManifestError(f'{what}: boolean is not a time coordinate')
    if isinstance(value, int):
        return Fraction(value)
    if isinstance(value, Fraction):
        return value
    if isinstance(value, str):
        text = value.strip()
        try:
            return Fraction(text)
        except (ValueError, ZeroDivisionError) as exc:
            raise ManifestError(f'{what}: cannot parse time {value!r}') from exc
    if isinstance(value, float):
        return Fraction(value)
    raise ManifestError(f'{what}: unsupported time coordinate {value!r}')


def time_text(value: Fraction) -> Any:
    """Render an exact time as a JSON-friendly int (integral) or 'p/q'."""
    if value.denominator == 1:
        return value.numerator
    return f'{value.numerator}/{value.denominator}'


def as_int(value: Any, what: str) -> int:
    """Coerce a signed integer field, accepting integral floats and integer strings."""
    if isinstance(value, bool):
        raise ManifestError(f'{what}: boolean is not an integer')
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError as exc:
            raise ManifestError(f'{what}: cannot parse integer {value!r}') from exc
    if isinstance(value, float) and value.is_integer():
        return int(value)
    raise ManifestError(f'{what}: expected signed integer, got {value!r}')


def id_equal(left: Any, right: Any) -> bool:
    """Compare stable identities across JSON int/str representation boundaries."""
    if left == right:
        return True
    return isinstance(left, (int, str)) and isinstance(right, (int, str)) and str(left) == str(right)


def saturate(raw: int, lower: int | None, upper: int | None) -> tuple[int, str | None]:
    """Apply inclusive device saturation after one addition."""
    if lower is not None and raw < lower:
        return lower, 'lower'
    if upper is not None and raw > upper:
        return upper, 'upper'
    return raw, None


def canonical_json(payload: Any) -> str:
    """Deterministic JSON text used for record signatures."""
    return json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(',', ':'),
                      default=_json_default)


def _json_default(value: Any) -> Any:
    if isinstance(value, Fraction):
        return time_text(value)
    if isinstance(value, (tuple, list)):
        return list(value)
    if isinstance(value, Mapping):
        return dict(value)
    if hasattr(value, 'to_dict'):
        return value.to_dict()
    raise TypeError(f'cannot serialize {type(value)!r}')


def write_json(path: str | Path, payload: Any) -> None:
    Path(path).write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=_json_default) + '\n',
        encoding='utf-8')


# ---------------------------------------------------------------------------
# Domain model
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ScoreItem:
    """One partial-score arrival record."""

    id: Any
    output: str
    arrival: Fraction
    value: int
    bytes: int

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> 'ScoreItem':
        if not isinstance(data, Mapping):
            raise ManifestError('each item must be an object')
        item_id = _first(data, ('id', 'identity', 'sample_id', 'sample', 'name', 'key'))
        if item_id is None:
            raise ManifestError('item missing stable id (accepted keys: id/identity/sample_id)')
        output = _first(data, ('output', 'station', 'device', 'destination', 'output_name'))
        if output is None:
            raise ManifestError(f'item {item_id!r} missing designated output')
        arrival_raw = _first(data, ('arrival', 'arrival_time', 'arrive', 'time', 'at', 'tick'))
        if arrival_raw is None:
            raise ManifestError(f'item {item_id!r} missing precise arrival time')
        value_raw = _first(data, ('value', 'score', 'points', 'delta', 'amount'))
        if value_raw is None:
            raise ManifestError(f'item {item_id!r} missing signed integer value')
        bytes_raw = _first(data, ('bytes', 'size', 'occupancy', 'capacity_bytes', 'memory', 'byte_count'))
        if bytes_raw is None:
            raise ManifestError(f'item {item_id!r} missing occupied byte count')
        size = as_int(bytes_raw, f'item {item_id!r} bytes')
        if size < 0:
            raise ManifestError(f'item {item_id!r} bytes must be non-negative')
        return cls(item_id, str(output), as_time(arrival_raw, f'item {item_id!r} arrival'),
                   as_int(value_raw, f'item {item_id!r} value'), size)

    def to_dict(self) -> dict[str, Any]:
        return {'id': self.id, 'output': self.output, 'arrival': time_text(self.arrival),
                'value': self.value, 'bytes': self.bytes}


@dataclass(frozen=True)
class OutputDevice:
    """Per-output accumulation order, executable slots, deadline and saturation."""

    name: str
    slots: tuple[Fraction, ...] = ()
    order: tuple[Any, ...] | None = None
    deadline: Fraction | None = None
    lower: int | None = None
    upper: int | None = None

    def __post_init__(self) -> None:
        slots = tuple(sorted(set(self.slots)))
        object.__setattr__(self, 'slots', slots)
        if self.lower is not None and self.upper is not None and self.lower > self.upper:
            raise ManifestError(f'output {self.name!r}: saturation bounds require lower <= upper')
        if self.deadline is not None and any(s > self.deadline for s in self.slots):
            # Slots beyond the deadline are simply never selectable; keep them but
            # the greedy scan enforces the deadline.  No error here.
            pass

    @classmethod
    def from_dict(cls, data: Mapping[str, Any], name: str | None = None,
                  defaults: Mapping[str, Any] | None = None) -> 'OutputDevice':
        if not isinstance(data, Mapping):
            raise ManifestError('each output must be an object')
        defaults = defaults or {}
        out_name = name or _first(data, ('name', 'id', 'output', 'station', 'device'))
        if out_name is None:
            raise ManifestError('output missing name')
        slots_raw = _first(data, ('slots', 'time_slots', 'slot_times', 'slot_list', 'windows'))
        if slots_raw is None:
            slots_raw = defaults.get('slots')
        slots: list[Fraction] = []
        if slots_raw is not None:
            if isinstance(slots_raw, (str, Mapping)) or not isinstance(slots_raw, Sequence):
                raise ManifestError(f'output {out_name!r}: slots must be a list of times')
            for index, slot in enumerate(slots_raw):
                if isinstance(slot, Mapping):
                    raw_time = _first(slot, ('time', 'at', 'tick', 'value'))
                    if raw_time is None:
                        raise ManifestError(f'output {out_name!r} slot {index} missing time')
                    slots.append(as_time(raw_time, f'output {out_name!r} slot {index}'))
                else:
                    slots.append(as_time(slot, f'output {out_name!r} slot {index}'))
        order_raw = _first(data, ('order', 'sequence', 'accumulation_order', 'accum_order', 'accumulate_order'))
        if order_raw is not None and not isinstance(order_raw, Sequence) or isinstance(order_raw, (str, bytes)):
            raise ManifestError(f'output {out_name!r}: order must be a list of item ids')
        order = tuple(order_raw) if order_raw is not None else None
        deadline_raw = _first(data, ('deadline', 'due', 'due_time', 'deadline_time'))
        if deadline_raw is None:
            deadline_raw = defaults.get('deadline')
        deadline = as_time(deadline_raw, f'output {out_name!r} deadline') if deadline_raw is not None else None
        lower, upper = _bounds(data, defaults, out_name)
        return cls(str(out_name), tuple(slots), order, deadline, lower, upper)

    def to_dict(self) -> dict[str, Any]:
        return {
            'name': self.name,
            'slots': [time_text(s) for s in self.slots],
            'order': list(self.order) if self.order is not None else None,
            'deadline': time_text(self.deadline) if self.deadline is not None else None,
            'bounds': [self.lower, self.upper] if (self.lower is not None or self.upper is not None) else None,
        }


def _bounds(data: Mapping[str, Any], defaults: Mapping[str, Any], name: str
            ) -> tuple[int | None, int | None]:
    lower = upper = None
    if 'bounds' in data and data['bounds'] is not None:
        bounds = data['bounds']
        if not isinstance(bounds, Sequence) or isinstance(bounds, str) or len(bounds) != 2:
            raise ManifestError(f'output {name!r}: bounds must be [lower, upper]')
        lower = None if bounds[0] is None else as_int(bounds[0], f'output {name!r} lower bound')
        upper = None if bounds[1] is None else as_int(bounds[1], f'output {name!r} upper bound')
    else:
        lo_raw = _first(data, ('lower', 'min_value', 'min', 'saturation_lower'))
        hi_raw = _first(data, ('upper', 'max_value', 'max', 'saturation_upper'))
        if lo_raw is not None:
            lower = as_int(lo_raw, f'output {name!r} lower bound')
        if hi_raw is not None:
            upper = as_int(hi_raw, f'output {name!r} upper bound')
        limit_raw = _first(data, ('limit', 'saturation', 'cap', 'saturated_limit'))
        if limit_raw is not None:
            limit = as_int(limit_raw, f'output {name!r} saturation limit')
            lower, upper = -abs(limit), abs(limit)
    if lower is None and upper is None:
        gb = defaults.get('bounds')
        if gb is not None:
            lower = None if gb[0] is None else as_int(gb[0], 'global lower bound')
            upper = None if gb[1] is None else as_int(gb[1], 'global upper bound')
        else:
            gl = defaults.get('limit')
            if gl is not None:
                limit = as_int(gl, 'global saturation limit')
                lower, upper = -abs(limit), abs(limit)
    if lower is not None and upper is not None and lower > upper:
        raise ManifestError(f'output {name!r}: saturation bounds require lower <= upper')
    return lower, upper


@dataclass(frozen=True)
class Batch:
    """A complete arrival list together with the per-output device description."""

    items: tuple[ScoreItem, ...]
    outputs: tuple[OutputDevice, ...]
    name: str = 'score-batch'
    cycle: Fraction | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.items, tuple) or not all(isinstance(i, ScoreItem) for i in self.items):
            raise ManifestError('Batch.items must be a tuple of ScoreItem')
        if not isinstance(self.outputs, tuple) or not all(isinstance(o, OutputDevice) for o in self.outputs):
            raise ManifestError('Batch.outputs must be a tuple of OutputDevice')
        seen_ids: set[Any] = set()
        for item in self.items:
            key = _id_key(item.id)
            if key in seen_ids:
                raise ManifestError(f'duplicate stable item identity: {item.id!r}')
            seen_ids.add(key)
        names = [o.name for o in self.outputs]
        if len(set(names)) != len(names):
            raise ManifestError(f'duplicate output names: {names}')
        by_output = defaultdict(list)
        for item in self.items:
            by_output[item.output].append(item)
        known = set(names)
        for item in self.items:
            if item.output not in known:
                raise ManifestError(f'item {item.id!r} references unknown output {item.output!r}')
        for out in self.outputs:
            own = by_output.get(out.name, [])
            if own and not out.slots:
                raise ManifestError(f'output {out.name!r} has items but no executable time slots')
            if out.order is not None:
                order_keys = [_id_key(i) for i in out.order]
                if len(order_keys) != len(set(order_keys)):
                    raise ManifestError(f'output {out.name!r} order repeats an item id')
                own_keys = [_id_key(i.id) for i in own]
                if sorted(order_keys) != sorted(own_keys):
                    missing = [i for i in own if _id_key(i.id) not in set(order_keys)]
                    extra = [i for i in out.order if _id_key(i) not in set(own_keys)]
                    raise ManifestError(
                        f'output {out.name!r} order must be a permutation of its items '
                        f'(missing={[i.id for i in missing]}, extra={list(extra)})')

    def items_of(self, output: str) -> tuple[ScoreItem, ...]:
        return tuple(i for i in self.items if i.output == output)

    def arrival_order_ids(self, output: str) -> tuple[Any, ...]:
        """Stable arrival-record subsequence for one output."""
        return tuple(i.id for i in self.items if i.output == output)

    def order_ids(self, output: OutputDevice) -> tuple[Any, ...]:
        return output.order if output.order is not None else self.arrival_order_ids(output.name)

    def digest(self) -> str:
        payload = [
            self.name,
            None if self.cycle is None else time_text(self.cycle),
            [[i.id, i.output, time_text(i.arrival), i.value, i.bytes] for i in self.items],
            [[o.name, [time_text(s) for s in o.slots], list(o.order) if o.order is not None else None,
              time_text(o.deadline) if o.deadline is not None else None, o.lower, o.upper]
             for o in self.outputs],
        ]
        return hashlib.sha256(canonical_json(payload).encode('utf-8')).hexdigest()


def _id_key(value: Any) -> tuple[str, Any]:
    """Hashable key that keeps int/str identities distinct but stable."""
    return (type(value).__name__, value)


def _first(mapping: Mapping[str, Any], keys: Sequence[str]) -> Any:
    for key in keys:
        if key in mapping and mapping[key] is not None:
            return mapping[key]
    return None


def manifest_from_dict(data: Mapping[str, Any]) -> Batch:
    """Build a :class:`Batch` from a JSON-friendly manifest mapping.

    The loader accepts the canonical keys and a small set of domain aliases
    (``arrivals``/``records``, ``stations``/``devices``, ``time``/``at``,
    ``size``/``occupancy``, ...).  Outputs may be a list or a name-keyed dict.
    """
    if not isinstance(data, Mapping):
        raise ManifestError('manifest must be a JSON object')
    name = _first(data, ('name', 'batch_name', 'batch_id', 'round_id', 'id')) or 'score-batch'
    cycle_raw = _first(data, ('cycle', 'period', 'beat_cycle'))
    cycle = as_time(cycle_raw, 'cycle') if cycle_raw is not None else None
    defaults: dict[str, Any] = {}
    global_deadline = _first(data, ('deadline', 'due', 'round_deadline'))
    if global_deadline is not None:
        defaults['deadline'] = global_deadline
    global_slots = _first(data, ('time_slots', 'slots', 'slot_times', 'device_slots'))
    if global_slots is not None:
        defaults['slots'] = global_slots
    global_bounds = _first(data, ('bounds', 'limits'))
    if global_bounds is not None:
        defaults['bounds'] = global_bounds
    global_limit = _first(data, ('limit', 'saturation', 'cap'))
    if global_limit is not None:
        defaults['limit'] = global_limit

    outputs_raw = _first(data, ('outputs', 'stations', 'devices', 'lanes'))
    if outputs_raw is None:
        outputs_raw = []
    if isinstance(outputs_raw, Mapping):
        output_entries = [dict(v, name=k) if isinstance(v, Mapping) else {'name': k, 'slots': v}
                          for k, v in outputs_raw.items()]
    elif isinstance(outputs_raw, Sequence) and not isinstance(outputs_raw, (str, bytes)):
        output_entries = list(outputs_raw)
    else:
        raise ManifestError('outputs must be a list or an object keyed by output name')
    outputs: list[OutputDevice] = []
    for entry in output_entries:
        if not isinstance(entry, Mapping):
            raise ManifestError('each output must be an object')
        outputs.append(OutputDevice.from_dict(entry, defaults=defaults))

    items_raw = _first(data, ('items', 'arrivals', 'records', 'samples', 'partial_scores', 'scores'))
    if items_raw is None:
        raise ManifestError('manifest missing item list (accepted keys: items/arrivals/records)')
    if not isinstance(items_raw, Sequence) or isinstance(items_raw, (str, bytes)):
        raise ManifestError('item list must be an array')
    items = tuple(ScoreItem.from_dict(entry) for entry in items_raw)
    return Batch(items=items, outputs=tuple(outputs), name=str(name), cycle=cycle)


def read_manifest(path: str | Path) -> Batch:
    path = Path(path)
    try:
        data = json.loads(path.read_text(encoding='utf-8'))
    except FileNotFoundError as exc:
        raise ManifestError(f'manifest not found: {path}') from exc
    except json.JSONDecodeError as exc:
        raise ManifestError(f'invalid JSON manifest {path}: {exc}') from exc
    return manifest_from_dict(data)


def load_manifest(source: Any) -> Batch:
    """Load a manifest from a path, a text/ binary file-like object or a mapping."""
    if isinstance(source, Batch):
        return source
    if isinstance(source, Mapping):
        return manifest_from_dict(source)
    if isinstance(source, (str, Path)):
        text = Path(source).read_text(encoding='utf-8')
        return manifest_from_dict(json.loads(text))
    if hasattr(source, 'read'):
        raw = source.read()
        if isinstance(raw, bytes):
            raw = raw.decode('utf-8')
        return manifest_from_dict(json.loads(raw))
    raise ManifestError('unsupported manifest source')


# ---------------------------------------------------------------------------
# Schedule, occupancy sweep and solution
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Assignment:
    item_id: Any
    output: str
    seq: int
    slot: Fraction
    slot_index: int


@dataclass(frozen=True)
class Moment:
    time: Fraction
    arrived: tuple[Any, ...]
    arrived_bytes: int
    peak_after_arrival: int
    consumed: tuple[Any, ...]
    consumed_bytes: int
    level_after: int


@dataclass(frozen=True)
class ItemScore:
    id: Any
    output: str
    seq: int
    arrival: Fraction
    value: int
    bytes: int
    slot: Fraction
    acc_before: int
    raw_sum: int
    score: int
    saturated: bool
    clamp: str | None


@dataclass(frozen=True)
class Plan:
    assignments: tuple[Assignment, ...]
    moments: tuple[Moment, ...]
    capacity: int
    peak_time: Fraction
    witness: tuple[Any, ...]
    certificate: Mapping[str, Any] = field(default_factory=dict)

    def map(self) -> Mapping[Any, Assignment]:
        return MappingProxyType({a.item_id: a for a in self.assignments})

    def slot_map(self) -> Mapping[Any, Fraction]:
        return MappingProxyType({a.item_id: a.slot for a in self.assignments})


@dataclass(frozen=True)
class BatchSolution:
    feasible: bool
    reasons: tuple[str, ...] = ()
    plan: Plan | None = None
    scores: tuple[ItemScore, ...] = ()
    final_accumulators: Mapping[str, int] = field(default_factory=dict)
    batch_name: str = 'score-batch'

    @property
    def capacity(self) -> int | None:
        return None if self.plan is None else self.plan.capacity

    @property
    def minimum_capacity(self) -> int | None:
        return self.capacity


def _greedy_assignments(batch: Batch) -> tuple[tuple[Assignment, ...], tuple[str, ...], dict[str, dict[Any, Fraction]]]:
    """Componentwise-earliest ordered slot assignment for every output."""
    assignments: list[Assignment] = []
    reasons: list[str] = []
    earliest_trace: dict[str, dict[Any, Fraction]] = {}
    for out in batch.outputs:
        seq = batch.order_ids(out)
        by_id = {i.id: i for i in batch.items}
        previous: Fraction | None = None
        trace: dict[Any, Fraction] = {}
        output_failed = False
        for position, item_id in enumerate(seq):
            item = by_id[item_id]
            slots = out.slots
            first = bisect_left(slots, item.arrival)
            if previous is not None:
                first = max(first, bisect_right(slots, previous))
            if first >= len(slots):
                reasons.append(
                    f'输出 {out.name!r} 第 {position + 1}/{len(seq)} 项 {item_id!r} '
                    f'（到达时刻 {time_text(item.arrival)}）在到达之后没有未占用的顺序时间槽')
                output_failed = True
                break
            slot = slots[first]
            if out.deadline is not None and slot > out.deadline:
                reasons.append(
                    f'输出 {out.name!r} 第 {position + 1}/{len(seq)} 项 {item_id!r} '
                    f'最早可排槽位 {time_text(slot)} 晚于本轮期限 {time_text(out.deadline)}')
                output_failed = True
                break
            assignments.append(Assignment(item_id, out.name, position, slot, first))
            trace[item_id] = slot
            previous = slot
        if not output_failed:
            earliest_trace[out.name] = trace
    return tuple(assignments), tuple(reasons), earliest_trace


def sweep_occupancy(batch: Batch, slot_times: Mapping[Any, Fraction] | Sequence[Assignment]
                     ) -> tuple[tuple[Moment, ...], int, Fraction | None, tuple[Any, ...]]:
    """Arrival-first occupancy sweep over a chosen item->slot arrangement.

    Returns the moment table, the peak after-arrival occupancy, the first peak
    timestamp and the stable witness item ids covering that peak moment.
    """
    if isinstance(slot_times, Sequence) and slot_times and isinstance(slot_times[0], Assignment):
        slot_map = {a.item_id: a.slot for a in slot_times}  # type: ignore[union-attr]
    elif isinstance(slot_times, Plan):
        slot_map = dict(slot_times.slot_map())
    else:
        slot_map = dict(slot_times)  # type: ignore[arg-type]
    by_id = {i.id: i for i in batch.items}
    missing = [i.id for i in batch.items if i.id not in slot_map]
    if missing:
        raise ManifestError(f'occupancy sweep missing assignments for items: {missing[:5]}')
    events: dict[Fraction, dict[str, list[Any]]] = defaultdict(lambda: {'arrived': [], 'consumed': []})
    for item in batch.items:  # arrival-record order gives stable tie ordering
        events[item.arrival]['arrived'].append(item.id)
        events[slot_map[item.id]]['consumed'].append(item.id)
    moments: list[Moment] = []
    level = 0
    peak = -1
    peak_time: Fraction | None = None
    for timestamp in sorted(events):
        event = events[timestamp]
        arrived = tuple(event['arrived'])
        consumed = tuple(event['consumed'])
        arrived_bytes = sum(by_id[i].bytes for i in arrived)
        consumed_bytes = sum(by_id[i].bytes for i in consumed)
        level += arrived_bytes  # arrivals occupy space first ...
        peak_after = level
        if peak_after > peak:
            peak = peak_after
            peak_time = timestamp
        level -= consumed_bytes  # ... slot firings take items afterwards
        moments.append(Moment(timestamp, arrived, arrived_bytes, peak_after,
                               consumed, consumed_bytes, level))
    witness: tuple[Any, ...] = ()
    if peak_time is not None:
        witness = tuple(i.id for i in batch.items
                         if i.arrival <= peak_time <= slot_map[i.id])
    if not moments:
        peak = 0
    return tuple(moments), peak, peak_time, witness


def accumulate_scores(batch: Batch, slot_map: Mapping[Any, Fraction]) -> tuple[tuple[ItemScore, ...], dict[str, int]]:
    """Walk every output's prescribed order with immediate saturated addition."""
    by_id = {i.id: i for i in batch.items}
    scores: list[ItemScore] = []
    finals: dict[str, int] = {}
    for out in batch.outputs:
        accumulator = 0
        for position, item_id in enumerate(batch.order_ids(out)):
            item = by_id[item_id]
            before = accumulator
            raw = before + item.value
            result, clamp = saturate(raw, out.lower, out.upper)
            scores.append(ItemScore(
                id=item.id, output=out.name, seq=position, arrival=item.arrival,
                value=item.value, bytes=item.bytes, slot=slot_map[item_id],
                acc_before=before, raw_sum=raw, score=result,
                saturated=result != raw, clamp=clamp))
            accumulator = result
        finals[out.name] = accumulator
    return tuple(scores), finals


def _certificate(batch: Batch, assignments: tuple[Assignment, ...],
                 moments: tuple[Moment, ...], capacity: int, peak_time: Fraction,
                 witness: tuple[Any, ...], trace: Mapping[str, Mapping[Any, Fraction]]) -> dict[str, Any]:
    by_id = {i.id: i for i in batch.items}
    witness_bytes = sum(by_id[i].bytes for i in witness)
    earliest = {out_name: {str(iid): time_text(slot) for iid, slot in sorted(t.items(), key=lambda kv: str(kv[0]))}
                for out_name, t in trace.items()}
    return {
        'method': 'componentwise-earliest-slot-dominance',
        'rule': 'each ordered item receives the earliest legal slot; induction makes '
                'every greedy slot no later than the corresponding slot of any legal plan',
        'minimum_capacity': capacity,
        'peak_time': time_text(peak_time) if peak_time is not None else None,
        'witness_item_ids': list(witness),
        'witness_bytes': witness_bytes,
        'witness_proof': 'at the peak timestamp every witness item has arrived and its '
                         'earliest processing slot is not earlier than the peak, so every '
                         'legal arrangement still holds these bytes in the arrival-first peak',
        'earliest_slots': earliest,
        'arrival_first_semantics': True,
        'cross_period_retention': True,
    }


def assemble_solution(batch: Batch, assignments: tuple[Assignment, ...],
                      *, trace: Mapping[str, Mapping[Any, Fraction]] | None = None) -> BatchSolution:
    """Build the full certified solution from a complete assignment tuple."""
    slot_map = {a.item_id: a.slot for a in assignments}
    moments, capacity, peak_time, witness = sweep_occupancy(batch, slot_map)
    scores, finals = accumulate_scores(batch, slot_map)
    if trace is None:
        trace = defaultdict(dict)
        for a in assignments:
            trace[a.output][a.item_id] = a.slot
    certificate = _certificate(batch, assignments, moments, capacity, peak_time, witness, trace)
    plan = Plan(tuple(assignments), moments, capacity, peak_time if peak_time is not None else Fraction(0),
                witness, MappingProxyType(dict(certificate)))
    return BatchSolution(True, (), plan, scores, MappingProxyType(finals), batch.name)


def solve_batch(batch: Batch) -> BatchSolution:
    """Find the minimum shared capacity and its certified earliest arrangement.

    Returns an infeasible :class:`BatchSolution` (``feasible=False`` with
    Chinese reasons) when slots, order, arrivals or deadlines cannot be met.
    """
    assignments, reasons, trace = _greedy_assignments(batch)
    if reasons:
        return BatchSolution(False, tuple(reasons), None, (), MappingProxyType({}), batch.name)
    return assemble_solution(batch, assignments, trace=trace)


# Friendly aliases matching the task vocabulary.
def solve(source: Any) -> BatchSolution:
    """Solve a :class:`Batch`, manifest mapping or manifest path."""
    return solve_batch(load_manifest(source))


# Alternate entry-point names used by downstream replay/check tooling.
solve_score_batch = solve_batch
find_minimum_schedule = solve_batch
schedule_score_batch = solve_batch


def minimum_shared_capacity(source: Any) -> int:
    """Return only the certified minimum shared capacity (raise if infeasible)."""
    solution = solve(source) if not isinstance(source, Batch) else solve_batch(source)
    if not solution.feasible:
        raise InfeasibleBatch(solution.reasons)
    return solution.capacity


def minimum_capacity(source: Any) -> tuple[int, BatchSolution]:
    """Return ``(minimum_shared_capacity, solution)``; raise :class:`InfeasibleBatch`."""
    solution = solve(source) if not isinstance(source, Batch) else solve_batch(source)
    if not solution.feasible:
        raise InfeasibleBatch(solution.reasons)
    return solution.capacity, solution


def run_score_workflow(source: Any, *, audit: bool = True) -> dict[str, Any]:
    """Run solve -> execute -> independent audit in one call.

    Returns a mapping with ``batch``, ``solution``, ``record`` and (when
    requested) ``audit``.  An infeasible list returns ``record=None`` and no
    audit instead of raising, so callers can report 不可行 explicitly.
    """
    batch = load_manifest(source)
    solution = solve_batch(batch)
    if not solution.feasible:
        return {'batch': batch, 'solution': solution, 'record': None, 'audit': None}
    record = execute_batch(batch, solution)
    report = None
    if audit:
        from .score_audit import audit_record
        report = audit_record(batch, record, solution)
    return {'batch': batch, 'solution': solution, 'record': record, 'audit': report}


schedule_batch = solve_batch


# ---------------------------------------------------------------------------
# Execution record
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ExecutionEntry:
    id: Any
    output: str
    seq: int
    arrival: Fraction
    value: int
    bytes: int
    planned_slot: Fraction
    time: Fraction
    acc_before: int
    raw_sum: int
    score: int
    saturated: bool
    clamp: str | None


@dataclass(frozen=True)
class ExecutionRecord:
    batch_name: str
    batch_digest: str
    capacity: int
    peak_time: Fraction
    entries: tuple[ExecutionEntry, ...]
    moments: tuple[Moment, ...]
    final_accumulators: Mapping[str, int]
    signature: str

    def entry_map(self) -> Mapping[Any, ExecutionEntry]:
        return MappingProxyType({e.id: e for e in self.entries})


def _record_signature(batch: Batch, record: ExecutionRecord) -> str:
    payload = {
        'schema': SCHEMA,
        'batch_digest': record.batch_digest,
        'capacity': record.capacity,
        'peak_time': time_text(record.peak_time),
        'entries': [[e.id, e.output, e.seq, time_text(e.arrival), e.value, e.bytes,
                     time_text(e.planned_slot), time_text(e.time), e.acc_before, e.raw_sum,
                     e.score, e.saturated, e.clamp] for e in record.entries],
        'moments': [[time_text(m.time), list(m.arrived), m.arrived_bytes,
                     m.peak_after_arrival, list(m.consumed), m.consumed_bytes, m.level_after]
                    for m in record.moments],
        'final_accumulators': dict(record.final_accumulators),
    }
    return hashlib.sha256(canonical_json(payload).encode('utf-8')).hexdigest()


def execute_batch(batch: Batch, solution: BatchSolution | None = None) -> ExecutionRecord:
    """Materialize the chosen arrangement as the actual per-station execution.

    Every item is accumulated in its output's prescribed order and saturated
    immediately at the device bounds; the delivered score is attached to the
    original sample identity.  The occupancy log applies arrival-first
    semantics and keeps cross-period items in every intervening moment.
    """
    if solution is None:
        solution = solve_batch(batch)
    if not solution.feasible or solution.plan is None:
        raise InfeasibleBatch(solution.reasons)
    score_by_id = {s.id: s for s in solution.scores}
    entries: list[ExecutionEntry] = []
    for assignment in solution.plan.assignments:  # output order then sequence position
        score = score_by_id[assignment.item_id]
        entries.append(ExecutionEntry(
            id=score.id, output=score.output, seq=score.seq, arrival=score.arrival,
            value=score.value, bytes=score.bytes, planned_slot=assignment.slot,
            time=assignment.slot, acc_before=score.acc_before, raw_sum=score.raw_sum,
            score=score.score, saturated=score.saturated, clamp=score.clamp))
    record = ExecutionRecord(
        batch_name=batch.name, batch_digest=batch.digest(),
        capacity=solution.plan.capacity, peak_time=solution.plan.peak_time,
        entries=tuple(entries), moments=solution.plan.moments,
        final_accumulators=MappingProxyType(dict(solution.final_accumulators)), signature='')
    signature = _record_signature(batch, record)
    object.__setattr__(record, 'signature', signature)
    return record


def execute_plan(batch: Batch, assignments: Mapping[Any, Any] | Sequence[Assignment]) -> ExecutionRecord:
    """Execute an externally chosen arrangement (id -> slot time)."""
    if isinstance(assignments, Sequence) and assignments and isinstance(assignments[0], Assignment):
        assignment_tuple = tuple(assignments)  # type: ignore[arg-type]
        slot_map = {a.item_id: a.slot for a in assignment_tuple}
    else:
        slot_map = coerce_assignments(assignments, batch)
        assignment_tuple = tuple(
            Assignment(item_id=i.id, output=i.output,
                        seq=batch.order_ids(_output_of(batch, i.output)).index(i.id),
                        slot=slot_map[i.id], slot_index=-1)
            for i in batch.items)
    moments, capacity, peak_time, _witness = sweep_occupancy(batch, slot_map)
    scores, finals = accumulate_scores(batch, slot_map)
    score_by_id = {s.id: s for s in scores}
    entries = []
    for item in batch.items:
        score = score_by_id[item.id]
        entries.append(ExecutionEntry(
            id=item.id, output=item.output,
            seq=next(s.seq for s in scores if s.id == item.id),
            arrival=item.arrival, value=item.value, bytes=item.bytes,
            planned_slot=slot_map[item.id], time=slot_map[item.id],
            acc_before=score.acc_before, raw_sum=score.raw_sum, score=score.score,
            saturated=score.saturated, clamp=score.clamp))
    record = ExecutionRecord(batch.name, batch.digest(), capacity,
                             peak_time if peak_time is not None else Fraction(0),
                             tuple(entries), moments, MappingProxyType(finals), '')
    object.__setattr__(record, 'signature', _record_signature(batch, record))
    return record


def _output_of(batch: Batch, name: str) -> OutputDevice:
    return next(o for o in batch.outputs if o.name == name)


def coerce_assignments(plan: Any, batch: Batch) -> dict[Any, Fraction]:
    """Normalize a plan/solution/assignment mapping into ``{item_id: slot_time}``."""
    result: dict[Any, Fraction] = {}
    id_index = {_id_key(i.id): i.id for i in batch.items}

    def match_id(raw_id: Any) -> Any:
        key = _id_key(raw_id)
        if key in id_index:
            return id_index[key]
        for item in batch.items:
            if id_equal(item.id, raw_id):
                return item.id
        raise ManifestError(f'plan references unknown item id {raw_id!r}')

    if isinstance(plan, BatchSolution):
        if plan.plan is None:
            raise ManifestError('plan solution is infeasible and has no arrangement')
        return {a.item_id: a.slot for a in plan.plan.assignments}
    if isinstance(plan, Plan):
        return dict(plan.slot_map())
    if isinstance(plan, ExecutionRecord):
        return {e.id: e.time for e in plan.entries}
    if isinstance(plan, Mapping):
        if 'assignments' in plan and isinstance(plan['assignments'], (list, tuple)):
            return coerce_assignments(plan['assignments'], batch)
        if 'plan' in plan and isinstance(plan['plan'], Mapping):
            return coerce_assignments(plan['plan'], batch)
        for raw_id, value in plan.items():
            if isinstance(value, Mapping):
                slot_raw = _first(value, ('slot', 'time', 'at', 'processed_at', 'slot_time'))
                if slot_raw is None:
                    raise ManifestError(f'plan assignment for {raw_id!r} lacks slot/time')
                result[match_id(raw_id)] = as_time(slot_raw, f'plan slot for {raw_id!r}')
            else:
                result[match_id(raw_id)] = as_time(value, f'plan slot for {raw_id!r}')
    elif isinstance(plan, (list, tuple)):
        for entry in plan:
            if isinstance(entry, Assignment):
                result[entry.item_id] = entry.slot
            elif isinstance(entry, Mapping):
                raw_id = _first(entry, ('id', 'item_id', 'identity', 'sample_id'))
                slot_raw = _first(entry, ('slot', 'time', 'at', 'slot_time', 'processed_at'))
                if raw_id is None or slot_raw is None:
                    raise ManifestError('assignment entry needs id and slot/time')
                result[match_id(raw_id)] = as_time(slot_raw, f'plan slot for {raw_id!r}')
            else:
                raise ManifestError('plan assignment entries must be objects')
    else:
        raise ManifestError(f'unsupported plan representation {type(plan)!r}')
    if set(result) != {i.id for i in batch.items}:
        missing = [i.id for i in batch.items if i.id not in result]
        extra = [k for k in result if k not in {i.id for i in batch.items}]
        raise ManifestError(f'plan must cover every item exactly once (missing={missing}, extra={extra})')
    return result


# ---------------------------------------------------------------------------
# Serialization
# ---------------------------------------------------------------------------

def moment_to_dict(moment: Moment) -> dict[str, Any]:
    return {
        'time': time_text(moment.time),
        'arrived': list(moment.arrived),
        'arrived_bytes': moment.arrived_bytes,
        'peak_after_arrival': moment.peak_after_arrival,
        'consumed': list(moment.consumed),
        'consumed_bytes': moment.consumed_bytes,
        'level_after': moment.level_after,
    }


def assignment_to_dict(assignment: Assignment) -> dict[str, Any]:
    return {'id': assignment.item_id, 'output': assignment.output, 'seq': assignment.seq,
            'slot': time_text(assignment.slot), 'slot_index': assignment.slot_index}


def score_to_dict(score: ItemScore) -> dict[str, Any]:
    return {'id': score.id, 'output': score.output, 'seq': score.seq,
            'arrival': time_text(score.arrival), 'value': score.value, 'bytes': score.bytes,
            'slot': time_text(score.slot), 'acc_before': score.acc_before,
            'raw_sum': score.raw_sum, 'score': score.score,
            'saturated': score.saturated, 'clamp': score.clamp}


def entry_to_dict(entry: ExecutionEntry) -> dict[str, Any]:
    return {'id': entry.id, 'output': entry.output, 'seq': entry.seq,
            'arrival': time_text(entry.arrival), 'value': entry.value, 'bytes': entry.bytes,
            'planned_slot': time_text(entry.planned_slot), 'time': time_text(entry.time),
            'acc_before': entry.acc_before, 'raw_sum': entry.raw_sum, 'score': entry.score,
            'saturated': entry.saturated, 'clamp': entry.clamp}


def batch_to_dict(batch: Batch) -> dict[str, Any]:
    return {'schema': SCHEMA, 'name': batch.name,
            'cycle': time_text(batch.cycle) if batch.cycle is not None else None,
            'outputs': [o.to_dict() for o in batch.outputs],
            'items': [i.to_dict() for i in batch.items]}


def solution_to_dict(solution: BatchSolution) -> dict[str, Any]:
    if not solution.feasible or solution.plan is None:
        return {'schema': SCHEMA, 'kind': 'score_batch_solution', 'feasible': False,
                'name': solution.batch_name, 'minimum_capacity': None, 'reasons': list(solution.reasons)}
    plan = solution.plan
    return {
        'schema': SCHEMA,
        'kind': 'score_batch_solution',
        'feasible': True,
        'name': solution.batch_name,
        'minimum_capacity': plan.capacity,
        'capacity': plan.capacity,
        'peak_time': time_text(plan.peak_time),
        'reasons': [],
        'plan': {
            'assignments': [assignment_to_dict(a) for a in plan.assignments],
            'moments': [moment_to_dict(m) for m in plan.moments],
            'certificate': dict(plan.certificate),
        },
        'scores': [score_to_dict(s) for s in solution.scores],
        'score_by_id': {str(s.id): s.score for s in solution.scores},
        'final_accumulators': dict(solution.final_accumulators),
    }


def record_to_dict(record: ExecutionRecord) -> dict[str, Any]:
    return {
        'schema': SCHEMA,
        'kind': 'score_execution_record',
        'batch_name': record.batch_name,
        'batch_digest': record.batch_digest,
        'capacity': record.capacity,
        'peak_time': time_text(record.peak_time),
        'entries': [entry_to_dict(e) for e in record.entries],
        'moments': [moment_to_dict(m) for m in record.moments],
        'final_accumulators': dict(record.final_accumulators),
        'signature': record.signature,
    }


# ---------------------------------------------------------------------------
# Reconciliation and sharding
# ---------------------------------------------------------------------------

def _slot_text_map(solution: BatchSolution) -> dict[Any, str]:
    if solution.plan is None:
        return {}
    return {a.item_id: time_text(a.slot) for a in solution.plan.assignments}


def solutions_equal(left: BatchSolution, right: BatchSolution) -> bool:
    return not reconcile(left, right)


def reconcile(left: BatchSolution, right: BatchSolution) -> list[str]:
    """Return human-readable differences between centralized and sharded results."""
    differences: list[str] = []
    if left.feasible != right.feasible:
        differences.append(f'feasibility differs: {left.feasible} vs {right.feasible}')
        return differences
    if not left.feasible:
        if tuple(left.reasons) != tuple(right.reasons):
            differences.append(f'infeasibility reasons differ: {left.reasons} vs {right.reasons}')
        return differences
    if left.capacity != right.capacity:
        differences.append(f'minimum capacity differs: {left.capacity} vs {right.capacity}')
    left_slots = _slot_text_map(left)
    right_slots = _slot_text_map(right)
    for item_id in sorted(set(left_slots) | set(right_slots), key=str):
        if left_slots.get(item_id) != right_slots.get(item_id):
            differences.append(f'slot for item {item_id!r}: {left_slots.get(item_id)} vs {right_slots.get(item_id)}')
    left_scores = {s.id: s.score for s in left.scores}
    right_scores = {s.id: s.score for s in right.scores}
    for item_id in sorted(set(left_scores) | set(right_scores), key=str):
        if left_scores.get(item_id) != right_scores.get(item_id):
            differences.append(f'delivered score for {item_id!r}: {left_scores.get(item_id)} vs {right_scores.get(item_id)}')
    if dict(left.final_accumulators) != dict(right.final_accumulators):
        differences.append(
            f'final accumulators differ: {dict(left.final_accumulators)} vs {dict(right.final_accumulators)}')
    left_moments = [(time_text(m.time), m.peak_after_arrival, m.level_after) for m in left.plan.moments]
    right_moments = [(time_text(m.time), m.peak_after_arrival, m.level_after) for m in right.plan.moments]
    if left_moments != right_moments:
        differences.append('occupancy moment tables differ')
    return differences


def contiguous_groups(names: Sequence[str], shard_count: int) -> tuple[tuple[str, ...], ...]:
    """Split output names into ``shard_count`` contiguous, order-preserving groups."""
    if shard_count < 1:
        raise ManifestError('shard count must be positive')
    names = tuple(names)
    count = min(shard_count, len(names)) if names else shard_count
    count = max(count, 1)
    groups: list[tuple[str, ...]] = []
    base, extra = divmod(len(names), count)
    start = 0
    for index in range(count):
        size = base + (1 if index < extra else 0)
        groups.append(names[start:start + size])
        start += size
    return tuple(groups)


def hash_groups(names: Sequence[str], shard_count: int) -> tuple[tuple[str, ...], ...]:
    """Stable sha256 partitioning of whole outputs into shards."""
    if shard_count < 1:
        raise ManifestError('shard count must be positive')
    buckets: list[list[str]] = [[] for _ in range(shard_count)]
    for name in names:
        digest = int(hashlib.sha256(name.encode('utf-8')).hexdigest(), 16)
        buckets[digest % shard_count].append(name)
    return tuple(tuple(bucket) for bucket in buckets)


@dataclass(frozen=True)
class ShardResult:
    groups: tuple[tuple[str, ...], ...]
    shard_solutions: tuple[BatchSolution, ...]
    merged: BatchSolution
    differences: tuple[str, ...]
    consistent: bool


def solve_sharded(batch: Batch, shard_count: int = 2, *,
                  groups: Sequence[Sequence[str]] | None = None,
                  strategy: str = 'contiguous') -> ShardResult:
    """Solve the same arrival list with outputs partitioned into shards.

    Each shard owns complete outputs (their orders and slots), so per-output
    schedules and saturated scores are independent.  The shard arrangements
    are merged into one shared-pool sweep; the result must equal the
    centralized accounting exactly.
    """
    names = [o.name for o in batch.outputs]
    if groups is None:
        if strategy == 'hash':
            group_tuple = hash_groups(names, shard_count)
        elif strategy == 'contiguous':
            group_tuple = contiguous_groups(names, shard_count)
        else:
            raise ManifestError(f'unknown sharding strategy {strategy!r}')
    else:
        group_tuple = tuple(tuple(g) for g in groups)
        flattened = [name for group in group_tuple for name in group]
        if sorted(flattened) != sorted(names) or len(flattened) != len(set(flattened)):
            raise ManifestError('shard groups must partition every output exactly once')
    shard_solutions: list[BatchSolution] = []
    merged_assignments: list[Assignment] = []
    all_reasons: list[str] = []
    for group in group_tuple:
        group_set = set(group)
        sub_outputs = tuple(o for o in batch.outputs if o.name in group_set)
        sub_items = tuple(i for i in batch.items if i.output in group_set)
        sub_batch = Batch(sub_items, sub_outputs, name=f'{batch.name}#shard', cycle=batch.cycle)
        solution = solve_batch(sub_batch)
        shard_solutions.append(solution)
        if not solution.feasible:
            all_reasons.extend(f'[shard {list(group)}] {reason}' for reason in solution.reasons)
        else:
            merged_assignments.extend(solution.plan.assignments)  # type: ignore[union-attr]
    if all_reasons:
        merged = BatchSolution(False, tuple(all_reasons), None, (), MappingProxyType({}), batch.name)
        return ShardResult(group_tuple, tuple(shard_solutions), merged, tuple(all_reasons), False)
    merged_solution = assemble_solution(batch, tuple(merged_assignments))
    centralized = solve_batch(batch)
    differences = tuple(reconcile(centralized, merged_solution))
    return ShardResult(group_tuple, tuple(shard_solutions), merged_solution, differences, not differences)


def shard_consistency(batch: Batch, shard_count: int = 2, *,
                       groups: Sequence[Sequence[str]] | None = None) -> dict[str, Any]:
    """JSON-friendly shard-vs-centralized consistency report."""
    result = solve_sharded(batch, shard_count, groups=groups)
    centralized = solve_batch(batch)
    return {
        'consistent': result.consistent,
        'shard_count': len(result.groups),
        'groups': [list(g) for g in result.groups],
        'centralized_capacity': centralized.capacity if centralized.feasible else None,
        'sharded_capacity': result.merged.capacity if result.merged.feasible else None,
        'centralized_scores': {str(s.id): s.score for s in centralized.scores},
        'sharded_scores': {str(s.id): s.score for s in result.merged.scores},
        'differences': list(result.differences),
        'shard_feasible': [s.feasible for s in result.shard_solutions],
    }


# ---------------------------------------------------------------------------
# Canonical demonstration batch (hand-verified semantics)
# ---------------------------------------------------------------------------

def demo_batch() -> Batch:
    """Deterministic three-output batch exercising ties, cross-period retention,
    an order/arrival mismatch and signed saturation in both directions."""
    outputs = (
        OutputDevice('A', slots=(2, 4, 6, 8, 10, 12),
                     order=('A-01', 'A-02', 'A-03', 'A-04'),
                     deadline=Fraction(12), lower=-10, upper=10),
        OutputDevice('B', slots=(0, 6, 12, 14),
                     order=('B-01', 'B-02', 'B-03', 'B-04'),
                     deadline=Fraction(14), lower=0, upper=25),
        OutputDevice('C', slots=(1, 2, 4, 8, 16),
                     order=('C-02', 'C-01', 'C-03'),
                     deadline=Fraction(16), lower=-50, upper=50),
    )
    items = (
        # Output A: saturation +17 -> 10 and -20 -> -10.
        ScoreItem('A-01', 'A', Fraction(1), 8, 4),
        ScoreItem('A-02', 'A', Fraction(3), 9, 6),
        ScoreItem('A-03', 'A', Fraction(7), -30, 2),
        ScoreItem('A-04', 'A', Fraction(9), 5, 8),
        # Output B: sparse slots force B-03 to be retained across periods;
        # t=5 has two simultaneous arrivals while B-03 is staged.
        ScoreItem('B-01', 'B', Fraction(0), 10, 10),
        ScoreItem('B-02', 'B', Fraction(5), 20, 20),
        ScoreItem('B-03', 'B', Fraction(1), -5, 30),
        ScoreItem('B-04', 'B', Fraction(5), 7, 5),
        # Output C: prescribed order puts C-02 (arrives t=2) before C-01
        # (arrives t=1); scores therefore follow the output order, not arrival.
        ScoreItem('C-01', 'C', Fraction(1), 3, 7),
        ScoreItem('C-02', 'C', Fraction(2), 4, 13),
        ScoreItem('C-03', 'C', Fraction(8), -1, 3),
    )
    return Batch(items=items, outputs=outputs, name='demo-shared-score-batch', cycle=Fraction(4))
