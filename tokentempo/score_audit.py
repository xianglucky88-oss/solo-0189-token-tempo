"""Independent offline verification of score-batch execution records.

The auditor is the duty officer's replay check: it independently obtains the
same arrival list (a :class:`~tokentempo.score_batch.Batch`), the device
description (output orders, slots, deadlines, saturation bounds) and the
chosen arrangement, then reconciles the *actual execution record* without
trusting the record's self-reported peaks or accumulated values.

It recomputes, on its own code path:

* legality of the chosen arrangement (arrival <= slot, prescribed order with
  strictly increasing per-output slots, one item per slot per output,
  deadline);
* record coverage -- missing items (漏项), duplicate consumption (重复取用),
  unknown ids and actual-vs-planned slot deviations;
* every arrival-first occupancy peak from the record's actual firing times,
  including same-instant arrival/consumption ties and items retained across
  periods; underreported or otherwise mismatched peaks are failures;
* every per-item accumulator transition along the prescribed order with
  immediate device saturation -- false intermediate or delivered saturated
  values are failures;
* the independent minimum shared capacity via a separate earliest-schedule
  and closed-interval peak computation.

Every problem is reported as a structured :class:`AuditFailure` with a stable
ASCII ``code`` and a Chinese explanation; :attr:`AuditReport.ok` is ``False``
for any discrepancy.  The legacy scoreless replay flow
(:func:`tokentempo.replay_audit.check`) is untouched and remains usable.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from fractions import Fraction
from pathlib import Path
from typing import Any, Mapping, Sequence

from .replay_audit import check as legacy_inventory_check
from .score_batch import (
    Batch, ExecutionRecord, ManifestError, ScoreItem,
    as_int, as_time, coerce_assignments, id_equal, saturate, time_text,
    record_to_dict, _record_signature,
)

__all__ = [
    'AuditFailure', 'AuditReport', 'audit_record', 'audit_file',
    'independent_minimum_capacity', 'recompute_record_occupancy',
    'parse_record_dict', 'legacy_replay_check',
]


# Stable failure codes (also used by the CLI and by downstream checks).
PLAN_INVALID = 'PLAN_INVALID'
PLAN_SLOT_NOT_ALLOWED = 'PLAN_SLOT_NOT_ALLOWED'
PLAN_ARRIVAL_AFTER_SLOT = 'PLAN_ARRIVAL_AFTER_SLOT'
PLAN_ORDER_VIOLATION = 'PLAN_ORDER_VIOLATION'
PLAN_SLOT_DOUBLE_BOOKED = 'PLAN_SLOT_DOUBLE_BOOKED'
PLAN_DEADLINE_VIOLATION = 'PLAN_DEADLINE_VIOLATION'
PLAN_ITEM_UNKNOWN = 'PLAN_ITEM_UNKNOWN'
PLAN_CAPACITY_MISMATCH = 'PLAN_CAPACITY_MISMATCH'
PLAN_MOMENT_MISMATCH = 'PLAN_MOMENT_MISMATCH'

RECORD_MISSING_ITEM = 'RECORD_MISSING_ITEM'
RECORD_DUPLICATE_ITEM = 'RECORD_DUPLICATE_ITEM'
RECORD_ENTRY_UNKNOWN = 'RECORD_ENTRY_UNKNOWN'
RECORD_FIELD_INVALID = 'RECORD_FIELD_INVALID'
RECORD_TIME_MISMATCH = 'RECORD_TIME_MISMATCH'

PEAK_UNDERREPORTED = 'PEAK_UNDERREPORTED'
PEAK_OVERREPORTED = 'PEAK_OVERREPORTED'
PEAK_MISMATCH = 'PEAK_MISMATCH'
MOMENT_MISMATCH = 'MOMENT_MISMATCH'
MOMENT_MISSING = 'MOMENT_MISSING'
MOMENT_UNKNOWN_TIME = 'MOMENT_UNKNOWN_TIME'
CAPACITY_MISMATCH = 'CAPACITY_MISMATCH'

SATURATION_MISMATCH = 'SATURATION_MISMATCH'
SCORE_MISMATCH = 'SCORE_MISMATCH'
FINAL_ACCUMULATOR_MISMATCH = 'FINAL_ACCUMULATOR_MISMATCH'

NOT_MINIMAL = 'NOT_MINIMAL'
SIGNATURE_MISMATCH = 'SIGNATURE_MISMATCH'
AUDIT_INPUT_INVALID = 'AUDIT_INPUT_INVALID'
LEGACY_REPLAY_FAILED = 'LEGACY_REPLAY_FAILED'


@dataclass(frozen=True)
class AuditFailure:
    code: str
    message: str
    details: Mapping[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {'code': self.code, 'message': self.message, 'details': dict(self.details)}


@dataclass(frozen=True)
class AuditReport:
    ok: bool
    failures: tuple[AuditFailure, ...]
    checks: Mapping[str, Any]
    recomputed_capacity: int | None = None
    reported_capacity: int | None = None
    minimum_capacity: int | None = None
    recomputed_scores: Mapping[str, int] = field(default_factory=dict)
    recomputed_peaks: Mapping[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            'ok': self.ok,
            'verdict': '核对通过' if self.ok else '核对失败',
            'failures': [f.to_dict() for f in self.failures],
            'checks': dict(self.checks),
            'recomputed_capacity': self.recomputed_capacity,
            'reported_capacity': self.reported_capacity,
            'minimum_capacity': self.minimum_capacity,
            'recomputed_scores': dict(self.recomputed_scores),
            'recomputed_peaks': dict(self.recomputed_peaks),
        }

    def raise_if_failed(self) -> None:
        if not self.ok:
            raise AuditFailed(self)


class AuditFailed(RuntimeError):
    def __init__(self, report: AuditReport):
        self.report = report
        codes = ', '.join(f.code for f in report.failures)
        super().__init__(f'score execution audit failed: {codes}')


# ---------------------------------------------------------------------------
# Defensive record view
# ---------------------------------------------------------------------------

_ENTRY_ID_KEYS = ('id', 'item_id', 'identity', 'sample_id', 'sample')
_ENTRY_TIME_KEYS = ('time', 'processed_at', 'actual_time', 'fired_at', 'slot', 'slot_time', 'at')
_ENTRY_SCORE_KEYS = ('score', 'delivered', 'delivered_score', 'result_score', 'final_score')
_ENTRY_BEFORE_KEYS = ('acc_before', 'accumulator_before', 'before', 'accumulator_before_value')
_ENTRY_RAW_KEYS = ('raw_sum', 'raw', 'pre_saturation', 'raw_value')
_MOMENT_TIME_KEYS = ('time', 'timestamp', 'at', 'tick')
_MOMENT_PEAK_KEYS = ('peak_after_arrival', 'peak', 'occupancy_peak', 'peak_bytes', 'reported_peak')
_RECORD_ENTRIES_KEYS = ('entries', 'executions', 'firings', 'results', 'item_records')
_RECORD_MOMENTS_KEYS = ('moments', 'timeline', 'occupancy_timeline', 'occupancy')
_RECORD_CAPACITY_KEYS = ('capacity', 'peak_capacity', 'reported_capacity', 'minimum_capacity')


def _pick(mapping: Mapping[str, Any], keys: Sequence[str]) -> Any:
    for key in keys:
        if key in mapping and mapping[key] is not None:
            return mapping[key]
    return None


def _match_item(batch: Batch, raw_id: Any) -> ScoreItem | None:
    for item in batch.items:
        if id_equal(item.id, raw_id):
            return item
    return None


def _parse_moment(row: Mapping[str, Any]) -> _MomentView:
    time_raw = _pick(row, _MOMENT_TIME_KEYS)
    time = None
    if time_raw is not None:
        try:
            time = as_time(time_raw, 'moment time')
        except ManifestError:
            time = None
    peak_raw = _pick(row, _MOMENT_PEAK_KEYS)
    peak = None
    if peak_raw is not None:
        try:
            peak = as_int(peak_raw, 'moment peak')
        except ManifestError:
            peak = None
    return _MomentView(row, time, peak)


@dataclass
class _EntryView:
    raw: Mapping[str, Any]
    item: ScoreItem | None
    time: Fraction | None
    time_error: str | None = None

    @property
    def id(self) -> Any:
        return None if self.item is None else self.item.id

    def field(self, keys: Sequence[str]) -> Any:
        return _pick(self.raw, keys)


@dataclass
class _MomentView:
    raw: Mapping[str, Any]
    time: Fraction | None
    peak: int | None


class _RecordView:
    """Defensive parsed view of an execution record mapping."""

    def __init__(self, record: Any, batch: Batch):
        self.raw_record: Mapping[str, Any] = record if isinstance(record, Mapping) else {}
        self.signature = self.raw_record.get('signature') if isinstance(record, Mapping) else None
        self.reported_capacity = self._parse_capacity(_pick(self.raw_record, _RECORD_CAPACITY_KEYS))
        self.final_raw = _pick(self.raw_record, ('final_accumulators', 'final', 'totals'))
        self.entries: list[_EntryView] = []
        entries_raw = _pick(self.raw_record, _RECORD_ENTRIES_KEYS)
        if entries_raw is not None:
            if not isinstance(entries_raw, Sequence) or isinstance(entries_raw, (str, bytes)):
                raise AuditInputInvalid('record entries must be an array')
            for row in entries_raw:
                if isinstance(row, ExecutionRecord):
                    row = record_to_dict(row)
                if not isinstance(row, Mapping):
                    self.entries.append(_EntryView(dict(), None, None, 'entry is not an object'))
                    continue
                raw_id = _pick(row, _ENTRY_ID_KEYS)
                item = _match_item(batch, raw_id) if raw_id is not None else None
                time_raw = _pick(row, _ENTRY_TIME_KEYS)
                when = None
                time_error = None
                if time_raw is None:
                    time_error = 'missing actual time'
                else:
                    try:
                        when = as_time(time_raw, f'entry {raw_id!r} time')
                    except ManifestError as exc:
                        time_error = str(exc)
                self.entries.append(_EntryView(row, item, when, time_error))
        self.moments: list[_MomentView] = []
        moments_raw = _pick(self.raw_record, _RECORD_MOMENTS_KEYS)
        if moments_raw is not None:
            if isinstance(moments_raw, Sequence) and not isinstance(moments_raw, (str, bytes)):
                for row in moments_raw:
                    if isinstance(row, Mapping):
                        self.moments.append(_parse_moment(row))

    @staticmethod
    def _parse_capacity(value: Any) -> int | None:
        if value is None:
            return None
        try:
            return as_int(value, 'reported capacity')
        except ManifestError:
            return None


class AuditInputInvalid(ValueError):
    pass


def _view_record(batch: Batch, record: Any) -> _RecordView:
    return _RecordView(record, batch)


# ---------------------------------------------------------------------------
# Independent computations
# ---------------------------------------------------------------------------

def independent_minimum_capacity(batch: Batch
                                 ) -> tuple[int | None, dict[Any, Fraction] | None, Fraction | None, list[str]]:
    """Separate greedy + closed-interval peak; returns ``(C, slots, peak_t, reasons)``."""
    by_id = {i.id: i for i in batch.items}
    slot_of: dict[Any, Fraction] = {}
    reasons: list[str] = []
    for out in batch.outputs:
        previous: Fraction | None = None
        for position, item_id in enumerate(batch.order_ids(out)):
            item = by_id[item_id]
            candidates = [s for s in out.slots
                          if s >= item.arrival and (previous is None or s > previous)
                          and (out.deadline is None or s <= out.deadline)]
            if not candidates:
                reasons.append(
                    f'独立核算：输出 {out.name!r} 第 {position + 1} 项 {item_id!r} 无合法槽位')
                return None, None, None, reasons
            chosen = min(candidates)
            slot_of[item_id] = chosen
            previous = chosen
    times = sorted({i.arrival for i in batch.items} | set(slot_of.values()))
    peak = 0
    peak_time: Fraction | None = None
    for timestamp in times:
        occupancy = sum(item.bytes for item in batch.items
                        if item.arrival <= timestamp <= slot_of[item.id])
        if occupancy > peak:
            peak = occupancy
            peak_time = timestamp
    return peak, slot_of, peak_time, reasons


def recompute_record_occupancy(batch: Batch, entries: Sequence[_EntryView] | Sequence[Mapping[str, Any]]
                               ) -> tuple[list[dict[str, Any]], int, Fraction | None]:
    """Independently sweep the ACTUAL record occurrences with arrival-first order."""
    by_id = {i.id: i for i in batch.items}
    parsed: list[tuple[ScoreItem | None, Fraction, Any]] = []
    for entry in entries:
        if isinstance(entry, _EntryView):
            item, when, raw_id = entry.item, entry.time, entry.id
        else:
            raw_id = _pick(entry, _ENTRY_ID_KEYS)
            item = _match_item(batch, raw_id) if raw_id is not None else None
            when_raw = _pick(entry, _ENTRY_TIME_KEYS)
            when = as_time(when_raw, 'record entry time') if when_raw is not None else None
        if when is not None:
            parsed.append((item, when, raw_id))
    arrival_at: dict[Fraction, list[Any]] = defaultdict(list)
    for item in batch.items:
        arrival_at[item.arrival].append(item.id)
    consumed_at: dict[Fraction, list[Any]] = defaultdict(list)
    for item, when, raw_id in parsed:
        consumed_at[when].append(item.id if item is not None else raw_id)
    times = sorted(set(arrival_at) | set(consumed_at))
    moments: list[dict[str, Any]] = []
    level = 0
    peak = -1
    peak_time: Fraction | None = None
    for timestamp in times:
        arrived = tuple(arrival_at.get(timestamp, ()))
        consumed = tuple(consumed_at.get(timestamp, ()))
        arrived_bytes = sum(by_id[i].bytes for i in arrived)
        consumed_bytes = sum(by_id.get(i).bytes if i in by_id else 0 for i in consumed)
        level += arrived_bytes
        peak_after = level
        if peak_after > peak:
            peak = peak_after
            peak_time = timestamp
        level -= consumed_bytes
        moments.append({
            'time': timestamp, 'arrived': arrived, 'arrived_bytes': arrived_bytes,
            'peak_after_arrival': peak_after, 'consumed': consumed,
            'consumed_bytes': consumed_bytes, 'level_after': level,
        })
    if not moments:
        peak = 0
    return moments, peak, peak_time


# ---------------------------------------------------------------------------
# Arrangement legality (independent check)
# ---------------------------------------------------------------------------

def validate_arrangement(batch: Batch, slot_times: Mapping[Any, Fraction],
                         failures: list[AuditFailure], *, source: str = 'arrangement') -> None:
    by_id = {i.id: i for i in batch.items}
    known = set(by_id)
    for raw_id in slot_times:
        if raw_id not in known and not any(id_equal(raw_id, i) for i in batch.items):
            failures.append(AuditFailure(
                PLAN_ITEM_UNKNOWN, f'{source} 引用了到达清单中不存在的样本身份 {raw_id!r}',
                {'id': raw_id}))
    for out in batch.outputs:
        seq = batch.order_ids(out)
        out_items = {i.id: i for i in batch.items if i.output == out.name}
        used_slots: dict[Fraction, Any] = {}
        previous: Fraction | None = None
        for position, item_id in enumerate(seq):
            item = out_items.get(item_id)
            if item is None:
                failures.append(AuditFailure(
                    PLAN_ITEM_UNKNOWN,
                    f'输出 {out.name!r} 的累加顺序包含不属于该输出的身份 {item_id!r}',
                    {'output': out.name, 'id': item_id}))
                continue
            slot = slot_times.get(item_id)
            if slot is None:
                # identity-key fallback for int/str plan keys
                match = next((iid for iid in slot_times if id_equal(iid, item_id)), None)
                slot = slot_times[match] if match is not None else None
            if slot is None:
                continue  # coverage failure reported elsewhere
            if slot not in out.slots:
                failures.append(AuditFailure(
                    PLAN_SLOT_NOT_ALLOWED,
                    f'项 {item_id!r} 被排到输出 {out.name!r} 不可执行的时间槽 {time_text(slot)}'
                    f'（允许 {[time_text(s) for s in out.slots]}）',
                    {'id': item_id, 'output': out.name, 'slot': time_text(slot)}))
            if slot < item.arrival:
                failures.append(AuditFailure(
                    PLAN_ARRIVAL_AFTER_SLOT,
                    f'项 {item_id!r} 到达时刻 {time_text(item.arrival)} 晚于取用槽位 {time_text(slot)}',
                    {'id': item_id, 'arrival': time_text(item.arrival), 'slot': time_text(slot)}))
            if previous is not None and slot <= previous:
                failures.append(AuditFailure(
                    PLAN_ORDER_VIOLATION,
                    f'输出 {out.name!r} 第 {position + 1} 项 {item_id!r} 槽位 {time_text(slot)} '
                    f'未严格晚于顺序前项槽位 {time_text(previous)}，破坏累加顺序',
                    {'output': out.name, 'id': item_id, 'slot': time_text(slot),
                     'previous_slot': time_text(previous)}))
            if slot in used_slots:
                failures.append(AuditFailure(
                    PLAN_SLOT_DOUBLE_BOOKED,
                    f'输出 {out.name!r} 的时间槽 {time_text(slot)} 被 {used_slots[slot]!r} 和 '
                    f'{item_id!r} 同时占用（每槽至多一项）',
                    {'output': out.name, 'slot': time_text(slot)}))
            else:
                used_slots[slot] = item_id
            if out.deadline is not None and slot > out.deadline:
                failures.append(AuditFailure(
                    PLAN_DEADLINE_VIOLATION,
                    f'项 {item_id!r} 的槽位 {time_text(slot)} 超过输出 {out.name!r} 本轮期限 '
                    f'{time_text(out.deadline)}',
                    {'id': item_id, 'slot': time_text(slot), 'deadline': time_text(out.deadline)}))
            previous = slot


def _extract_plan_claim(plan: Any) -> tuple[int | None, list[Mapping[str, Any]] | None]:
    if isinstance(plan, Mapping):
        capacity = _pick(plan, ('minimum_capacity', 'capacity', 'reported_capacity'))
        cap = None
        if capacity is not None:
            try:
                cap = as_int(capacity, 'plan capacity')
            except ManifestError:
                cap = None
        moments = None
        inner = plan.get('plan')
        if isinstance(inner, Mapping) and isinstance(inner.get('moments'), Sequence):
            moments = inner['moments']
        elif isinstance(plan.get('moments'), Sequence):
            moments = plan['moments']
        return cap, moments
    return None, None


def parse_record_dict(data: Mapping[str, Any]) -> ExecutionRecord:
    """Parse a canonical record JSON mapping back into an :class:`ExecutionRecord`."""
    from .score_batch import ExecutionEntry, Moment  # local import avoids cycle noise
    entries = []
    for row in data.get('entries', []):
        entries.append(ExecutionEntry(
            id=row['id'], output=row['output'], seq=row['seq'],
            arrival=as_time(row['arrival'], 'entry arrival'), value=as_int(row['value'], 'value'),
            bytes=as_int(row['bytes'], 'bytes'),
            planned_slot=as_time(row.get('planned_slot', row['time']), 'planned slot'),
            time=as_time(row['time'], 'entry time'),
            acc_before=as_int(row['acc_before'], 'acc_before'),
            raw_sum=as_int(row['raw_sum'], 'raw_sum'), score=as_int(row['score'], 'score'),
            saturated=bool(row.get('saturated', False)), clamp=row.get('clamp')))
    moments = []
    for row in data.get('moments', []):
        moments.append(Moment(
            time=as_time(row['time'], 'moment time'), arrived=tuple(row.get('arrived', ())),
            arrived_bytes=as_int(row.get('arrived_bytes', 0), 'arrived_bytes'),
            peak_after_arrival=as_int(row['peak_after_arrival'], 'peak'),
            consumed=tuple(row.get('consumed', ())),
            consumed_bytes=as_int(row.get('consumed_bytes', 0), 'consumed_bytes'),
            level_after=as_int(row.get('level_after', 0), 'level_after')))
    finals = dict(data.get('final_accumulators', {}))
    return ExecutionRecord(
        batch_name=data.get('batch_name', ''), batch_digest=data.get('batch_digest', ''),
        capacity=as_int(data['capacity'], 'record capacity'),
        peak_time=as_time(data.get('peak_time', 0), 'record peak time'),
        entries=tuple(entries), moments=tuple(moments),
        final_accumulators=finals, signature=data.get('signature', ''))


# ---------------------------------------------------------------------------
# Main audit entry point
# ---------------------------------------------------------------------------

def audit_record(batch: Batch, record: Any, plan: Any = None, *,
                  check_minimality: bool = True, verify_signature: bool = True) -> AuditReport:
    """Independently verify an execution record against the batch and arrangement."""
    failures: list[AuditFailure] = []
    checks: dict[str, Any] = {
        'items': len(batch.items), 'outputs': len(batch.outputs),
        'entries_observed': 0, 'moments_reported': 0, 'scores_checked': 0,
        'arrangement_source': 'record' if plan is None else 'provided_plan',
    }
    record_object = record if isinstance(record, ExecutionRecord) else None
    record_for_view = record_to_dict(record_object) if record_object is not None else record
    try:
        view = _view_record(batch, record_for_view)
    except AuditInputInvalid as exc:
        return AuditReport(False, (AuditFailure(AUDIT_INPUT_INVALID, f'执行记录无法读取: {exc}'),),
                           checks, None, None, None)

    # --- chosen arrangement (may be supplied as solution/plan/mapping) --------
    plan_slots: dict[Any, Fraction] | None = None
    plan_claim_capacity: int | None = None
    plan_claim_moments: list[Mapping[str, Any]] | None = None
    if plan is not None:
        try:
            plan_slots = coerce_assignments(plan, batch)
        except ManifestError as exc:
            failures.append(AuditFailure(PLAN_INVALID,
                                         f'所选安排无法解析或未完整覆盖到达清单: {exc}', {}))
        plan_claim_capacity, plan_claim_moments = _extract_plan_claim(plan)
        if plan_slots is not None:
            validate_arrangement(batch, plan_slots, failures, source='所选安排')

    # --- entry coverage and duplicate/unknown detection ----------------------
    occurrences: dict[Any, list[_EntryView]] = defaultdict(list)
    for entry in view.entries:
        checks['entries_observed'] += 1
        if entry.item is None:
            failures.append(AuditFailure(
                RECORD_ENTRY_UNKNOWN,
                f'实际记录包含到达清单之外的样本身份 {entry.field(_ENTRY_ID_KEYS)!r}（疑似伪造/串批）',
                {'id': entry.field(_ENTRY_ID_KEYS)}))
            continue
        occurrences[entry.id].append(entry)
        if entry.time is None:
            failures.append(AuditFailure(
                RECORD_FIELD_INVALID,
                f'项 {entry.id!r} 的实际取用时刻缺失或不可解析: {entry.time_error}',
                {'id': entry.id}))
    for item in batch.items:
        if item.id not in occurrences:
            failures.append(AuditFailure(
                RECORD_MISSING_ITEM,
                f'实际记录漏项：样本 {item.id!r}（输出 {item.output}，到达 {time_text(item.arrival)}）'
                f'没有任何取用记录',
                {'id': item.id, 'output': item.output}))
    for item_id, rows in occurrences.items():
        if len(rows) > 1:
            failures.append(AuditFailure(
                RECORD_DUPLICATE_ITEM,
                f'实际记录重复取用：样本 {item_id!r} 出现 {len(rows)} 条取用记录，'
                f'每项至多取用一次',
                {'id': item_id, 'occurrences': len(rows),
                 'times': [time_text(r.time) if r.time is not None else None for r in rows]}))

    # Actual times used for the independent occupancy recomputation.
    actual_slots: dict[Any, Fraction] = {}
    for item_id, rows in occurrences.items():
        timed = [r.time for r in rows if r.time is not None]
        if timed:
            actual_slots[item_id] = timed[0]
    arrangement_for_legality = plan_slots if plan_slots is not None else actual_slots
    if plan_slots is None and actual_slots:
        validate_arrangement(batch, actual_slots, failures, source='记录实际时刻')

    # --- record vs chosen arrangement time reconciliation --------------------
    if plan_slots is not None:
        for item_id, when in actual_slots.items():
            planned = plan_slots.get(item_id)
            if planned is not None and when != planned:
                failures.append(AuditFailure(
                    RECORD_TIME_MISMATCH,
                    f'样本 {item_id!r} 实际取用时刻 {time_text(when)} 与所选安排槽位 '
                    f'{time_text(planned)} 不一致',
                    {'id': item_id, 'actual': time_text(when), 'planned': time_text(planned)}))

    # --- independent occupancy sweep from the ACTUAL record ------------------
    try:
        expected_moments, expected_capacity, expected_peak_time = recompute_record_occupancy(
            batch, view.entries)
    except (ManifestError, KeyError, TypeError, ValueError) as exc:
        expected_moments, expected_capacity, expected_peak_time = [], None, None
        failures.append(AuditFailure(AUDIT_INPUT_INVALID, f'无法从实际记录重算占用: {exc}', {}))

    expected_by_time = {m['time']: m for m in expected_moments}
    reported_peak_by_time: dict[str, int] = {}
    checks['moments_reported'] = len(view.moments)

    if view.moments:
        reported_times: set[Fraction] = set()
        for moment in view.moments:
            if moment.time is None:
                failures.append(AuditFailure(
                    MOMENT_MISMATCH, '记录中存在无法解析时刻的占用点', {}))
                continue
            reported_times.add(moment.time)
            key = time_text(moment.time)
            if moment.peak is not None:
                reported_peak_by_time[key] = moment.peak
            expected = expected_by_time.get(moment.time)
            if expected is None:
                failures.append(AuditFailure(
                    MOMENT_UNKNOWN_TIME,
                    f'记录报告了重算中不存在的占用时刻 {key}', {'time': key}))
                continue
            if moment.peak is not None and moment.peak != expected['peak_after_arrival']:
                if moment.peak < expected['peak_after_arrival']:
                    code = PEAK_UNDERREPORTED
                    message = (f'同刻峰值低报：时刻 {key} 记录峰值 {moment.peak} 字节，'
                               f'按“同刻到达先占空间再取用”独立重算应为 {expected["peak_after_arrival"]} 字节'
                               f'（同刻到达 {expected["arrived_bytes"]} 字节，'
                               f'到达项 {[str(i) for i in expected["arrived"]]}，'
                               f'同刻取用项 {[str(i) for i in expected["consumed"]]}）')
                else:
                    code = PEAK_OVERREPORTED
                    message = (f'占用峰值虚报：时刻 {key} 记录峰值 {moment.peak} 字节，'
                               f'独立重算应为 {expected["peak_after_arrival"]} 字节')
                failures.append(AuditFailure(code, message, {
                    'time': key, 'reported_peak': moment.peak,
                    'recomputed_peak': expected['peak_after_arrival'],
                    'arrived': [str(i) for i in expected['arrived']],
                    'consumed': [str(i) for i in expected['consumed']]}))
            raw = moment.raw
            for field_key, expected_value, label in (
                    ('level_after', expected['level_after'], '期末占用'),
                    ('arrived_bytes', expected['arrived_bytes'], '同刻到达字节'),
                    ('consumed_bytes', expected['consumed_bytes'], '同刻取用字节')):
                if field_key in raw and raw[field_key] is not None:
                    try:
                        reported_value = as_int(raw[field_key], field_key)
                    except ManifestError:
                        continue
                    if reported_value != expected_value:
                        failures.append(AuditFailure(
                            MOMENT_MISMATCH,
                            f'时刻 {key} 的{label}记录为 {reported_value}，独立重算为 {expected_value}',
                            {'time': key, 'field': field_key, 'reported': reported_value,
                             'recomputed': expected_value}))
        for timestamp in expected_by_time:
            if timestamp not in reported_times:
                failures.append(AuditFailure(
                    MOMENT_MISSING,
                    f'记录缺少占用时刻 {time_text(timestamp)} 的核对点（含跨周期保留项的中间时刻）',
                    {'time': time_text(timestamp)}))

    if view.reported_capacity is not None and expected_capacity is not None:
        if view.reported_capacity < expected_capacity:
            failures.append(AuditFailure(
                PEAK_UNDERREPORTED,
                f'记录申报容量/峰值 {view.reported_capacity} 小于按实际记录重算的全局峰值 '
                f'{expected_capacity}（峰值时刻 {time_text(expected_peak_time) if expected_peak_time else None}）',
                {'reported_capacity': view.reported_capacity,
                 'recomputed_capacity': expected_capacity,
                 'peak_time': time_text(expected_peak_time) if expected_peak_time is not None else None}))
        elif view.reported_capacity > expected_capacity:
            failures.append(AuditFailure(
                CAPACITY_MISMATCH,
                f'记录申报容量 {view.reported_capacity} 大于实际安排重算峰值 {expected_capacity}',
                {'reported_capacity': view.reported_capacity,
                 'recomputed_capacity': expected_capacity}))

    # The chosen plan's own claimed capacity/moments are independently checked.
    if plan_claim_capacity is not None and plan_slots is not None:
        plan_moments, plan_cap, _ = recompute_record_occupancy(
            batch, [{'id': iid, 'time': time_text(slot)} for iid, slot in plan_slots.items()])
        if plan_claim_capacity != plan_cap:
            failures.append(AuditFailure(
                PLAN_CAPACITY_MISMATCH,
                f'所选安排申报最小容量 {plan_claim_capacity}，独立重算其峰值为 {plan_cap}',
                {'reported': plan_claim_capacity, 'recomputed': plan_cap}))
        if plan_claim_moments:
            claim_map = {}
            for row in plan_claim_moments:
                if isinstance(row, Mapping):
                    t_raw = _pick(row, _MOMENT_TIME_KEYS)
                    p_raw = _pick(row, _MOMENT_PEAK_KEYS)
                    if t_raw is not None and p_raw is not None:
                        try:
                            claim_map[as_time(t_raw, 'plan moment')] = as_int(p_raw, 'plan peak')
                        except ManifestError:
                            pass
            for moment in plan_moments:
                claimed = claim_map.get(moment['time'])
                if claimed is not None and claimed != moment['peak_after_arrival']:
                    failures.append(AuditFailure(
                        PLAN_MOMENT_MISMATCH,
                        f'所选安排时刻 {time_text(moment["time"])} 申报峰值 {claimed}，'
                        f'独立重算 {moment["peak_after_arrival"]}',
                        {'time': time_text(moment['time']), 'reported': claimed,
                         'recomputed': moment['peak_after_arrival']}))

    # --- independent per-item saturated accumulation -------------------------
    recomputed_scores: dict[str, int] = {}
    for out in batch.outputs:
        accumulator = 0
        for position, item_id in enumerate(batch.order_ids(out)):
            item = next(i for i in batch.items if i.id == item_id)
            rows = occurrences.get(item_id, ())
            expected_before = accumulator
            expected_raw = accumulator + item.value
            expected_score, expected_clamp = saturate(expected_raw, out.lower, out.upper)
            recomputed_scores[str(item_id)] = expected_score
            if rows:
                entry = rows[0]
                checks['scores_checked'] += 1
                raw = entry.raw
                before_reported = entry.field(_ENTRY_BEFORE_KEYS)
                if before_reported is not None:
                    try:
                        before_value = as_int(before_reported, f'{item_id} acc_before')
                        if before_value != expected_before:
                            failures.append(AuditFailure(
                                SATURATION_MISMATCH,
                                f'样本 {item_id!r} 累加前饱和累计值不实：记录 {before_value}，'
                                f'按输出 {out.name!r} 顺序独立重算应为 {expected_before}',
                                {'id': item_id, 'field': 'acc_before', 'reported': before_value,
                                 'recomputed': expected_before}))
                    except ManifestError as exc:
                        failures.append(AuditFailure(RECORD_FIELD_INVALID, str(exc), {'id': item_id}))
                raw_reported = entry.field(_ENTRY_RAW_KEYS)
                if raw_reported is not None:
                    try:
                        raw_value = as_int(raw_reported, f'{item_id} raw_sum')
                        if raw_value != expected_raw:
                            failures.append(AuditFailure(
                                SATURATION_MISMATCH,
                                f'样本 {item_id!r} 加和中间值不实：记录 {raw_value}，'
                                f'应为 {expected_before} + ({item.value}) = {expected_raw}',
                                {'id': item_id, 'field': 'raw_sum', 'reported': raw_value,
                                 'recomputed': expected_raw}))
                    except ManifestError as exc:
                        failures.append(AuditFailure(RECORD_FIELD_INVALID, str(exc), {'id': item_id}))
                score_reported = entry.field(_ENTRY_SCORE_KEYS)
                if score_reported is not None:
                    try:
                        score_value = as_int(score_reported, f'{item_id} score')
                        if score_value != expected_score:
                            code = SCORE_MISMATCH if not (
                                out.lower is not None or out.upper is not None) else SATURATION_MISMATCH
                            failures.append(AuditFailure(
                                code,
                                f'样本 {item_id!r} 逐项累加后的交付分数不实：记录 {score_value}，'
                                f'按顺序加 {item.value} 并按界限 [{out.lower}, {out.upper}] 饱和后应为 '
                                f'{expected_score}（加和 {expected_raw}，饱和方向 {expected_clamp}）',
                                {'id': item_id, 'field': 'score', 'reported': score_value,
                                 'recomputed': expected_score, 'raw_sum': expected_raw,
                                 'clamp': expected_clamp}))
                    except ManifestError as exc:
                        failures.append(AuditFailure(RECORD_FIELD_INVALID, str(exc), {'id': item_id}))
                sat_reported = entry.raw.get('saturated')
                if sat_reported is not None and isinstance(sat_reported, bool):
                    expected_sat = expected_score != expected_raw
                    if sat_reported != expected_sat:
                        failures.append(AuditFailure(
                            SATURATION_MISMATCH,
                            f'样本 {item_id!r} 饱和标记不实：记录 saturated={sat_reported}，'
                            f'实际应为 {expected_sat}（raw={expected_raw}, score={expected_score}）',
                            {'id': item_id, 'field': 'saturated', 'reported': sat_reported,
                             'recomputed': expected_sat}))
                clamp_reported = entry.raw.get('clamp')
                if clamp_reported is not None and clamp_reported != expected_clamp:
                    failures.append(AuditFailure(
                        SATURATION_MISMATCH,
                        f'样本 {item_id!r} 饱和方向不实：记录 clamp={clamp_reported!r}，应为 {expected_clamp!r}',
                        {'id': item_id, 'field': 'clamp', 'reported': clamp_reported,
                         'recomputed': expected_clamp}))
            accumulator = expected_score
        checks[f'final_{out.name}'] = accumulator

    if isinstance(view.final_raw, Mapping):
        for out in batch.outputs:
            if out.name in view.final_raw:
                try:
                    reported_final = as_int(view.final_raw[out.name], f'final {out.name}')
                    expected_final = checks[f'final_{out.name}']
                    if reported_final != expected_final:
                        failures.append(AuditFailure(
                            FINAL_ACCUMULATOR_MISMATCH,
                            f'输出 {out.name!r} 期末累计 {reported_final} 与独立分站累计 {expected_final} 不符',
                            {'output': out.name, 'reported': reported_final,
                             'recomputed': expected_final}))
                except ManifestError:
                    pass

    # --- independent minimality certificate ----------------------------------
    min_capacity, min_slots, min_peak_time, min_reasons = independent_minimum_capacity(batch)
    checks['independent_minimum_capacity'] = min_capacity
    if min_reasons:
        failures.append(AuditFailure(
            PLAN_INVALID, '同一到达清单经独立核算无法按期安排：' + '；'.join(min_reasons), {}))
    if check_minimality and min_capacity is not None and expected_capacity is not None \
            and expected_capacity > min_capacity:
        failures.append(AuditFailure(
            NOT_MINIMAL,
            f'所选/实际安排的真实峰值 {expected_capacity} 超过独立核算的最小共享容量 '
            f'{min_capacity}；该安排不是最小容量安排',
            {'actual_peak': expected_capacity, 'minimum_capacity': min_capacity}))
    if plan_claim_capacity is not None and min_capacity is not None \
            and plan_claim_capacity != min_capacity and plan is not None \
            and isinstance(plan, Mapping) and ('minimum_capacity' in plan or 'feasible' in plan):
        failures.append(AuditFailure(
            PLAN_CAPACITY_MISMATCH,
            f'方案申报最小容量 {plan_claim_capacity} 与独立最小容量 {min_capacity} 不一致',
            {'reported': plan_claim_capacity, 'minimum': min_capacity}))

    # --- record signature (best effort) -------------------------------------
    if verify_signature and view.signature:
        try:
            if record_object is not None:
                recomputed_sig = _record_signature(batch, record_object)
            elif isinstance(record, Mapping):
                parsed = parse_record_dict(record)
                recomputed_sig = _record_signature(batch, parsed)
            else:
                recomputed_sig = None
            if recomputed_sig is not None and recomputed_sig != view.signature:
                failures.append(AuditFailure(
                    SIGNATURE_MISMATCH, '执行记录签名与内容重算结果不一致（记录可能被改动）', {}))
        except (ManifestError, KeyError, TypeError, ValueError):
            pass

    peaks_map = {time_text(m['time']): m['peak_after_arrival'] for m in expected_moments}
    report = AuditReport(
        ok=not failures, failures=tuple(failures), checks=dict(checks),
        recomputed_capacity=expected_capacity,
        reported_capacity=view.reported_capacity,
        minimum_capacity=min_capacity,
        recomputed_scores={str(k): v for k, v in recomputed_scores.items()},
        recomputed_peaks=peaks_map)
    return report


def audit_file(manifest_path: str | Path, record_path: str | Path,
               plan_path: str | Path | None = None, *,
               check_minimality: bool = True) -> AuditReport:
    """Load manifest/record/optional plan JSON files and audit them."""
    import json
    from .score_batch import read_manifest
    batch = read_manifest(manifest_path)
    record_data = json.loads(Path(record_path).read_text(encoding='utf-8'))
    plan_data = None
    if plan_path is not None:
        plan_data = json.loads(Path(plan_path).read_text(encoding='utf-8'))
    return audit_record(batch, record_data, plan_data, check_minimality=check_minimality)


def legacy_replay_check() -> dict[str, Any]:
    """Run the original scoreless replay/inventory audit rules on the demo graph.

    This proves the existing offline replay verification flow still works for
    ordinary token replay without any score data.
    """
    from .demo import model
    from .buffers import inventory
    from .replay import replay

    network = model()
    history = replay(network, 4)
    profiles = inventory(network, history)
    legacy_inventory_check(network, history, None, profiles)
    return {
        'ok': True,
        'stations': list(network.stations),
        'events': len(history.events),
        'channels': sorted(profiles),
        'rule': 'tokentempo.replay_audit.check (original recurrence + inventory reconciliation)',
    }


# Alternate names for the same independent verification entry point.
verify_score_record = audit_record
check_score_record = audit_record
verify_execution_record = audit_record
