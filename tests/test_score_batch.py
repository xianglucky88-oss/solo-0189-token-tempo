"""Tests for the shared score-batch solver, executor, auditor and CLI.

Run from the repository root::

    python3 -m unittest discover -s tests -v
"""
from __future__ import annotations

import contextlib
import copy
import io
import json
import os
import random
import subprocess
import sys
import tempfile
import unittest
from fractions import Fraction
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tokentempo.score_batch import (  # noqa: E402
    Batch, OutputDevice, ScoreItem, demo_batch, solve_batch, execute_batch,
    solution_to_dict, record_to_dict, manifest_from_dict, solve_sharded,
    shard_consistency, saturate,
)
from tokentempo.score_audit import (  # noqa: E402
    audit_record, independent_minimum_capacity, legacy_replay_check,
    AuditFailed,
)
from tokentempo.score_cli import main as cli_main  # noqa: E402
from tokentempo.replay_audit import check as legacy_check, check_score_batch  # noqa: E402
from tokentempo.demo import model as demo_model  # noqa: E402
from tokentempo.replay import replay  # noqa: E402
from tokentempo.buffers import inventory  # noqa: E402


def brute_force_minimum(batch: Batch):
    """Exhaustive legal-arrangement oracle: returns (feasible, min_peak)."""
    by_id = {i.id: i for i in batch.items}
    options_by_output = {}
    for out in batch.outputs:
        seq = batch.order_ids(out)
        options: list[tuple[Fraction, ...]] = []

        def dfs(pos, previous, chosen):
            if pos == len(seq):
                options.append(tuple(chosen))
                return
            item = by_id[seq[pos]]
            for slot in out.slots:
                if slot >= item.arrival and (previous is None or slot > previous) and \
                        (out.deadline is None or slot <= out.deadline):
                    chosen.append(slot)
                    dfs(pos + 1, slot, chosen)
                    chosen.pop()

        dfs(0, None, [])
        options_by_output[out.name] = (seq, options)
        if not options:
            return False, None
    best = None
    assignment: dict[object, Fraction] = {}
    names = [o.name for o in batch.outputs]

    def enumerate_outputs(index):
        nonlocal best
        if index == len(names):
            times = sorted({i.arrival for i in batch.items} | set(assignment.values()))
            peak = max((sum(i.bytes for i in batch.items
                            if i.arrival <= t <= assignment[i.id]) for t in times), default=0)
            best = peak if best is None else min(best, peak)
            return
        name = names[index]
        seq, options = options_by_output[name]
        for option in options:
            for item_id, slot in zip(seq, option):
                assignment[item_id] = slot
            enumerate_outputs(index + 1)
            for item_id in seq:
                del assignment[item_id]

    enumerate_outputs(0)
    return True, best


class DemoHandCalculation(unittest.TestCase):
    def setUp(self):
        self.batch = demo_batch()
        self.solution = solve_batch(self.batch)
        self.record = execute_batch(self.batch, self.solution)

    def test_demo_is_feasible_with_hand_computed_minimum(self):
        self.assertTrue(self.solution.feasible, self.solution.reasons)
        self.assertEqual(self.solution.capacity, 55)
        self.assertEqual(self.solution.plan.peak_time, Fraction(5))
        self.assertEqual(set(self.solution.plan.witness), {'B-02', 'B-03', 'B-04'})
        self.assertEqual(self.solution.plan.certificate['witness_bytes'], 55)

    def test_demo_arrangement_slots(self):
        expected = {
            'A-01': 2, 'A-02': 4, 'A-03': 8, 'A-04': 10,
            'B-01': 0, 'B-02': 6, 'B-03': 12, 'B-04': 14,
            'C-02': 2, 'C-01': 4, 'C-03': 8,
        }
        got = {a.item_id: int(a.slot) for a in self.solution.plan.assignments}
        self.assertEqual(got, expected)

    def test_demo_saturated_scores_by_identity(self):
        expected = {
            'A-01': 8, 'A-02': 10, 'A-03': -10, 'A-04': -5,
            'B-01': 10, 'B-02': 25, 'B-03': 20, 'B-04': 25,
            'C-02': 4, 'C-01': 7, 'C-03': 6,
        }
        got = {s.id: s.score for s in self.solution.scores}
        self.assertEqual(got, expected)
        clamps = {s.id: s.clamp for s in self.solution.scores if s.clamp}
        self.assertEqual(clamps, {'A-02': 'upper', 'A-03': 'lower',
                                 'B-02': 'upper', 'B-04': 'upper'})
        self.assertEqual(dict(self.solution.final_accumulators),
                         {'A': -5, 'B': 25, 'C': 6})

    def test_demo_moment_table_same_instant_peak(self):
        by_time = {m.time: m for m in self.solution.plan.moments}
        self.assertEqual(by_time[Fraction(5)].peak_after_arrival, 55)
        self.assertEqual(by_time[Fraction(5)].arrived_bytes, 25)
        self.assertEqual(by_time[Fraction(2)].peak_after_arrival, 54)
        # arrival-first: the item consumed at t=2 is still counted in the peak
        self.assertIn('C-02', by_time[Fraction(2)].arrived)
        self.assertEqual(by_time[Fraction(2)].peak_after_arrival, 54)
        self.assertEqual(by_time[Fraction(2)].consumed, ('A-01', 'C-02'))
        # cross-period retention: B-03 arrives t=1 and is consumed t=12
        self.assertEqual(by_time[Fraction(6)].peak_after_arrival, 55)
        self.assertEqual(by_time[Fraction(12)].consumed, ('B-03',))

    def test_brute_force_confirms_demo_minimum(self):
        feasible, best = brute_force_minimum(self.batch)
        self.assertTrue(feasible)
        self.assertEqual(best, 55)

    def test_audit_passes_on_canonical_record(self):
        report = audit_record(self.batch, record_to_dict(self.record),
                              solution_to_dict(self.solution))
        self.assertTrue(report.ok, [f.to_dict() for f in report.failures])
        self.assertEqual(report.recomputed_capacity, 55)
        self.assertEqual(report.minimum_capacity, 55)
        # The object form is accepted as well.
        report_obj = audit_record(self.batch, self.record, self.solution)
        self.assertTrue(report_obj.ok, [f.code for f in report_obj.failures])

    def test_check_score_batch_bridge(self):
        report = check_score_batch(self.batch, record_to_dict(self.record),
                                   solution_to_dict(self.solution))
        self.assertTrue(report.ok)

    def test_shard_consistency_all_partitions(self):
        for k in (1, 2, 3):
            result = solve_sharded(self.batch, k)
            self.assertTrue(result.consistent, result.differences)
            self.assertEqual(result.merged.capacity, 55)
        custom = (('A',), ('B', 'C'))
        report = shard_consistency(self.batch, groups=custom)
        self.assertTrue(report['consistent'], report['differences'])
        hash_result = solve_sharded(self.batch, 2, strategy='hash')
        self.assertTrue(hash_result.consistent, hash_result.differences)


class TamperDetection(unittest.TestCase):
    def setUp(self):
        self.batch = demo_batch()
        self.solution = solve_batch(self.batch)
        self.record = record_to_dict(execute_batch(self.batch, self.solution))
        self.plan = solution_to_dict(self.solution)

    def audit(self, mutated):
        return audit_record(self.batch, mutated, self.plan)

    def test_missing_item_detected(self):
        tampered = copy.deepcopy(self.record)
        tampered['entries'] = [e for e in tampered['entries'] if e['id'] != 'A-03']
        report = self.audit(tampered)
        self.assertFalse(report.ok)
        self.assertIn('RECORD_MISSING_ITEM', {f.code for f in report.failures})

    def test_duplicate_consumption_detected(self):
        tampered = copy.deepcopy(self.record)
        tampered['entries'].append(copy.deepcopy(
            next(e for e in tampered['entries'] if e['id'] == 'B-02')))
        report = self.audit(tampered)
        codes = {f.code for f in report.failures}
        self.assertIn('RECORD_DUPLICATE_ITEM', codes)

    def test_same_instant_peak_underreport_detected(self):
        tampered = copy.deepcopy(self.record)
        for moment in tampered['moments']:
            if moment['time'] == 5:
                moment['peak_after_arrival'] = 40  # true arrival-first peak is 55
        tampered['capacity'] = 40
        report = self.audit(tampered)
        codes = {f.code for f in report.failures}
        self.assertIn('PEAK_UNDERREPORTED', codes)
        failure = next(f for f in report.failures if f.code == 'PEAK_UNDERREPORTED')
        self.assertEqual(failure.details['recomputed_peak'], 55)
        self.assertEqual(failure.details['time'], 5)

    def test_false_saturated_score_detected(self):
        tampered = copy.deepcopy(self.record)
        for entry in tampered['entries']:
            if entry['id'] == 'A-02':  # raw 17 must saturate to 10
                entry['score'] = 17
                entry['saturated'] = False
                entry['clamp'] = None
        report = self.audit(tampered)
        codes = {f.code for f in report.failures}
        self.assertIn('SATURATION_MISMATCH', codes)
        failure = next(f for f in report.failures
                       if f.code == 'SATURATION_MISMATCH' and f.details.get('id') == 'A-02'
                       and f.details.get('field') == 'score')
        self.assertEqual(failure.details['recomputed'], 10)

    def test_false_intermediate_accumulator_detected(self):
        tampered = copy.deepcopy(self.record)
        for entry in tampered['entries']:
            if entry['id'] == 'A-03':
                entry['acc_before'] = 0  # should be the saturated A-02 score 10
        report = self.audit(tampered)
        self.assertFalse(report.ok)
        mismatch = [f for f in report.failures
                    if f.code == 'SATURATION_MISMATCH' and f.details.get('field') == 'acc_before']
        self.assertTrue(mismatch)
        self.assertEqual(mismatch[0].details['recomputed'], 10)

    def test_actual_time_deviation_detected(self):
        tampered = copy.deepcopy(self.record)
        for entry in tampered['entries']:
            if entry['id'] == 'B-03':
                entry['time'] = 10
        report = self.audit(tampered)
        self.assertIn('RECORD_TIME_MISMATCH', {f.code for f in report.failures})

    def test_unknown_entry_detected(self):
        tampered = copy.deepcopy(self.record)
        tampered['entries'].append({
            'id': 'GHOST', 'output': 'A', 'seq': 99, 'arrival': 1, 'value': 1,
            'bytes': 1, 'planned_slot': 2, 'time': 2, 'acc_before': 0,
            'raw_sum': 1, 'score': 1, 'saturated': False, 'clamp': None})
        report = self.audit(tampered)
        self.assertIn('RECORD_ENTRY_UNKNOWN', {f.code for f in report.failures})

    def test_audit_without_plan_uses_record_times(self):
        report = audit_record(self.batch, self.record)
        self.assertTrue(report.ok, [f.code for f in report.failures])


class SemanticEdgeCases(unittest.TestCase):
    def test_same_time_arrival_and_consumption_counts_peak(self):
        batch = Batch(
            items=(ScoreItem('a', 'O', Fraction(3), 5, 10),),
            outputs=(OutputDevice('O', slots=(3,), deadline=Fraction(3),
                                  lower=0, upper=100),))
        solution = solve_batch(batch)
        self.assertTrue(solution.feasible)
        self.assertEqual(solution.capacity, 10)  # arrival first, then consume
        moment = solution.plan.moments[0]
        self.assertEqual((moment.time, moment.peak_after_arrival, moment.level_after),
                         (Fraction(3), 10, 0))
        report = audit_record(batch, record_to_dict(execute_batch(batch, solution)),
                              solution_to_dict(solution))
        self.assertTrue(report.ok, [f.code for f in report.failures])

    def test_infeasible_too_many_items_for_slots(self):
        batch = Batch(
            items=tuple(ScoreItem(f'x{i}', 'O', 0, 1, 1) for i in range(3)),
            outputs=(OutputDevice('O', slots=(1, 2), deadline=2),))
        solution = solve_batch(batch)
        self.assertFalse(solution.feasible)
        self.assertTrue(solution.reasons)
        with self.assertRaises(Exception):
            execute_batch(batch, solution)

    def test_infeasible_deadline(self):
        batch = Batch(
            items=(ScoreItem('x1', 'O', 0, 1, 1), ScoreItem('x2', 'O', 0, 1, 1)),
            outputs=(OutputDevice('O', slots=(1, 5), deadline=3),))
        solution = solve_batch(batch)
        self.assertFalse(solution.feasible)
        self.assertIn('期限', solution.reasons[0])

    def test_order_permutation_validation(self):
        with self.assertRaises(Exception):
            Batch(items=(ScoreItem('a', 'O', 0, 1, 1), ScoreItem('b', 'O', 0, 1, 1)),
                  outputs=(OutputDevice('O', slots=(0, 1), order=('a', 'a')),))
        with self.assertRaises(Exception):
            Batch(items=(ScoreItem('a', 'O', 0, 1, 1),),
                  outputs=(OutputDevice('O', slots=(0,), order=('a', 'b'))))
        with self.assertRaises(Exception):
            Batch(items=(ScoreItem('a', 'O', 0, 1, 1),),
                  outputs=(OutputDevice('O', slots=(0,), lower=5, upper=1)))

    def test_asymmetric_saturation_and_no_bounds(self):
        self.assertEqual(saturate(9, None, 10), (9, None))
        self.assertEqual(saturate(11, None, 10), (10, 'upper'))
        self.assertEqual(saturate(-5, -2, None), (-2, 'lower'))
        batch = Batch(
            items=(ScoreItem('a', 'O', 0, 100, 1), ScoreItem('b', 'O', 1, -250, 1)),
            outputs=(OutputDevice('O', slots=(0, 1)),))  # unbounded
        sol = solve_batch(batch)
        self.assertEqual([s.score for s in sol.scores], [100, -150])
        batch_bounded = Batch(
            items=batch.items,
            outputs=(OutputDevice('O', slots=(0, 1), lower=-128, upper=127),))
        sol2 = solve_batch(batch_bounded)
        self.assertEqual([s.score for s in sol2.scores], [100, -128])

    def test_rational_times_are_exact(self):
        slot_half = Fraction(1, 2)
        batch = Batch(
            items=(ScoreItem('a', 'O', slot_half, 1, 4),),
            outputs=(OutputDevice('O', slots=(slot_half, Fraction(1)),
                                  deadline=Fraction(2)),),
        )
        sol = solve_batch(batch)
        self.assertTrue(sol.feasible, sol.reasons)
        self.assertEqual(sol.plan.assignments[0].slot, Fraction(1, 2))
        self.assertEqual(sol.capacity, 4)

    def test_alias_manifest_schema(self):
        data = {
            'name': 'aliases',
            'devices': {'O': {'time_slots': [0, 2], 'due': 2, 'limit': 5}},
            'records': [
                {'identity': 'a', 'station': 'O', 'time': 0, 'score': 7, 'size': 3},
                {'identity': 'b', 'station': 'O', 'time': 1, 'score': 7, 'size': 4},
            ],
        }
        batch = manifest_from_dict(data)
        self.assertEqual(batch.outputs[0].slots, (Fraction(0), Fraction(2)))
        self.assertEqual(batch.outputs[0].upper, 5)
        sol = solve_batch(batch)
        self.assertTrue(sol.feasible, sol.reasons)
        # a is consumed at t=0 (peak 3); b arrives t=1 and is consumed at t=2
        # (arrival-first peak at t=2 still counts b once -> 4).
        self.assertEqual(sol.capacity, 4)
        self.assertEqual({s.id: s.score for s in sol.scores}, {'a': 5, 'b': 5})  # limit 5


class RandomizedOracle(unittest.TestCase):
    def test_random_batches_match_exhaustive_oracle_and_audit(self):
        rng = random.Random(20261211)
        for seed in range(120):
            r = random.Random(seed)
            output_names = [f'O{i}' for i in range(r.randint(1, 3))]
            outputs = []
            all_items = []
            for name in output_names:
                n = r.randint(1, 4)
                slots = sorted(set(r.randint(0, 7) for _ in range(r.randint(1, 6))))
                deadline_raw = r.choice([None, r.randint(4, 9), 9])
                deadline = None if deadline_raw is None else Fraction(deadline_raw)
                bounds_choice = r.randrange(4)
                if bounds_choice == 0:
                    lower, upper = r.randint(-20, 0), r.randint(0, 20)
                elif bounds_choice == 1:
                    limit = r.randint(3, 12)
                    lower, upper = -limit, limit
                elif bounds_choice == 2:
                    lower, upper = None, r.randint(5, 25)
                else:
                    lower, upper = None, None
                ids = [f'{name}-{j}' for j in range(n)]
                order = tuple(r.sample(ids, n))
                outputs.append(OutputDevice(name, slots=tuple(slots), order=order,
                                             deadline=deadline, lower=lower, upper=upper))
                for j, item_id in enumerate(ids):
                    all_items.append(ScoreItem(
                        item_id, name, Fraction(r.randint(0, 6)),
                        r.randint(-15, 15), r.randint(1, 20)))
            r.shuffle(all_items)  # arrival record order independent of output order
            batch = Batch(tuple(all_items), tuple(outputs), name=f'random-{seed}')
            feasible, brute_peak = brute_force_minimum(batch)
            solution = solve_batch(batch)
            self.assertEqual(solution.feasible, feasible,
                             f'seed {seed}: feasibility mismatch {solution.reasons}')
            if feasible:
                self.assertEqual(solution.capacity, brute_peak,
                                 f'seed {seed}: greedy {solution.capacity} vs brute {brute_peak}')
                record = execute_batch(batch, solution)
                report = audit_record(batch, record, solution)
                self.assertTrue(report.ok,
                                f'seed {seed}: audit failed {[f.code for f in report.failures]}')
                # Sharding must preserve capacity and every score.
                shard = solve_sharded(batch, r.randint(1, len(output_names) + 1))
                self.assertTrue(shard.consistent, f'seed {seed}: {shard.differences}')
                # Independent auditor's own minimum agrees.
                min_cap, _, _, reasons = independent_minimum_capacity(batch)
                self.assertEqual(min_cap, brute_peak)
            else:
                self.assertTrue(solution.reasons)


class CliAndFiles(unittest.TestCase):
    def test_demo_cli_writes_artifacts_and_passes(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'art'
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
                code = cli_main(['demo', '--out', str(out)])
            self.assertEqual(code, 0, buf.getvalue()[-4000:])
            for name in ('manifest.json', 'solution.json', 'execution_record.json',
                         'audit_report.json', 'shard_report.json', 'tamper_checks.json',
                         'SUMMARY.txt'):
                self.assertTrue((out / name).exists(), name)
            audit = json.loads((out / 'audit_report.json').read_text())
            self.assertTrue(audit['ok'])
            self.assertEqual(audit['recomputed_capacity'], 55)
            summary = (out / 'SUMMARY.txt').read_text()
            self.assertIn('55', summary)

    def test_solve_audit_shard_cli_exit_codes(self):
        root = Path(__file__).resolve().parents[1]
        manifest = root / 'artifacts' / 'score_batch' / 'manifest.json'
        record = root / 'artifacts' / 'score_batch' / 'execution_record.json'
        plan = root / 'artifacts' / 'score_batch' / 'solution.json'
        if not manifest.exists():
            self.skipTest('demo artifacts not generated')
        with tempfile.TemporaryDirectory() as tmp:
            tampered = Path(tmp) / 'bad.json'
            data = json.loads(record.read_text())
            data['capacity'] = 1  # gross underreport
            tampered.write_text(json.dumps(data))
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                code_bad = cli_main(['audit', str(manifest), str(tampered), '--plan', str(plan)])
            self.assertEqual(code_bad, 3)
            good_out = io.StringIO()
            with contextlib.redirect_stdout(good_out), contextlib.redirect_stderr(io.StringIO()):
                code_good = cli_main(['audit', str(manifest), str(record), '--plan', str(plan)])
            self.assertEqual(code_good, 0)
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                code_shard = cli_main(['shard-check', str(manifest), '--shards', '2'])
            self.assertEqual(code_shard, 0)

    def test_infeasible_cli_exit_code(self):
        with tempfile.TemporaryDirectory() as tmp:
            manifest = Path(tmp) / 'bad.json'
            manifest.write_text(json.dumps({
                'outputs': [{'name': 'O', 'slots': [1], 'deadline': 1}],
                'items': [{'id': 'a', 'output': 'O', 'arrival': 0, 'value': 1, 'bytes': 1},
                          {'id': 'b', 'output': 'O', 'arrival': 0, 'value': 1, 'bytes': 1}]}))
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                code = cli_main(['solve', str(manifest)])
            self.assertEqual(code, 2)
            self.assertIn('不可行', err.getvalue())

    def test_module_invocation_smoke(self):
        env = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[1]))
        proc = subprocess.run(
            [sys.executable, '-m', 'tokentempo.score_cli', 'legacy-check'],
            cwd=str(Path(__file__).resolve().parents[1]), env=env,
            capture_output=True, text=True, timeout=120)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn('"ok": true', proc.stdout)

    def test_run_command_end_to_end(self):
        root = Path(__file__).resolve().parents[1]
        manifest = root / 'artifacts' / 'score_batch' / 'manifest.json'
        if not manifest.exists():
            self.skipTest('demo artifacts not generated')
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'out'
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(io.StringIO()):
                code = cli_main(['run', str(manifest), '--out', str(out), '--shards', '3'])
            self.assertEqual(code, 0, buf.getvalue()[-4000:])
            for name in ('manifest.json', 'solution.json', 'execution_record.json',
                         'audit_report.json', 'shard_report.json', 'SUMMARY.txt'):
                self.assertTrue((out / name).exists(), name)
            summary = (out / 'SUMMARY.txt').read_text()
            self.assertIn('C* = 55', summary)
            self.assertIn('独立核对: 通过', summary)
            audit = json.loads((out / 'audit_report.json').read_text())
            self.assertTrue(audit['ok'])

    def test_bare_manifest_path_defaults_to_solve(self):
        root = Path(__file__).resolve().parents[1]
        manifest = root / 'artifacts' / 'score_batch' / 'manifest.json'
        if not manifest.exists():
            self.skipTest('demo artifacts not generated')
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(io.StringIO()):
            code = cli_main([str(manifest)])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(buf.getvalue())['minimum_capacity'], 55)


class LegacyReplayRegression(unittest.TestCase):
    def test_original_replay_audit_still_works_without_scores(self):
        network = demo_model()
        history = replay(network, 4)
        profiles = inventory(network, history)
        legacy_check(network, history, None, profiles)  # must not raise
        result = legacy_replay_check()
        self.assertTrue(result['ok'])
        self.assertEqual(result['events'], 12)

    def test_package_imports_new_api(self):
        import tokentempo
        for name in ('solve_batch', 'execute_batch', 'audit_record', 'solve_sharded',
                     'Batch', 'ScoreItem', 'OutputDevice'):
            self.assertTrue(hasattr(tokentempo, name), name)

    def test_score_replay_facade_and_workflow(self):
        from tokentempo.score_replay import (
            run_score_workflow, audit_score_batch_bridge, solve_score_batch,
            verify_score_record,
        )
        result = run_score_workflow(demo_batch())
        self.assertTrue(result['solution'].feasible)
        self.assertEqual(result['solution'].capacity, 55)
        self.assertTrue(result['audit'].ok,
                        [f.code for f in result['audit'].failures])
        self.assertTrue(callable(audit_score_batch_bridge))
        self.assertTrue(callable(solve_score_batch))
        self.assertTrue(callable(verify_score_record))
        # The replay_audit bridge returns the same report type.
        report = audit_score_batch_bridge(
            result['batch'], record_to_dict(result['record']),
            solution_to_dict(result['solution']))
        self.assertTrue(report.ok)


if __name__ == '__main__':
    unittest.main(verbosity=2)
