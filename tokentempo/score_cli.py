"""Command line entry point for the shared-score-batch workflow.

Examples
--------
``python3 -m tokentempo.score_cli demo --out artifacts/score_batch``
    Run the built-in hand-verified batch through solve -> execute ->
    independent audit -> shard reconciliation -> legacy replay check and
    write every artifact.

``python3 -m tokentempo.score_cli solve manifest.json --out solution.json``
    Report the minimum shared capacity and the certified arrangement.
    Exit code 2 means the batch is infeasible.

``python3 -m tokentempo.score_cli execute manifest.json --plan solution.json \
        --out record.json``
    Materialize the actual per-station accumulation record.

``python3 -m tokentempo.score_cli audit manifest.json record.json \
        --plan solution.json``
    Independently verify peaks, coverage and saturated per-sample scores.
    Exit code 3 means the audit found a discrepancy.

``python3 -m tokentempo.score_cli shard-check manifest.json --shards 3``
    Compare sharded accounting with the centralized result.

``python3 -m tokentempo.score_cli legacy-check``
    Run the original scoreless replay/inventory audit rules.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Sequence

from .score_batch import (
    ManifestError, InfeasibleBatch, Batch,
    demo_batch, read_manifest, manifest_from_dict,
    solve_batch, execute_batch, solution_to_dict, record_to_dict,
    batch_to_dict, write_json, solve_sharded, shard_consistency,
    coerce_assignments,
)
from .score_audit import audit_record, audit_file, legacy_replay_check, AuditReport


EXIT_OK = 0
EXIT_USAGE = 1
EXIT_INFEASIBLE = 2
EXIT_AUDIT_FAILED = 3
EXIT_RECONCILE_FAILED = 4


def _print_json(payload: Any) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2, default=_default))


def _default(value: Any) -> Any:
    from fractions import Fraction
    if isinstance(value, Fraction):
        return int(value.numerator) if value.denominator == 1 else f'{value.numerator}/{value.denominator}'
    raise TypeError(f'unserializable {type(value)!r}')


def _load_json(path: str | Path) -> Any:
    return json.loads(Path(path).read_text(encoding='utf-8'))


def _cmd_run(args: argparse.Namespace) -> int:
    """Full pipeline for a real manifest: solve, execute, audit, shard check."""
    batch = read_manifest(args.manifest)
    solution = solve_batch(batch)
    out = Path(args.out) if args.out else Path(args.manifest).resolve().parent / 'score_output'
    out.mkdir(parents=True, exist_ok=True)
    write_json(out / 'manifest.json', batch_to_dict(batch))
    write_json(out / 'solution.json', solution_to_dict(solution))
    if not solution.feasible:
        print('清单无法按期安排 —— 不可行（INFEASIBLE）：')
        for reason in solution.reasons:
            print('  -', reason)
        (out / 'SUMMARY.txt').write_text(
            'INFEASIBLE\n' + '\n'.join(solution.reasons) + '\n', encoding='utf-8')
        print(f'不可行报告已写入 {out / "solution.json"}')
        return EXIT_INFEASIBLE
    record = execute_batch(batch, solution)
    record_dict = record_to_dict(record)
    report = audit_record(batch, record_dict, solution_to_dict(solution))
    shard = shard_consistency(batch, args.shards)
    write_json(out / 'execution_record.json', record_dict)
    write_json(out / 'audit_report.json', report.to_dict())
    write_json(out / 'shard_report.json', {'shards': args.shards, **shard})
    lines = [
        f'批次 {batch.name}: {len(batch.items)} 项 / {len(batch.outputs)} 输出',
        f'最小共享容量 C* = {solution.capacity} 字节（峰值时刻 {solution.plan.peak_time}）',
        f'峰值见证: {solution.plan.certificate["witness_item_ids"]} '
        f'= {solution.plan.certificate["witness_bytes"]} 字节',
        f'独立核对: {"通过" if report.ok else "失败"}',
        f'重分片({args.shards})一致性: {shard["consistent"]}',
        '逐样本分数: ' + ', '.join(f'{s.id}={s.score}' for s in solution.scores),
    ]
    summary = '\n'.join(lines) + '\n'
    (out / 'SUMMARY.txt').write_text(summary, encoding='utf-8')
    print(summary)
    print(f'产物目录: {out}')
    if not report.ok:
        print('核对失败：', file=sys.stderr)
        for failure in report.failures:
            print(f'  [{failure.code}] {failure.message}', file=sys.stderr)
        return EXIT_AUDIT_FAILED
    if not shard['consistent']:
        print('重分片与集中核算不一致：', shard['differences'], file=sys.stderr)
        return EXIT_RECONCILE_FAILED
    return EXIT_OK


def _cmd_demo(args: argparse.Namespace) -> int:
    batch = demo_batch()
    solution = solve_batch(batch)
    if not solution.feasible:  # pragma: no cover - the demo is statically feasible
        print('演示清单意外不可行:', solution.reasons, file=sys.stderr)
        return EXIT_INFEASIBLE
    record = execute_batch(batch, solution)
    record_dict = record_to_dict(record)
    solution_dict = solution_to_dict(solution)
    report = audit_record(batch, record_dict, solution_dict)
    shard2 = shard_consistency(batch, 2)
    shard3 = shard_consistency(batch, 3)
    legacy = legacy_replay_check()

    print('=' * 72)
    print('Token Tempo · 部分分数批次 · 共享暂存容量核算演示')
    print('=' * 72)
    print(f'到达项 {len(batch.items)} 项，输出 {len(batch.outputs)} 个，'
          f'周期长度 {batch.cycle}')
    print(f'最小共享容量 C* = {solution.capacity} 字节；峰值时刻 t={solution.plan.peak_time}')
    witness = solution.plan.certificate['witness_item_ids']
    print(f'同刻峰值见证项 {witness}（合计 {solution.plan.certificate["witness_bytes"]} 字节）')
    print('-' * 72)
    print('所选安排（输出内严格按累加顺序使用递增时间槽）:')
    for assignment in solution.plan.assignments:
        score = next(s for s in solution.scores if s.id == assignment.item_id)
        flag = f' 饱和->{score.clamp}' if score.clamp else ''
        print(f'  t={assignment.slot:>2}  {assignment.output}  '
              f'#{assignment.seq} {str(assignment.item_id):<6} '
              f'值={score.value:>4} 占={score.bytes:>2}B  '
              f'交付分数={score.score:>4}{flag}')
    print('-' * 72)
    print('按原样本身份交付的逐样本分数:')
    for score in solution.scores:
        print(f'  {str(score.id):<6} -> {score.score} '
              f'(raw={score.raw_sum}, 界限饱和={score.clamp or "无"})')
    print(f'各输出期末累计: {dict(solution.final_accumulators)}')
    print('-' * 72)
    print(f'独立核对: {"通过" if report.ok else "失败"} '
          f'(重算峰值={report.recomputed_capacity}, 独立最小容量={report.minimum_capacity}, '
          f'逐项分数核对 {report.checks["scores_checked"]} 项)')
    for failure in report.failures:
        print(f'  [{failure.code}] {failure.message}')
    print(f'重分片一致性: 2 分片={shard2["consistent"]} '
          f'({shard2["groups"]}); 3 分片={shard3["consistent"]} '
          f'({shard3["groups"]})')
    print(f'无分数普通回放原规则核对: {legacy["ok"]} '
          f'({legacy["events"]} events, channels={legacy["channels"]})')

    # Demonstrate the auditor catching each mandated record tamper class.
    tamper_cases = _tamper_demonstrations(batch, solution_dict, record_dict)
    print('-' * 72)
    print('实际记录篡改检测演练（安排合法但记录失真时必须核对失败）:')
    for name, tampered, expected_code in tamper_cases:
        tamper_report = audit_record(batch, tampered, solution_dict)
        codes = {f.code for f in tamper_report.failures}
        detected = expected_code in codes
        print(f'  {name:<22} -> 核对失败={not tamper_report.ok}，'
              f'命中 {expected_code}: {detected}，codes={sorted(codes)}')
        if not detected:
            print('    !!! 未按预期检出', file=sys.stderr)
            return EXIT_AUDIT_FAILED

    if args.out:
        out = Path(args.out)
        out.mkdir(parents=True, exist_ok=True)
        write_json(out / 'manifest.json', batch_to_dict(batch))
        write_json(out / 'solution.json', solution_dict)
        write_json(out / 'execution_record.json', record_dict)
        write_json(out / 'audit_report.json', report.to_dict())
        write_json(out / 'shard_report.json',
                    {'shards_2': shard2, 'shards_3': shard3})
        write_json(out / 'tamper_checks.json', [
            {'case': name, 'expected_code': code,
             'report': audit_record(batch, tampered, solution_dict).to_dict()}
            for name, tampered, code in tamper_cases])
        summary = (
            f'最小共享容量: {solution.capacity} 字节\n'
            f'峰值时刻: {solution.plan.peak_time}\n'
            f'峰值见证: {witness} = {solution.plan.certificate["witness_bytes"]} 字节\n'
            f'审计: {"通过" if report.ok else "失败"}\n'
            f'分片一致: {shard2["consistent"] and shard3["consistent"]}\n'
            f'普通回放原规则: {legacy["ok"]}\n'
        )
        (out / 'SUMMARY.txt').write_text(summary, encoding='utf-8')
        print('-' * 72)
        print(f'全部产物已写入 {out}')
    if not report.ok:
        return EXIT_AUDIT_FAILED
    return EXIT_OK


def _tamper_demonstrations(batch: Batch, solution_dict: dict[str, Any],
                            record_dict: dict[str, Any]) -> list[tuple[str, dict[str, Any], str]]:
    import copy
    cases: list[tuple[str, dict[str, Any], str]] = []

    missing = copy.deepcopy(record_dict)
    missing['entries'] = [e for e in missing['entries'] if e['id'] != 'A-03']
    cases.append(('漏项删除 A-03', missing, 'RECORD_MISSING_ITEM'))

    duplicate = copy.deepcopy(record_dict)
    duplicate['entries'].append(copy.deepcopy(next(e for e in duplicate['entries'] if e['id'] == 'B-02')))
    cases.append(('重复取用 B-02', duplicate, 'RECORD_DUPLICATE_ITEM'))

    underpeak = copy.deepcopy(record_dict)
    for moment in underpeak['moments']:
        if moment['time'] == 5:
            moment['peak_after_arrival'] = 40
    underpeak['capacity'] = 40
    cases.append(('低报 t=5 同刻峰值', underpeak, 'PEAK_UNDERREPORTED'))

    badscore = copy.deepcopy(record_dict)
    for entry in badscore['entries']:
        if entry['id'] == 'A-02':
            entry['score'] = 17  # raw sum, ignoring the [-10,10] saturation
    cases.append(('中间饱和值不实 A-02', badscore, 'SATURATION_MISMATCH'))

    badbefore = copy.deepcopy(record_dict)
    for entry in badbefore['entries']:
        if entry['id'] == 'A-03':
            entry['acc_before'] = 0  # real chain has A-02 saturated to 10
    cases.append(('累加前值不实 A-03', badbefore, 'SATURATION_MISMATCH'))

    badtime = copy.deepcopy(record_dict)
    for entry in badtime['entries']:
        if entry['id'] == 'B-03':
            entry['time'] = 10
            entry['planned_slot'] = 12
    cases.append(('实际时刻偏离安排 B-03', badtime, 'RECORD_TIME_MISMATCH'))
    return cases


def _cmd_solve(args: argparse.Namespace) -> int:
    batch = read_manifest(args.manifest)
    solution = solve_batch(batch)
    payload = solution_to_dict(solution)
    if args.out:
        write_json(args.out, payload)
        print(f'wrote {args.out}')
    else:
        _print_json(payload)
    if not solution.feasible:
        print('不可行（INFEASIBLE）：', file=sys.stderr)
        for reason in solution.reasons:
            print('  -', reason, file=sys.stderr)
        return EXIT_INFEASIBLE
    print(f'最小共享容量 = {solution.capacity} 字节（峰值时刻 {solution.plan.peak_time}）',
          file=sys.stderr)
    return EXIT_OK


def _cmd_execute(args: argparse.Namespace) -> int:
    batch = read_manifest(args.manifest)
    solution = solve_batch(batch)
    if not solution.feasible:
        for reason in solution.reasons:
            print('不可行：', reason, file=sys.stderr)
        return EXIT_INFEASIBLE
    if args.plan:
        plan_data = _load_json(args.plan)
        slots = coerce_assignments(plan_data, batch)
        from .score_batch import execute_plan
        record = execute_plan(batch, slots)
    else:
        record = execute_batch(batch, solution)
    payload = record_to_dict(record)
    if args.out:
        write_json(args.out, payload)
        print(f'wrote {args.out}')
    else:
        _print_json(payload)
    print(f'执行记录已生成：峰值 {record.capacity} 字节，'
          f'{len(record.entries)} 项，签名 {record.signature[:16]}…', file=sys.stderr)
    return EXIT_OK


def _cmd_audit(args: argparse.Namespace) -> int:
    report = audit_file(args.manifest, args.record, args.plan) if args.plan else _audit_without_plan(args)
    payload = report.to_dict()
    if args.out:
        write_json(args.out, payload)
        print(f'wrote {args.out}')
    else:
        _print_json(payload)
    if report.ok:
        print('核对通过：实际记录的每次占用峰值与逐项饱和分数均与独立核算一致。', file=sys.stderr)
        return EXIT_OK
    print('核对失败（AUDIT FAILED）：', file=sys.stderr)
    for failure in report.failures:
        print(f'  [{failure.code}] {failure.message}', file=sys.stderr)
    return EXIT_AUDIT_FAILED


def _audit_without_plan(args: argparse.Namespace) -> AuditReport:
    batch = read_manifest(args.manifest)
    record = _load_json(args.record)
    return audit_record(batch, record)


def _cmd_shard_check(args: argparse.Namespace) -> int:
    batch = read_manifest(args.manifest)
    report = shard_consistency(batch, args.shards)
    payload = {'shards': args.shards, **report}
    if args.out:
        write_json(args.out, payload)
        print(f'wrote {args.out}')
    else:
        _print_json(payload)
    if report['consistent']:
        print(f'重分片 {args.shards} 路与集中核算一致：容量 {report["centralized_capacity"]}，'
              f'逐样本分数全部相同。', file=sys.stderr)
        return EXIT_OK
    print('重分片与集中核算不一致：', file=sys.stderr)
    for diff in report['differences']:
        print('  -', diff, file=sys.stderr)
    return EXIT_RECONCILE_FAILED


def _cmd_legacy_check(args: argparse.Namespace) -> int:
    try:
        result = legacy_replay_check()
    except Exception as exc:  # the original flow must keep working
        _print_json({'ok': False, 'error': f'{type(exc).__name__}: {exc}'})
        print(f'普通回放原规则核对失败: {exc}', file=sys.stderr)
        return EXIT_AUDIT_FAILED
    _print_json(result)
    print('无分数普通回放仍通过原规则（replay_audit.check）核对。', file=sys.stderr)
    return EXIT_OK


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog='python3 -m tokentempo.score_cli',
        description='部分分数批次的最小共享暂存容量求解、分站累计执行与离线独立核对。')
    sub = parser.add_subparsers(dest='command', required=True)

    p_run = sub.add_parser('run', help='对任意清单一次性完成求解/执行/核对/分片一致性并写出产物')
    p_run.add_argument('manifest')
    p_run.add_argument('--out', default=None)
    p_run.add_argument('--shards', type=int, default=2)
    p_run.set_defaults(func=_cmd_run)

    p_demo = sub.add_parser('demo', help='运行内置完整演示并写出产物')
    p_demo.add_argument('--out', default=None, help='产物目录')
    p_demo.set_defaults(func=_cmd_demo)

    p_solve = sub.add_parser('solve', help='求解最小共享容量与安排')
    p_solve.add_argument('manifest')
    p_solve.add_argument('--out', default=None)
    p_solve.set_defaults(func=_cmd_solve)

    p_exec = sub.add_parser('execute', help='按安排实际分站累计并生成执行记录')
    p_exec.add_argument('manifest')
    p_exec.add_argument('--plan', default=None, help='可选的所选安排 solution JSON')
    p_exec.add_argument('--out', default=None)
    p_exec.set_defaults(func=_cmd_execute)

    p_audit = sub.add_parser('audit', help='独立核对实际执行记录')
    p_audit.add_argument('manifest')
    p_audit.add_argument('record')
    p_audit.add_argument('--plan', default=None)
    p_audit.add_argument('--out', default=None)
    p_audit.set_defaults(func=_cmd_audit)

    p_shard = sub.add_parser('shard-check', help='重分片与集中核算一致性')
    p_shard.add_argument('manifest')
    p_shard.add_argument('--shards', type=int, default=2)
    p_shard.add_argument('--out', default=None)
    p_shard.set_defaults(func=_cmd_shard_check)

    p_legacy = sub.add_parser('legacy-check', help='用原规则核对无分数普通回放')
    p_legacy.set_defaults(func=_cmd_legacy_check)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    known = {'run', 'demo', 'solve', 'execute', 'audit', 'shard-check', 'legacy-check',
             '-h', '--help', '--version'}
    # Convenience: `python3 -m tokentempo.score_cli manifest.json` behaves as
    # `... solve manifest.json`, so black-box callers need no subcommand.
    if raw_argv and raw_argv[0] not in known and not raw_argv[0].startswith('-'):
        raw_argv = ['solve', *raw_argv]
    parser = build_parser()
    args = parser.parse_args(raw_argv)
    try:
        return args.func(args)
    except ManifestError as exc:
        print(f'输入清单错误: {exc}', file=sys.stderr)
        return EXIT_USAGE
    except InfeasibleBatch as exc:
        print('不可行（INFEASIBLE）：', file=sys.stderr)
        for reason in exc.reasons:
            print('  -', reason, file=sys.stderr)
        return EXIT_INFEASIBLE


if __name__ == '__main__':
    raise SystemExit(main())
