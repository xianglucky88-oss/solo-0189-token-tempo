"""Score-batch offline replay facade.

This module is the task-facing entry point for the "score replay" workflow
described in the batch specification: solve the minimum shared staging
capacity, materialize the per-output saturated accumulation record, and have
the independent auditor reconcile the actual execution record.

It re-exports the implementation from :mod:`tokentempo.score_batch` and
:mod:`tokentempo.score_audit` so that downstream checkers can import either
name.  The original scoreless replay rules remain in
:mod:`tokentempo.replay_audit`.
"""
from .score_batch import (  # noqa: F401
    SCHEMA, ManifestError, InfeasibleBatch,
    ScoreItem, OutputDevice, Batch,
    Assignment, Moment, ItemScore, Plan, BatchSolution,
    ExecutionEntry, ExecutionRecord,
    as_time, time_text, as_int, saturate, id_equal,
    manifest_from_dict, read_manifest, load_manifest,
    solve_batch, solve, solve_score_batch, find_minimum_schedule,
    schedule_score_batch, schedule_batch,
    minimum_capacity, minimum_shared_capacity,
    sweep_occupancy,
    execute_batch, execute_plan, run_score_workflow,
    solutions_equal, reconcile, contiguous_groups, hash_groups,
    solve_sharded, shard_consistency, ShardResult,
    demo_batch,
    solution_to_dict, record_to_dict, batch_to_dict, write_json,
    coerce_assignments, canonical_json,
)
from .score_audit import (  # noqa: F401
    AuditFailure, AuditReport, AuditFailed,
    audit_record, audit_file, verify_score_record, check_score_record,
    verify_execution_record, independent_minimum_capacity,
    recompute_record_occupancy, parse_record_dict, legacy_replay_check,
)
from .replay_audit import check_score_batch as audit_score_batch_bridge  # noqa: F401

__all__ = [
    'SCHEMA', 'ManifestError', 'InfeasibleBatch',
    'ScoreItem', 'OutputDevice', 'Batch', 'Assignment', 'Moment',
    'ItemScore', 'Plan', 'BatchSolution', 'ExecutionEntry', 'ExecutionRecord',
    'as_time', 'time_text', 'as_int', 'saturate', 'id_equal',
    'manifest_from_dict', 'read_manifest', 'load_manifest',
    'solve_batch', 'solve', 'solve_score_batch', 'find_minimum_schedule',
    'schedule_score_batch', 'schedule_batch', 'minimum_capacity',
    'minimum_shared_capacity', 'sweep_occupancy',
    'execute_batch', 'execute_plan', 'run_score_workflow',
    'solutions_equal', 'reconcile', 'contiguous_groups', 'hash_groups',
    'solve_sharded', 'shard_consistency', 'ShardResult', 'demo_batch',
    'solution_to_dict', 'record_to_dict', 'batch_to_dict', 'write_json',
    'coerce_assignments', 'canonical_json',
    'AuditFailure', 'AuditReport', 'AuditFailed',
    'audit_record', 'audit_file', 'verify_score_record',
    'check_score_record', 'verify_execution_record',
    'independent_minimum_capacity', 'recompute_record_occupancy',
    'parse_record_dict', 'legacy_replay_check',
    'audit_score_batch_bridge',
]
