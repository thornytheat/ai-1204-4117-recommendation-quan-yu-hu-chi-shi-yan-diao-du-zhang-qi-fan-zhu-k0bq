"""Command-line interface for mutually-exclusive domain scheduling and breach stop-loss."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

from mutex_holdout_guard.breach_tripwire import BreachTripwireService, GuardrailThreshold
from mutex_holdout_guard.core import (
    HoldoutDatabase,
    StaleSnapshotError,
    compute_config_hash,
    load_domain_config,
)
from mutex_holdout_guard.domain_slot_allocator import (
    BucketRange,
    DomainSlotAllocatorService,
    ExperimentSlotRequest,
)
from mutex_holdout_guard.guardrail_metric_agg import (
    GuardrailMetricAggService,
    MetricObservation,
)
from mutex_holdout_guard.holdout_audit_report import HoldoutAuditReportService
from mutex_holdout_guard.longterm_holdout_pool import (
    HoldoutPolicy,
    LongtermHoldoutPoolService,
    UserExposureEvent,
)
from mutex_holdout_guard.mutex_conflict_checker import (
    DomainClaim,
    MutexConflictCheckerService,
)
from mutex_holdout_guard.traffic_snapshot_store import TrafficSnapshotStoreService


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _default_config_path() -> Path:
    env_path = os.environ.get("HOLDOUT_CONFIG_PATH")
    if env_path:
        return Path(env_path)
    return _project_root() / "configs" / "mutex_domains.json"


def _sample_path(filename: str) -> Path:
    return _project_root() / "sample_data" / filename


def run_demo_workflow(
    *,
    db_path: str | Path | None = None,
    config_path: str | Path | None = None,
) -> dict[str, Any]:
    """Execute full allocation -> holdout -> breach -> reclaim -> audit demonstration."""
    cfg_path = Path(config_path) if config_path else _default_config_path()
    config = load_domain_config(cfg_path)
    config_hash = compute_config_hash(config)

    plan_fixture = json.loads(_sample_path("mutex_domain_plans.json").read_text(encoding="utf-8"))
    breach_fixture = json.loads(_sample_path("breach_reclaim_scenario.json").read_text(encoding="utf-8"))

    temp_dir: tempfile.TemporaryDirectory[str] | None = None
    if db_path is None:
        temp_dir = tempfile.TemporaryDirectory(prefix="holdout_demo_")
        effective_db = Path(temp_dir.name) / "demo.sqlite3"
    else:
        effective_db = Path(db_path)

    try:
        db = HoldoutDatabase(effective_db)
        domain_id = str(plan_fixture["domain_id"])
        domain_cfg = config["domains"][domain_id]
        total_buckets = int(config.get("total_buckets", 10000))

        allocator = DomainSlotAllocatorService(total_buckets=total_buckets)
        conflict_checker = MutexConflictCheckerService(total_buckets=total_buckets)
        holdout_svc = LongtermHoldoutPoolService()
        metric_svc = GuardrailMetricAggService(min_sample_size=int(domain_cfg["min_sample_size"]))
        snapshot_store = TrafficSnapshotStoreService(db)
        tripwire = BreachTripwireService(db, allocator, snapshot_store)
        auditor = HoldoutAuditReportService(db, snapshot_store)

        policy = HoldoutPolicy.from_dict(plan_fixture["holdout_policy"])
        requests = [
            ExperimentSlotRequest(
                experiment_id=item["experiment_id"],
                owner=item["owner"],
                weight=float(item["weight"]),
                priority=int(item["priority"]),
                frozen=bool(item.get("frozen", False)),
            )
            for item in plan_fixture["slot_requests"]
        ]
        plan = allocator.allocate_domain(
            domain_id=domain_id,
            requests=requests,
            holdout_range=policy.holdout_range,
        )
        scan = conflict_checker.verify_plan(plan)
        commit_v1 = snapshot_store.commit_plan(
            domain_id=domain_id,
            plan=plan,
            expected_version=0,
            config_hash=config_hash,
            reason="initial_mutex_allocation",
            timestamp=int(plan_fixture["decision_ts"]),
        )
        auditor.record_event(
            commit_v1.snapshot,
            "allocate",
            payload={"experiment_count": len(plan.allocations), "config_hash": config_hash},
            timestamp=int(plan_fixture["decision_ts"]),
        )

        events = [UserExposureEvent.from_dict(item) for item in plan_fixture["exposure_events"]]
        holdout_summary, _ = holdout_svc.evaluate_cohort_baseline(policy, events)
        isolation = holdout_svc.verify_plan_isolation(policy, plan)

        metric_name = str(breach_fixture["metric_name"])
        guardrail_cfg = domain_cfg["guardrails"][metric_name]
        threshold = GuardrailThreshold(
            metric_name=metric_name,
            max_relative_drop=float(guardrail_cfg["max_relative_drop"]),
            min_z_score=float(guardrail_cfg["min_z_score"]),
            direction=str(guardrail_cfg["direction"]),
            consecutive_windows_to_trip=int(domain_cfg["consecutive_windows_to_trip"]),
            min_sample_size=int(domain_cfg["min_sample_size"]),
        )
        ctrl_obs = MetricObservation(
            experiment_id=str(breach_fixture["experiment_id"]),
            arm="control",
            metric_name=metric_name,
            values=tuple(float(v) for v in breach_fixture["control"]["values"]),
            conversions=int(breach_fixture["control"]["conversions"]),
            exposures=int(breach_fixture["control"]["exposures"]),
        )
        trt_obs = MetricObservation(
            experiment_id=str(breach_fixture["experiment_id"]),
            arm="treatment",
            metric_name=metric_name,
            values=tuple(float(v) for v in breach_fixture["treatment"]["values"]),
            conversions=int(breach_fixture["treatment"]["conversions"]),
            exposures=int(breach_fixture["treatment"]["exposures"]),
        )
        comparison = metric_svc.compare_observations(ctrl_obs, trt_obs)
        reclaim_report = tripwire.evaluate_and_reclaim(
            domain_id=domain_id,
            comparison=comparison,
            threshold=threshold,
            config_hash=config_hash,
            holdout_policy=policy,
            window_index=int(breach_fixture["window_index"]),
            total_windows=int(breach_fixture["total_windows"]),
            previous_breach_streak=int(breach_fixture["previous_breach_streak"]),
            timestamp=int(plan_fixture["decision_ts"]) + 300,
        )
        latest_snap = snapshot_store.get_latest_snapshot(domain_id)
        if latest_snap is not None and reclaim_report.order is not None:
            auditor.record_event(
                latest_snap,
                "tripwire_reclaim",
                payload={"order_id": reclaim_report.order.order_id},
                timestamp=int(plan_fixture["decision_ts"]) + 301,
            )

        audit_report = auditor.generate_audit_report(domain_id, expected_holdout_policy=policy)
        return {
            "mode": "demo",
            "journal_mode": db.journal_mode(),
            "domain_id": domain_id,
            "initial_allocation": commit_v1.to_dict(),
            "conflict_scan": scan.to_dict(),
            "holdout_baseline": holdout_summary.to_dict(),
            "holdout_isolation": isolation,
            "guardrail_comparison": comparison.to_dict(),
            "reclaim_execution": reclaim_report.to_dict(),
            "audit_report": audit_report.to_dict(),
        }
    finally:
        if temp_dir is not None:
            temp_dir.cleanup()


def run_degraded_workflow(
    *,
    db_path: str | Path | None = None,
    config_path: str | Path | None = None,
) -> dict[str, Any]:
    """Run dirty/degraded fixture covering overlaps, stale writes, leakage, Welford, and zero arms."""
    cfg_path = Path(config_path) if config_path else _default_config_path()
    config = load_domain_config(cfg_path)
    config_hash_v1 = compute_config_hash(config)

    dirty = json.loads(_sample_path("degraded_edge_cases.json").read_text(encoding="utf-8"))
    domain_id = str(dirty["domain_id"])
    domain_cfg = config["domains"][domain_id]
    holdout_range = BucketRange(int(domain_cfg["holdout_start"]), int(domain_cfg["holdout_end"]))

    temp_dir: tempfile.TemporaryDirectory[str] | None = None
    if db_path is None:
        temp_dir = tempfile.TemporaryDirectory(prefix="holdout_degraded_")
        effective_db = Path(temp_dir.name) / "degraded.sqlite3"
    else:
        effective_db = Path(db_path)

    try:
        db = HoldoutDatabase(effective_db)
        allocator = DomainSlotAllocatorService(total_buckets=int(config["total_buckets"]))
        checker = MutexConflictCheckerService(total_buckets=int(config["total_buckets"]))
        holdout_svc = LongtermHoldoutPoolService()
        metric_svc = GuardrailMetricAggService(min_sample_size=int(domain_cfg["min_sample_size"]))
        store = TrafficSnapshotStoreService(db)

        claims = [DomainClaim.from_dict(item) for item in dirty["conflicting_claims"]]
        arbitration = checker.arbitrate(domain_id, claims, holdout_range=holdout_range)

        # Optimistic concurrency test (TRAP-26) + config-hash cache invalidation (TRAP-54)
        base_plan = allocator.allocate_domain(
            domain_id,
            [
                ExperimentSlotRequest("exp_base_a", "team_a", 0.5, priority=90),
                ExperimentSlotRequest("exp_base_b", "team_b", 0.5, priority=80),
            ],
            holdout_range=holdout_range,
        )
        store.commit_plan(
            domain_id,
            base_plan,
            expected_version=0,
            config_hash=config_hash_v1,
            reason="degraded_seed",
            timestamp=int(dirty["decision_ts"]),
        )
        stale_rejected = False
        stale_error_code = ""
        try:
            store.commit_plan(
                domain_id,
                base_plan,
                expected_version=int(dirty["stale_snapshot_expected_version"]),
                config_hash=config_hash_v1,
                reason="stale_overwrite_attempt",
                timestamp=int(dirty["decision_ts"]) + 10,
            )
        except StaleSnapshotError as exc:
            stale_rejected = True
            stale_error_code = exc.error_code

        _, hit_initial = store.get_routing_table(domain_id, config_hash_v1)
        _, hit_second = store.get_routing_table(domain_id, config_hash_v1)
        mutated_cfg = dict(config)
        mutated_cfg["policy_version"] = "2026.12.v2_hotfix"
        config_hash_v2 = compute_config_hash(mutated_cfg)
        entry_after_cfg, hit_after_cfg = store.get_routing_table(domain_id, config_hash_v2)

        # Temporal leakage barrier (TRAP-42)
        leak_events = [UserExposureEvent.from_dict(ev) for ev in dirty["leakage_events"]]
        leak_audit = holdout_svc.enforce_temporal_barrier(leak_events, int(dirty["decision_ts"]))

        # Welford huge-offset stability (TRAP-32)
        huge_obs = MetricObservation(
            experiment_id="exp_huge_offset",
            arm="treatment",
            metric_name="cumulative_gmv_offset",
            values=tuple(float(v) for v in dirty["huge_offset_series"]),
            conversions=10,
            exposures=10,
        )
        huge_snap = metric_svc.summarize_observation(huge_obs)

        # Empty arm & zero conversion guard (TRAP-43)
        empty_cfg = dirty["empty_arm_comparison"]
        empty_comp = metric_svc.compare_observations(
            MetricObservation(
                experiment_id=empty_cfg["experiment_id"],
                arm="control",
                metric_name=empty_cfg["metric_name"],
                values=tuple(float(v) for v in empty_cfg["control"]["values"]),
                conversions=int(empty_cfg["control"]["conversions"]),
                exposures=int(empty_cfg["control"]["exposures"]),
            ),
            MetricObservation(
                experiment_id=empty_cfg["experiment_id"],
                arm="treatment",
                metric_name=empty_cfg["metric_name"],
                values=tuple(float(v) for v in empty_cfg["treatment"]["values"]),
                conversions=int(empty_cfg["treatment"]["conversions"]),
                exposures=int(empty_cfg["treatment"]["exposures"]),
            ),
        )

        return {
            "mode": "degraded",
            "domain_id": domain_id,
            "conflict_arbitration": arbitration.to_dict(),
            "optimistic_lock": {
                "stale_write_rejected": stale_rejected,
                "error_code": stale_error_code,
            },
            "config_hash_cache": {
                "hit_initial": hit_initial,
                "hit_second": hit_second,
                "hit_after_config_change": hit_after_cfg,
                "rebuilt_config_hash": entry_after_cfg.config_hash,
                "cache_stats": store.cache_stats(),
            },
            "temporal_leakage_audit": leak_audit.to_dict(),
            "welford_huge_offset": huge_snap.to_dict(),
            "empty_arm_comparison": empty_comp.to_dict(),
        }
    finally:
        if temp_dir is not None:
            temp_dir.cleanup()


def _run_operational_command(args: argparse.Namespace) -> dict[str, Any]:
    from mutex_holdout_guard.api import handle_holdout_api

    db_path = args.db_path or os.environ.get("HOLDOUT_DB_PATH", "/tmp/mutex_holdout_guard.sqlite3")
    config_path = args.config or str(_default_config_path())
    payload = json.loads(Path(args.input).read_text(encoding="utf-8")) if getattr(args, "input", None) else {}

    route_map = {
        "allocate": ("POST", "/api/slots/allocate"),
        "evaluate": ("POST", "/api/guardrail/evaluate"),
        "reclaim": ("POST", "/api/slots/reclaim"),
        "rollback": ("POST", "/api/rollback/submit"),
        "audit": ("GET", f"/api/audit?domain_id={getattr(args, 'domain_id', 'home_feed_ranker')}"),
    }
    method, route = route_map[args.command]
    status, response = handle_holdout_api(
        method=method,
        path=route,
        body=payload if method == "POST" else None,
        db_path=db_path,
        config_path=config_path,
    )
    return {"http_status": status, "result": response}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mutex-holdout-guard",
        description="E-commerce recommendation mutex domain scheduler and guardrail tripwire CLI",
    )
    parser.add_argument("--db-path", default=None, help="Path to SQLite WAL database")
    parser.add_argument("--config", default=None, help="Path to mutex_domains.json config")

    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("demo", help="Run full normal allocation, breach stop-loss, and audit demo")
    sub.add_parser("degraded", help="Run degraded edge-case suite (overlaps, stale lock, leakage, Welford)")

    alloc_p = sub.add_parser("allocate", help="Allocate mutually-exclusive slots from JSON payload")
    alloc_p.add_argument("--input", required=True, help="JSON file with allocation request")

    eval_p = sub.add_parser("evaluate", help="Evaluate guardrail observations from JSON payload")
    eval_p.add_argument("--input", required=True, help="JSON file with guardrail observations")

    reclaim_p = sub.add_parser("reclaim", help="Reclaim experiment slots on breach from JSON payload")
    reclaim_p.add_argument("--input", required=True, help="JSON file with reclaim request")

    rollback_p = sub.add_parser("rollback", help="Selectively withdraw an erroneous published experiment")
    rollback_p.add_argument("--input", required=True, help="JSON file with rollback request")

    audit_p = sub.add_parser("audit", help="Generate cross-module conservation and ledger audit report")
    audit_p.add_argument("--domain-id", default="home_feed_ranker", help="Domain identifier")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "demo":
        output = run_demo_workflow(db_path=args.db_path, config_path=args.config)
    elif args.command == "degraded":
        output = run_degraded_workflow(db_path=args.db_path, config_path=args.config)
    else:
        output = _run_operational_command(args)
    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
