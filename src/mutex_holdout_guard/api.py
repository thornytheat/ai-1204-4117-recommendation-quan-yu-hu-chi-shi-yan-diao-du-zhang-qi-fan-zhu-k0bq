"""Pure stdlib HTTP JSON API and ThreadingHTTPServer for mutex_holdout_guard."""

from __future__ import annotations

import argparse
import json
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from mutex_holdout_guard.breach_tripwire import (
    BreachTripwireService,
    GuardrailThreshold,
    TripwireEvaluation,
)
from mutex_holdout_guard.core import (
    HoldoutDatabase,
    HoldoutGuardError,
    RollbackConflictError,
    RollbackExpiredError,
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
from mutex_holdout_guard.longterm_holdout_pool import HoldoutPolicy
from mutex_holdout_guard.mutex_conflict_checker import MutexConflictCheckerService
from mutex_holdout_guard.rollback_recovery import RollbackRecoveryService, RollbackRequest
from mutex_holdout_guard.traffic_snapshot_store import TrafficSnapshotStoreService

API_ROUTES = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and SQLite WAL status check"},
    {"method": "GET", "path": "/routes", "summary": "List available JSON API routes"},
    {"method": "POST", "path": "/api/slots/allocate", "summary": "Allocate 10,000-bucket mutex domain slots"},
    {"method": "POST", "path": "/api/guardrail/evaluate", "summary": "Aggregate guardrail metrics and evaluate sequential tripwire"},
    {"method": "POST", "path": "/api/slots/reclaim", "summary": "Execute stop-loss slot reclamation and commit new snapshot"},
    {"method": "POST", "path": "/api/rollback/submit", "summary": "Selectively withdraw an erroneous published experiment, retaining healthy siblings"},
    {"method": "GET", "path": "/api/rollback/orders", "summary": "List rollback orders and their lifecycle status for a domain"},
    {"method": "GET", "path": "/api/audit", "summary": "Reconcile bucket conservation, holdout integrity, and WAL ledger"},
)


def _default_config_path() -> Path:
    env_cfg = os.environ.get("HOLDOUT_CONFIG_PATH")
    if env_cfg:
        return Path(env_cfg)
    return Path(__file__).resolve().parents[2] / "configs" / "mutex_domains.json"


def _default_db_path() -> Path:
    return Path(os.environ.get("HOLDOUT_DB_PATH", "/tmp/mutex_holdout_guard.sqlite3"))


def _build_services(db_path: str | Path, config_path: str | Path) -> dict[str, Any]:
    config = load_domain_config(config_path)
    config_hash = compute_config_hash(config)
    total_buckets = int(config.get("total_buckets", 10000))
    db = HoldoutDatabase(db_path)
    allocator = DomainSlotAllocatorService(total_buckets=total_buckets)
    checker = MutexConflictCheckerService(total_buckets=total_buckets)
    store = TrafficSnapshotStoreService(db)
    tripwire = BreachTripwireService(db, allocator, store)
    auditor = HoldoutAuditReportService(db, store)
    rollback_svc = RollbackRecoveryService(store, auditor)
    return {
        "config": config,
        "config_hash": config_hash,
        "db": db,
        "allocator": allocator,
        "checker": checker,
        "store": store,
        "tripwire": tripwire,
        "auditor": auditor,
        "rollback": rollback_svc,
    }


def _handle_allocate(body: dict[str, Any], ctx: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    domain_id = str(body.get("domain_id", "home_feed_ranker"))
    domains = ctx["config"]["domains"]
    if domain_id not in domains:
        return 404, {"error": f"Unknown domain_id: {domain_id}"}
    domain_cfg = domains[domain_id]

    holdout_start = int(body.get("holdout_start", domain_cfg["holdout_start"]))
    holdout_end = int(body.get("holdout_end", domain_cfg["holdout_end"]))
    holdout_range = BucketRange(holdout_start, holdout_end)
    fill_ratio = float(body.get("fill_ratio", 1.0))

    raw_requests = body.get("slot_requests") or []
    if not raw_requests:
        return 400, {"error": "slot_requests must be a non-empty list"}

    requests = [
        ExperimentSlotRequest(
            experiment_id=str(item["experiment_id"]),
            owner=str(item.get("owner", "rec_team")),
            weight=float(item["weight"]),
            priority=int(item.get("priority", 50)),
            frozen=bool(item.get("frozen", False)),
        )
        for item in raw_requests
    ]

    plan = ctx["allocator"].allocate_domain(
        domain_id=domain_id,
        requests=requests,
        holdout_range=holdout_range,
        fill_ratio=fill_ratio,
    )
    scan = ctx["checker"].verify_plan(plan)
    if not scan.is_mutually_exclusive:
        return 409, {"error": "Mutual exclusion check failed", "scan": scan.to_dict()}

    latest = ctx["store"].get_latest_snapshot(domain_id)
    expected_version = int(body["expected_version"]) if "expected_version" in body else (latest.version if latest else 0)
    ts = int(body.get("timestamp", time.time()))

    commit_res = ctx["store"].commit_plan(
        domain_id=domain_id,
        plan=plan,
        expected_version=expected_version,
        config_hash=ctx["config_hash"],
        reason=str(body.get("reason", "api_slot_allocate")),
        timestamp=ts,
    )
    entry = ctx["auditor"].record_event(
        commit_res.snapshot,
        "allocate",
        payload={"experiment_count": len(plan.allocations), "config_hash": ctx["config_hash"]},
        timestamp=ts,
    )
    return 200, {
        "commit": commit_res.to_dict(),
        "conflict_scan": scan.to_dict(),
        "ledger_entry": entry.to_dict(),
    }


def _handle_evaluate(body: dict[str, Any], ctx: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    domain_id = str(body.get("domain_id", "home_feed_ranker"))
    domains = ctx["config"]["domains"]
    if domain_id not in domains:
        return 404, {"error": f"Unknown domain_id: {domain_id}"}
    domain_cfg = domains[domain_id]

    experiment_id = str(body.get("experiment_id", ""))
    metric_name = str(body.get("metric_name", ""))
    if not experiment_id or not metric_name:
        return 400, {"error": "experiment_id and metric_name are required"}

    guardrail_cfg = domain_cfg["guardrails"].get(
        metric_name,
        {"max_relative_drop": 0.05, "min_z_score": -2.33, "direction": "higher_is_better"},
    )
    min_samples = int(body.get("min_sample_size", domain_cfg["min_sample_size"]))
    metric_svc = GuardrailMetricAggService(min_sample_size=min_samples)

    ctrl_raw = body.get("control") or {}
    trt_raw = body.get("treatment") or {}
    ctrl_obs = MetricObservation(
        experiment_id=experiment_id,
        arm="control",
        metric_name=metric_name,
        values=tuple(float(v) for v in ctrl_raw.get("values", ())),
        conversions=int(ctrl_raw.get("conversions", 0)),
        exposures=int(ctrl_raw.get("exposures", len(ctrl_raw.get("values", ())))),
    )
    trt_obs = MetricObservation(
        experiment_id=experiment_id,
        arm="treatment",
        metric_name=metric_name,
        values=tuple(float(v) for v in trt_raw.get("values", ())),
        conversions=int(trt_raw.get("conversions", 0)),
        exposures=int(trt_raw.get("exposures", len(trt_raw.get("values", ())))),
    )
    comparison = metric_svc.compare_observations(ctrl_obs, trt_obs, min_sample_size=min_samples)

    threshold = GuardrailThreshold(
        metric_name=metric_name,
        max_relative_drop=float(guardrail_cfg["max_relative_drop"]),
        min_z_score=float(guardrail_cfg["min_z_score"]),
        direction=str(guardrail_cfg["direction"]),
        consecutive_windows_to_trip=int(domain_cfg["consecutive_windows_to_trip"]),
        min_sample_size=min_samples,
    )
    auto_reclaim = bool(body.get("auto_reclaim", False))
    window_index = int(body.get("window_index", 1))
    total_windows = int(body.get("total_windows", 1))
    prev_streak = int(body.get("previous_breach_streak", 0))
    ts = int(body.get("timestamp", time.time()))

    if auto_reclaim:
        policy = HoldoutPolicy(
            domain_id=domain_id,
            holdout_range=BucketRange(int(domain_cfg["holdout_start"]), int(domain_cfg["holdout_end"])),
            hash_salt=str(domain_cfg["hash_salt"]),
            cohort_epoch="api_policy",
            cutoff_ts=ts,
            total_buckets=int(ctx["config"].get("total_buckets", 10000)),
        )
        exec_report = ctx["tripwire"].evaluate_and_reclaim(
            domain_id=domain_id,
            comparison=comparison,
            threshold=threshold,
            config_hash=ctx["config_hash"],
            holdout_policy=policy,
            window_index=window_index,
            total_windows=total_windows,
            previous_breach_streak=prev_streak,
            timestamp=ts,
        )
        if exec_report.order is not None:
            latest = ctx["store"].get_latest_snapshot(domain_id)
            if latest is not None:
                ctx["auditor"].record_event(
                    latest,
                    "tripwire_reclaim",
                    payload={"order_id": exec_report.order.order_id},
                    timestamp=ts,
                )
        return 200, {
            "comparison": comparison.to_dict(),
            "reclaim_execution": exec_report.to_dict(),
        }

    evaluation = ctx["tripwire"].evaluate(
        domain_id=domain_id,
        comparison=comparison,
        threshold=threshold,
        window_index=window_index,
        total_windows=total_windows,
        previous_breach_streak=prev_streak,
    )
    return 200, {
        "comparison": comparison.to_dict(),
        "evaluation": evaluation.to_dict(),
    }


def _handle_reclaim(body: dict[str, Any], ctx: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    domain_id = str(body.get("domain_id", "home_feed_ranker"))
    experiment_id = str(body.get("experiment_id", ""))
    metric_name = str(body.get("metric_name", "manual_stop_loss"))
    if not experiment_id:
        return 400, {"error": "experiment_id is required"}

    ts = int(body.get("timestamp", time.time()))
    synthetic_eval = TripwireEvaluation(
        domain_id=domain_id,
        experiment_id=experiment_id,
        metric_name=metric_name,
        severity="breach",
        should_trip=True,
        effective_drop=float(body.get("relative_drop", 0.05)),
        effective_z=float(body.get("z_score", -3.0)),
        critical_z=-2.33,
        window_index=1,
        total_windows=1,
        breach_streak=2,
        reasons=("explicit_reclaim_request",),
    )
    exec_report = ctx["tripwire"].execute_stop_loss_reclaim(
        domain_id=domain_id,
        experiment_id=experiment_id,
        metric_name=metric_name,
        evaluation=synthetic_eval,
        config_hash=ctx["config_hash"],
        timestamp=ts,
    )
    latest = ctx["store"].get_latest_snapshot(domain_id)
    if latest is not None and exec_report.order is not None:
        ctx["auditor"].record_event(
            latest,
            "manual_reclaim",
            payload={"order_id": exec_report.order.order_id, "experiment_id": experiment_id},
            timestamp=ts,
        )
    return 200, exec_report.to_dict()


def _handle_rollback_submit(body: dict[str, Any], ctx: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    domain_id = str(body.get("domain_id", "home_feed_ranker"))
    domains = ctx["config"]["domains"]
    if domain_id not in domains:
        return 404, {"error": f"Unknown domain_id: {domain_id}"}

    rollback_id = str(body.get("rollback_id", "")).strip()
    if not rollback_id:
        return 400, {"error": "rollback_id is required for idempotent rollback processing"}
    raw_experiments = body.get("experiment_ids") or []
    if not isinstance(raw_experiments, list) or not raw_experiments:
        return 400, {"error": "experiment_ids must be a non-empty list"}
    if "target_version" not in body:
        return 400, {"error": "target_version must anchor the publish being withdrawn"}

    ts = int(body.get("timestamp", time.time()))
    request = RollbackRequest(
        rollback_id=rollback_id,
        domain_id=domain_id,
        experiment_ids=tuple(str(item) for item in raw_experiments),
        target_version=int(body["target_version"]),
        reason=str(body.get("reason", "api_selective_rollback")),
        timestamp=ts,
    )
    report = ctx["rollback"].submit_rollback(
        request,
        config_hash=ctx["config_hash"],
        timestamp=ts,
    )
    return 200, report.to_dict()


def _handle_rollback_orders(
    query: dict[str, list[str]],
    ctx: dict[str, Any],
) -> tuple[int, dict[str, Any]]:
    domain_id = query.get("domain_id", ["home_feed_ranker"])[0]
    rollback_id = query.get("rollback_id", [None])[0]
    if rollback_id:
        order = ctx["rollback"].get_order(domain_id, rollback_id)
        return 200, {"orders": [order.to_dict()]}
    orders = ctx["rollback"].list_orders(domain_id)
    return 200, {"domain_id": domain_id, "orders": [order.to_dict() for order in orders]}


def handle_holdout_api(
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
    *,
    db_path: str | Path | None = None,
    config_path: str | Path | None = None,
) -> tuple[int, dict[str, Any]]:
    """Pure in-process API router usable by both ThreadingHTTPServer and unit tests."""
    parsed = urlparse(path)
    route = parsed.path.rstrip("/") or "/"
    query = parse_qs(parsed.query)
    eff_db = db_path if db_path is not None else _default_db_path()
    eff_cfg = config_path if config_path is not None else _default_config_path()

    try:
        if method == "GET" and route == "/healthz":
            db = HoldoutDatabase(eff_db)
            return 200, {
                "status": "ok",
                "service": "mutex_holdout_guard",
                "journal_mode": db.journal_mode(),
            }
        if method == "GET" and route == "/routes":
            return 200, {"routes": list(API_ROUTES)}

        ctx = _build_services(eff_db, eff_cfg)
        if method == "POST" and route == "/api/slots/allocate":
            return _handle_allocate(body or {}, ctx)
        if method == "POST" and route == "/api/guardrail/evaluate":
            return _handle_evaluate(body or {}, ctx)
        if method == "POST" and route == "/api/slots/reclaim":
            return _handle_reclaim(body or {}, ctx)
        if method == "POST" and route == "/api/rollback/submit":
            return _handle_rollback_submit(body or {}, ctx)
        if method == "GET" and route == "/api/rollback/orders":
            return _handle_rollback_orders(query, ctx)
        if method == "GET" and route == "/api/audit":
            domain_id = query.get("domain_id", ["home_feed_ranker"])[0]
            report = ctx["auditor"].generate_audit_report(domain_id)
            return 200, report.to_dict()

        return 404, {"error": f"Route not found: {method} {route}"}
    except RollbackConflictError as exc:
        # Concurrent publish raced ahead: order is parked in conflict, the new split is kept.
        return 409, exc.to_payload()
    except RollbackExpiredError as exc:
        # Late rollback targeting an already superseded publish: expired without overwriting.
        return 410, exc.to_payload()
    except StaleSnapshotError as exc:
        return 409, exc.to_payload()
    except HoldoutGuardError as exc:
        return 400, exc.to_payload()
    except ValueError as exc:
        return 400, {"error_code": "INVALID_ARGUMENT", "message": str(exc)}


def create_http_server(
    host: str,
    port: int,
    *,
    db_path: str | Path | None = None,
    config_path: str | Path | None = None,
) -> ThreadingHTTPServer:
    """Build a ThreadingHTTPServer dispatching requests to handle_holdout_api."""
    eff_db = db_path if db_path is not None else _default_db_path()
    eff_cfg = config_path if config_path is not None else _default_config_path()

    class HoldoutRequestHandler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
            encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:  # noqa: N802
            status, payload = handle_holdout_api(
                "GET",
                self.path,
                None,
                db_path=eff_db,
                config_path=eff_cfg,
            )
            self._send_json(status, payload)

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            try:
                body = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError as exc:
                self._send_json(400, {"error_code": "INVALID_JSON", "message": str(exc)})
                return
            status, payload = handle_holdout_api(
                "POST",
                self.path,
                body,
                db_path=eff_db,
                config_path=eff_cfg,
            )
            self._send_json(status, payload)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    return ThreadingHTTPServer((host, port), HoldoutRequestHandler)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Start mutex_holdout_guard stdlib HTTP API server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db-path", default=None)
    parser.add_argument("--config", default=None)
    args = parser.parse_args(argv)
    server = create_http_server(
        args.host,
        args.port,
        db_path=args.db_path,
        config_path=args.config,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
