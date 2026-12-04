"""Service facade for guardrail breach evaluation, stop-loss orders, and slot reclamation."""

from __future__ import annotations

import time

from mutex_holdout_guard.core.holdout_db import HoldoutDatabase, HoldoutGuardError
from mutex_holdout_guard.domain_slot_allocator.service import DomainSlotAllocatorService
from mutex_holdout_guard.guardrail_metric_agg.contracts import GuardrailComparison
from mutex_holdout_guard.longterm_holdout_pool.contracts import HoldoutPolicy
from mutex_holdout_guard.traffic_snapshot_store.service import TrafficSnapshotStoreService

from .contracts import (
    GuardrailThreshold,
    ReclaimExecutionReport,
    StopLossOrder,
    TripwireEvaluation,
)
from .sequential_detector import build_order_id, evaluate_sequential_breach


class BreachTripwireService:
    """Detects guardrail breaches, persists stop-loss orders, and reclaims domain slots."""

    def __init__(
        self,
        db: HoldoutDatabase,
        allocator: DomainSlotAllocatorService,
        snapshot_store: TrafficSnapshotStoreService,
    ) -> None:
        self.db = db
        self.allocator = allocator
        self.snapshot_store = snapshot_store

    def evaluate(
        self,
        domain_id: str,
        comparison: GuardrailComparison,
        threshold: GuardrailThreshold,
        *,
        window_index: int = 1,
        total_windows: int = 1,
        previous_breach_streak: int = 0,
    ) -> TripwireEvaluation:
        """Evaluate whether a guardrail comparison warrants stop-loss activation."""
        return evaluate_sequential_breach(
            domain_id=domain_id,
            comparison=comparison,
            threshold=threshold,
            window_index=window_index,
            total_windows=total_windows,
            previous_breach_streak=previous_breach_streak,
        )

    def evaluate_and_reclaim(
        self,
        domain_id: str,
        comparison: GuardrailComparison,
        threshold: GuardrailThreshold,
        *,
        config_hash: str,
        holdout_policy: HoldoutPolicy | None = None,
        window_index: int = 1,
        total_windows: int = 1,
        previous_breach_streak: int = 0,
        timestamp: int | None = None,
    ) -> ReclaimExecutionReport:
        """Evaluate breach and, if tripped, reclaim buckets and commit new WAL snapshot."""
        ts = int(time.time()) if timestamp is None else int(timestamp)
        evaluation = self.evaluate(
            domain_id=domain_id,
            comparison=comparison,
            threshold=threshold,
            window_index=window_index,
            total_windows=total_windows,
            previous_breach_streak=previous_breach_streak,
        )
        if not evaluation.should_trip:
            return ReclaimExecutionReport(
                evaluation=evaluation,
                order=None,
                reclaimed_buckets=0,
                new_snapshot_version=None,
                holdout_untouched=True,
            )

        return self.execute_stop_loss_reclaim(
            domain_id=domain_id,
            experiment_id=comparison.experiment_id,
            metric_name=comparison.metric_name,
            evaluation=evaluation,
            config_hash=config_hash,
            holdout_policy=holdout_policy,
            timestamp=ts,
        )

    def execute_stop_loss_reclaim(
        self,
        domain_id: str,
        experiment_id: str,
        metric_name: str,
        *,
        evaluation: TripwireEvaluation,
        config_hash: str,
        holdout_policy: HoldoutPolicy | None = None,
        timestamp: int | None = None,
    ) -> ReclaimExecutionReport:
        """Reclaim a breached experiment's slots, commit snapshot, and record stop-loss order."""
        ts = int(time.time()) if timestamp is None else int(timestamp)
        latest = self.snapshot_store.get_latest_snapshot(domain_id)
        if latest is None:
            raise HoldoutGuardError(f"Cannot reclaim {experiment_id}: no snapshot for {domain_id}")

        original_holdout = latest.plan.holdout_range
        reclaim_res = self.allocator.reclaim_experiment_slot(latest.plan, experiment_id)
        updated_plan = reclaim_res.updated_plan

        holdout_untouched = updated_plan.holdout_range == original_holdout
        if holdout_policy is not None:
            holdout_untouched = holdout_untouched and (
                updated_plan.holdout_range == holdout_policy.holdout_range
            )

        commit_res = self.snapshot_store.commit_plan(
            domain_id=domain_id,
            plan=updated_plan,
            expected_version=latest.version,
            config_hash=config_hash,
            reason=f"tripwire_reclaim:{experiment_id}:{metric_name}",
            timestamp=ts,
        )

        order = StopLossOrder(
            order_id=build_order_id(domain_id, experiment_id, metric_name, ts),
            domain_id=domain_id,
            experiment_id=experiment_id,
            metric_name=metric_name,
            severity=evaluation.severity,
            relative_drop=evaluation.effective_drop,
            z_score=evaluation.effective_z,
            reclaimed_buckets=reclaim_res.reclaimed_buckets,
            snapshot_version=commit_res.snapshot.version,
            status="reclaimed" if reclaim_res.reclaimed_buckets > 0 else "already_reclaimed",
            created_at=ts,
        )
        self._persist_order(order)

        return ReclaimExecutionReport(
            evaluation=evaluation,
            order=order,
            reclaimed_buckets=reclaim_res.reclaimed_buckets,
            new_snapshot_version=commit_res.snapshot.version,
            holdout_untouched=holdout_untouched,
        )

    def _persist_order(self, order: StopLossOrder) -> None:
        with self.db.write_transaction() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO stop_loss_orders "
                "(order_id, domain_id, experiment_id, metric_name, severity, relative_drop, "
                "z_score, reclaimed_buckets, snapshot_version, status, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    order.order_id,
                    order.domain_id,
                    order.experiment_id,
                    order.metric_name,
                    order.severity,
                    order.relative_drop,
                    order.z_score,
                    order.reclaimed_buckets,
                    order.snapshot_version,
                    order.status,
                    order.created_at,
                ),
            )

    def list_orders(self, domain_id: str) -> list[StopLossOrder]:
        """List all persisted stop-loss orders for a traffic domain."""
        with self.db.read_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM stop_loss_orders WHERE domain_id = ? ORDER BY created_at DESC, order_id ASC",
                (domain_id,),
            ).fetchall()
        return [StopLossOrder.from_row(row) for row in rows]
