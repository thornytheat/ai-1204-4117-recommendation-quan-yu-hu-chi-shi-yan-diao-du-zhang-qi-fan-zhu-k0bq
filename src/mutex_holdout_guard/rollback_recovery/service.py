"""Service facade for selective publish rollback with idempotency and conflict arbitration."""

from __future__ import annotations

import time

from mutex_holdout_guard.core.holdout_db import (
    HoldoutGuardError,
    RollbackConflictError,
    RollbackExpiredError,
    StaleSnapshotError,
)
from mutex_holdout_guard.holdout_audit_report.service import HoldoutAuditReportService
from mutex_holdout_guard.traffic_snapshot_store.service import TrafficSnapshotStoreService

from .contracts import (
    ROLLBACK_STATUS_EXECUTED,
    ROLLBACK_STATUS_NOT_FOUND,
    RollbackExecutionReport,
    RollbackOrder,
    RollbackRequest,
)
from .recovery_planner import build_selective_rollback_plan
from .rollback_registry import RollbackRegistry


class RollbackRecoveryService:
    """Withdraws erroneous published experiments without taking healthy siblings offline."""

    def __init__(
        self,
        snapshot_store: TrafficSnapshotStoreService,
        auditor: HoldoutAuditReportService,
        registry: RollbackRegistry | None = None,
    ) -> None:
        self.snapshot_store = snapshot_store
        self.auditor = auditor
        self.registry = registry or RollbackRegistry(snapshot_store.db)

    # ------------------------------------------------------------------ public API

    def submit_rollback(
        self,
        request: RollbackRequest,
        *,
        config_hash: str,
        timestamp: int | None = None,
    ) -> RollbackExecutionReport:
        """Submit (or idempotently retry) a selective rollback order.

        The same ``rollback_id`` takes effect exactly once: retries return the persisted
        terminal order with ``idempotent_replay=True`` and never commit a second snapshot.
        """
        ts = int(time.time()) if timestamp is None else int(timestamp)

        existing = self.registry.fetch(request.domain_id, request.rollback_id)
        if existing is not None:
            return self._report_for_stored_order(existing, idempotent_replay=True)

        latest = self.snapshot_store.get_latest_snapshot(request.domain_id)
        if latest is None:
            raise HoldoutGuardError(
                f"Cannot roll back domain {request.domain_id}: no committed snapshot exists"
            )

        anchor = self.registry.resolve_anchor_state(
            domain_id=request.domain_id,
            target_version=request.target_version,
        )
        if not anchor["anchor_exists"]:
            raise HoldoutGuardError(
                f"Rollback target version {request.target_version} does not exist for "
                f"domain {request.domain_id}"
            )

        # Late order: a newer effective traffic decision (publish or stop-loss reclaim) has
        # already advanced the domain past the anchored publish. The stale order expires and
        # must never overwrite decisions that took effect afterwards.
        if anchor["moved_past_anchor"]:
            detail = (
                f"Rollback anchor version {request.target_version} superseded by current "
                f"version {anchor['current_version']}; later effective traffic decisions are preserved"
            )
            order = self.registry.insert_pending(
                rollback_id=request.rollback_id,
                domain_id=request.domain_id,
                target_version=request.target_version,
                base_version=latest.version,
                experiment_ids=request.experiment_ids,
                reason=request.reason,
                timestamp=ts,
            )
            order = self.registry.mark_superseded(
                domain_id=request.domain_id,
                rollback_id=request.rollback_id,
                detail=detail,
                timestamp=ts,
            )
            raise RollbackExpiredError(
                detail,
                details={"rollback_id": request.rollback_id, "order": order.to_dict()},
            )

        # Anchor version is still the current effective version: register the order first so
        # the idempotency key survives even if a concurrent publish interrupts execution.
        order = self.registry.insert_pending(
            rollback_id=request.rollback_id,
            domain_id=request.domain_id,
            target_version=request.target_version,
            base_version=latest.version,
            experiment_ids=request.experiment_ids,
            reason=request.reason,
            timestamp=ts,
        )
        return self._execute_order(order, config_hash=config_hash, timestamp=ts)

    def get_order(self, domain_id: str, rollback_id: str) -> RollbackOrder:
        order = self.registry.fetch(domain_id, rollback_id)
        if order is None:
            raise HoldoutGuardError(
                f"Rollback order {rollback_id} not found for domain {domain_id}"
            )
        return order

    def list_orders(self, domain_id: str) -> list[RollbackOrder]:
        return self.registry.list_orders(domain_id)

    # --------------------------------------------------------------- execution flow

    def _execute_order(
        self,
        order: RollbackOrder,
        *,
        config_hash: str,
        timestamp: int,
    ) -> RollbackExecutionReport:
        """Execute a pending order, parking it in conflict if a publish raced ahead."""
        latest = self.snapshot_store.get_latest_snapshot(order.domain_id)
        if latest is None:
            raise HoldoutGuardError(
                f"Cannot roll back domain {order.domain_id}: snapshot disappeared"
            )

        # A concurrent publish committed after the anchor point. Park the order: the newer
        # split must never be rewritten back to old values.
        if latest.version != order.target_version:
            detail = (
                f"Concurrent publish detected: expected version {order.target_version}, "
                f"current version {latest.version}; rollback parked without mutating the new split"
            )
            parked = self.registry.park_conflict(
                domain_id=order.domain_id,
                rollback_id=order.rollback_id,
                detail=detail,
                timestamp=timestamp,
            )
            raise RollbackConflictError(
                detail,
                details={"rollback_id": order.rollback_id, "order": parked.to_dict()},
            )

        plan = build_selective_rollback_plan(latest, order.experiment_ids)

        if plan.status == ROLLBACK_STATUS_NOT_FOUND:
            detail = (
                "All requested experiments already absent from the effective snapshot: "
                + ",".join(plan.absent_experiments)
            )
            parked = self.registry.mark_not_found(
                domain_id=order.domain_id,
                rollback_id=order.rollback_id,
                detail=detail,
                timestamp=timestamp,
            )
            return RollbackExecutionReport(
                order=parked,
                withdrawn_experiments=(),
                retained_experiments=plan.retained_experiments,
                absent_experiments=plan.absent_experiments,
                idempotent_replay=False,
                snapshot=latest,
            )

        assert plan.updated_plan is not None
        # Optimistic commit: the snapshot registry raises StaleSnapshotError if a publish lands
        # in the same race window. Convert that into a parked conflict instead of corrupting state.
        try:
            commit_res = self.snapshot_store.commit_plan(
                domain_id=order.domain_id,
                plan=plan.updated_plan,
                expected_version=latest.version,
                config_hash=config_hash,
                reason=(
                    f"selective_rollback:{order.rollback_id}:"
                    + ",".join(plan.withdrawn_experiments)
                ),
                timestamp=timestamp,
            )
        except StaleSnapshotError as exc:
            detail = (
                f"Concurrent publish won the optimistic lock at version {latest.version}; "
                "rollback parked without mutating the new split"
            )
            parked = self.registry.park_conflict(
                domain_id=order.domain_id,
                rollback_id=order.rollback_id,
                detail=detail,
                timestamp=timestamp,
            )
            raise RollbackConflictError(
                detail,
                details={"rollback_id": order.rollback_id, "order": parked.to_dict()},
            ) from exc

        executed = self.registry.mark_executed(
            domain_id=order.domain_id,
            rollback_id=order.rollback_id,
            new_snapshot_version=commit_res.snapshot.version,
            reclaimed_buckets=plan.reclaimed_buckets,
            timestamp=timestamp,
        )
        self.auditor.record_event(
            commit_res.snapshot,
            "selective_rollback",
            payload={
                "rollback_id": order.rollback_id,
                "target_version": order.target_version,
                "withdrawn_experiments": list(plan.withdrawn_experiments),
                "retained_experiments": list(plan.retained_experiments),
                "reclaimed_buckets": plan.reclaimed_buckets,
                "holdout_untouched": plan.holdout_untouched,
            },
            timestamp=timestamp,
        )
        return RollbackExecutionReport(
            order=executed,
            withdrawn_experiments=plan.withdrawn_experiments,
            retained_experiments=plan.retained_experiments,
            absent_experiments=plan.absent_experiments,
            idempotent_replay=False,
            snapshot=commit_res.snapshot,
        )

    def _report_for_stored_order(
        self,
        order: RollbackOrder,
        *,
        idempotent_replay: bool,
    ) -> RollbackExecutionReport:
        """Rebuild a report for a previously persisted order without re-executing it."""
        snapshot = None
        if order.new_snapshot_version is not None:
            snapshot = self.snapshot_store.get_snapshot_version(
                order.domain_id, order.new_snapshot_version
            )
        return RollbackExecutionReport(
            order=order,
            withdrawn_experiments=(
                tuple(order.experiment_ids) if order.status == ROLLBACK_STATUS_EXECUTED else ()
            ),
            retained_experiments=(),
            absent_experiments=(
                tuple(order.experiment_ids) if order.status == ROLLBACK_STATUS_NOT_FOUND else ()
            ),
            idempotent_replay=idempotent_replay,
            snapshot=snapshot,
        )
