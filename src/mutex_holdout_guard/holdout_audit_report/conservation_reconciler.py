"""Cross-module bucket conservation reconciler and SHA-256 audit ledger hash chain."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Sequence

from mutex_holdout_guard.breach_tripwire.contracts import StopLossOrder
from mutex_holdout_guard.domain_slot_allocator.contracts import BucketRange
from mutex_holdout_guard.longterm_holdout_pool.contracts import HoldoutPolicy
from mutex_holdout_guard.traffic_snapshot_store.contracts import TrafficSnapshot

from .contracts import AuditLedgerEntry, BucketConservationCheck, HoldoutIntegrityCheck

GENESIS_HASH = "0" * 64


def compute_ledger_hash(
    *,
    domain_id: str,
    event_type: str,
    snapshot_version: int,
    holdout_buckets: int,
    active_buckets: int,
    reserve_buckets: int,
    conserved: bool,
    payload: dict[str, Any],
    prev_hash: str,
    created_at: int,
) -> str:
    """Compute tamper-evident SHA-256 hash chaining each audit entry to its predecessor."""
    canonical = json.dumps(
        {
            "domain_id": domain_id,
            "event_type": event_type,
            "snapshot_version": snapshot_version,
            "holdout_buckets": holdout_buckets,
            "active_buckets": active_buckets,
            "reserve_buckets": reserve_buckets,
            "conserved": conserved,
            "payload": payload,
            "prev_hash": prev_hash,
            "created_at": created_at,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def verify_ledger_chain(entries: Sequence[AuditLedgerEntry]) -> bool:
    """Verify sequential SHA-256 hash links across all ledger entries in ascending order."""
    expected_prev = GENESIS_HASH
    for entry in entries:
        if entry.prev_hash != expected_prev:
            return False
        recomputed = compute_ledger_hash(
            domain_id=entry.domain_id,
            event_type=entry.event_type,
            snapshot_version=entry.snapshot_version,
            holdout_buckets=entry.holdout_buckets,
            active_buckets=entry.active_buckets,
            reserve_buckets=entry.reserve_buckets,
            conserved=entry.conserved,
            payload=entry.payload,
            prev_hash=entry.prev_hash,
            created_at=entry.created_at,
        )
        if recomputed != entry.entry_hash:
            return False
        expected_prev = entry.entry_hash
    return True


def reconcile_bucket_conservation(snapshot: TrafficSnapshot) -> BucketConservationCheck:
    """Reconcile exact 10,000-bucket conservation and half-open disjointness on a snapshot."""
    plan = snapshot.plan
    holdout_w = plan.holdout_range.width
    active_w = plan.active_buckets
    reserve_w = plan.reserve_buckets
    sum_matches = (holdout_w + active_w + reserve_w) == plan.total_buckets

    slices: list[tuple[BucketRange, str]] = []
    if holdout_w > 0:
        slices.append((plan.holdout_range, "holdout"))
    for slot in plan.allocations:
        slices.append((slot.bucket_range, f"slot:{slot.experiment_id}"))
    for idx, rng in enumerate(plan.reserve_ranges):
        slices.append((rng, f"reserve:{idx}"))

    slices.sort(key=lambda item: (item[0].start, item[0].end))
    anomalies: list[str] = []
    disjoint = True
    cursor = 0
    for rng, label in slices:
        if rng.start < cursor:
            disjoint = False
            anomalies.append(f"overlap_at_{rng.start}_for_{label}")
        elif rng.start > cursor:
            disjoint = False
            anomalies.append(f"gap_{cursor}_to_{rng.start}_before_{label}")
        cursor = max(cursor, rng.end)

    if cursor != plan.total_buckets:
        anomalies.append(f"terminal_cursor_{cursor}_ne_{plan.total_buckets}")
    if not sum_matches:
        anomalies.append(
            f"bucket_sum_{holdout_w + active_w + reserve_w}_ne_{plan.total_buckets}"
        )

    return BucketConservationCheck(
        domain_id=snapshot.domain_id,
        snapshot_version=snapshot.version,
        total_buckets=plan.total_buckets,
        holdout_buckets=holdout_w,
        active_buckets=active_w,
        reserve_buckets=reserve_w,
        sum_matches=sum_matches,
        disjoint_slices=disjoint,
        anomalies=tuple(anomalies),
    )


def reconcile_holdout_and_tripwires(
    domain_id: str,
    history: Sequence[TrafficSnapshot],
    stop_loss_orders: Sequence[StopLossOrder],
    *,
    expected_holdout_policy: HoldoutPolicy | None = None,
) -> HoldoutIntegrityCheck:
    """Reconcile holdout immutability across snapshot history and tripwire reclamation state."""
    if not history:
        return HoldoutIntegrityCheck(
            domain_id=domain_id,
            holdout_immutable_across_history=False,
            tripped_experiments_reclaimed=False,
            unreclaimed_experiments=(),
            history_versions_checked=0,
        )

    ordered = sorted(history, key=lambda snap: snap.version)
    baseline_holdout = (
        expected_holdout_policy.holdout_range
        if expected_holdout_policy is not None
        else ordered[0].plan.holdout_range
    )
    holdout_immutable = all(snap.plan.holdout_range == baseline_holdout for snap in ordered)

    latest = ordered[-1]
    active_ids = {slot.experiment_id for slot in latest.plan.allocations}
    unreclaimed: list[str] = []
    for order in stop_loss_orders:
        if order.severity == "breach" and order.experiment_id in active_ids:
            if order.experiment_id not in unreclaimed:
                unreclaimed.append(order.experiment_id)

    return HoldoutIntegrityCheck(
        domain_id=domain_id,
        holdout_immutable_across_history=holdout_immutable,
        tripped_experiments_reclaimed=len(unreclaimed) == 0,
        unreclaimed_experiments=tuple(sorted(unreclaimed)),
        history_versions_checked=len(ordered),
    )
