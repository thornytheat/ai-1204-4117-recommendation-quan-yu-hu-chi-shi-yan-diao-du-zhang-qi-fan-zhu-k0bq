"""Pure planning engine that computes the selective rollback recovery scope.

Recovery scope rule
-------------------
A full-version restore would recompute everything from one config but would also take
every healthy experiment shipped in the same publish offline. Instead the planner starts
from the *currently effective* snapshot (which already contains every stop-loss /
reclamation decision taken after the rollback anchor point) and surgically removes only
the flagged erroneous experiments. Everything that took effect after the anchor point
(tripwire reclamations, healthy sibling experiments) is therefore preserved, and the
long-term holdout slice is never touched.
"""

from __future__ import annotations

from dataclasses import dataclass

from mutex_holdout_guard.domain_slot_allocator.bucket_apportioner import (
    merge_adjacent_ranges,
    verify_plan_conservation,
)
from mutex_holdout_guard.domain_slot_allocator.contracts import (
    DomainAllocationPlan,
    SlotAllocation,
)
from mutex_holdout_guard.traffic_snapshot_store.contracts import TrafficSnapshot

from .contracts import (
    ROLLBACK_STATUS_EXECUTED,
    ROLLBACK_STATUS_NOT_FOUND,
)


@dataclass(frozen=True)
class RollbackPlan:
    """Deterministic result of scoping a selective rollback against the effective snapshot."""

    status: str
    updated_plan: DomainAllocationPlan | None
    withdrawn_experiments: tuple[str, ...]
    retained_experiments: tuple[str, ...]
    absent_experiments: tuple[str, ...]
    reclaimed_buckets: int
    holdout_untouched: bool


def build_selective_rollback_plan(
    effective_snapshot: TrafficSnapshot,
    experiment_ids: tuple[str, ...],
) -> RollbackPlan:
    """Remove only the flagged experiments from the effective snapshot, preserving all else.

    The effective snapshot is the latest committed version, so stop-loss reclamations that
    became effective after the rollback anchor point are already reflected in its reserve
    ranges and cannot be resurrected by the rollback.
    """
    current_plan = effective_snapshot.plan
    targets = tuple(dict.fromkeys(str(exp) for exp in experiment_ids))  # de-duplicated, order stable

    kept_slots: list[SlotAllocation] = []
    withdrawn: list[str] = []
    reclaimed_ranges = []
    active_by_id: dict[str, SlotAllocation] = {}
    for slot in current_plan.allocations:
        active_by_id.setdefault(slot.experiment_id, slot)

    for slot in current_plan.allocations:
        if slot.experiment_id in targets:
            withdrawn.append(slot.experiment_id)
            reclaimed_ranges.append(slot.bucket_range)
        else:
            kept_slots.append(slot)

    absent = tuple(exp for exp in targets if exp not in active_by_id)

    if not withdrawn:
        # Every requested experiment was already gone (e.g. reclaimed by an earlier stop-loss
        # or withdrawn before): nothing to rewrite, report not_found without a new version.
        return RollbackPlan(
            status=ROLLBACK_STATUS_NOT_FOUND,
            updated_plan=None,
            withdrawn_experiments=(),
            retained_experiments=tuple(slot.experiment_id for slot in current_plan.allocations),
            absent_experiments=absent,
            reclaimed_buckets=0,
            holdout_untouched=True,
        )

    new_reserves = list(current_plan.reserve_ranges)
    new_reserves.extend(reclaimed_ranges)
    merged_reserves = merge_adjacent_ranges(new_reserves)

    updated_plan = DomainAllocationPlan(
        domain_id=current_plan.domain_id,
        total_buckets=current_plan.total_buckets,
        holdout_range=current_plan.holdout_range,
        allocations=tuple(kept_slots),
        reserve_ranges=merged_reserves,
    )
    verify_plan_conservation(updated_plan)

    reclaimed_buckets = sum(rng.width for rng in reclaimed_ranges)
    return RollbackPlan(
        status=ROLLBACK_STATUS_EXECUTED,
        updated_plan=updated_plan,
        withdrawn_experiments=tuple(withdrawn),
        retained_experiments=tuple(slot.experiment_id for slot in kept_slots),
        absent_experiments=absent,
        reclaimed_buckets=reclaimed_buckets,
        holdout_untouched=updated_plan.holdout_range == current_plan.holdout_range,
    )
