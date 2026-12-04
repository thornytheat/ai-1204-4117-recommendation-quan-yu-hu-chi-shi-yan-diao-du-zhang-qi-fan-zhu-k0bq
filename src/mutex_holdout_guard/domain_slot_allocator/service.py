"""Service facade for mutually-exclusive 10,000-bucket slot allocation and reclamation."""

from __future__ import annotations

from typing import Sequence

from mutex_holdout_guard.core.holdout_db import ConservationError

from .bucket_apportioner import (
    apportion_largest_remainder,
    hash_user_to_bucket,
    merge_adjacent_ranges,
    partition_half_open_slots,
    verify_plan_conservation,
)
from .contracts import (
    BucketRange,
    DomainAllocationPlan,
    ExperimentSlotRequest,
    ReclaimResult,
    SlotAllocation,
)


class DomainSlotAllocatorService:
    """Coordinates integer-conserved slot allocation, user routing, and slot reclamation."""

    def __init__(self, total_buckets: int = 10000) -> None:
        if total_buckets <= 0:
            raise ValueError("total_buckets must be positive")
        self.total_buckets = total_buckets

    def allocate_domain(
        self,
        domain_id: str,
        requests: Sequence[ExperimentSlotRequest],
        *,
        holdout_range: BucketRange | None = None,
        fill_ratio: float = 1.0,
    ) -> DomainAllocationPlan:
        """Produce a conserved, disjoint half-open bucket allocation plan."""
        return partition_half_open_slots(
            domain_id=domain_id,
            requests=requests,
            total_buckets=self.total_buckets,
            holdout_range=holdout_range,
            fill_ratio=fill_ratio,
        )

    def preview_bucket_counts(
        self,
        requests: Sequence[ExperimentSlotRequest],
        available_buckets: int,
    ) -> dict[str, int]:
        """Expose largest-remainder integer bucket counts for diagnostics."""
        return apportion_largest_remainder(requests, available_buckets)

    def reclaim_experiment_slot(
        self,
        plan: DomainAllocationPlan,
        experiment_id: str,
    ) -> ReclaimResult:
        """Reclaim a breached experiment's bucket range into reserve without touching holdout."""
        kept_allocations: list[SlotAllocation] = []
        reclaimed_range: BucketRange | None = None
        for slot in plan.allocations:
            if slot.experiment_id == experiment_id:
                reclaimed_range = slot.bucket_range
            else:
                kept_allocations.append(slot)

        new_reserves = list(plan.reserve_ranges)
        if reclaimed_range is not None:
            new_reserves.append(reclaimed_range)
        merged_reserves = merge_adjacent_ranges(new_reserves)

        updated_plan = DomainAllocationPlan(
            domain_id=plan.domain_id,
            total_buckets=plan.total_buckets,
            holdout_range=plan.holdout_range,
            allocations=tuple(kept_allocations),
            reserve_ranges=merged_reserves,
        )
        verify_plan_conservation(updated_plan)
        return ReclaimResult(
            domain_id=plan.domain_id,
            reclaimed_experiment_id=experiment_id,
            reclaimed_buckets=reclaimed_range.width if reclaimed_range else 0,
            reclaimed_range=reclaimed_range,
            updated_plan=updated_plan,
        )

    def route_user(
        self,
        plan: DomainAllocationPlan,
        user_id: str,
        hash_salt: str,
    ) -> dict[str, object]:
        """Resolve a user_id to its bucket and owning experiment, holdout, or reserve."""
        bucket_id = hash_user_to_bucket(user_id, hash_salt, plan.total_buckets)
        if plan.holdout_range.contains(bucket_id):
            return {
                "user_id": user_id,
                "bucket_id": bucket_id,
                "lane": "longterm_holdout",
                "experiment_id": None,
            }
        for slot in plan.allocations:
            if slot.bucket_range.contains(bucket_id):
                return {
                    "user_id": user_id,
                    "bucket_id": bucket_id,
                    "lane": "experiment",
                    "experiment_id": slot.experiment_id,
                }
        for reserve in plan.reserve_ranges:
            if reserve.contains(bucket_id):
                return {
                    "user_id": user_id,
                    "bucket_id": bucket_id,
                    "lane": "reserve_pool",
                    "experiment_id": None,
                }
        raise ConservationError(
            f"Bucket {bucket_id} fell outside all domain slices in {plan.domain_id}"
        )

    def list_free_capacity(self, plan: DomainAllocationPlan) -> dict[str, object]:
        """Summarize unallocated reserve slices available for new experiments."""
        return {
            "domain_id": plan.domain_id,
            "reserve_buckets": plan.reserve_buckets,
            "segments": [rng.to_dict() for rng in plan.reserve_ranges],
            "holdout_buckets": plan.holdout_range.width,
            "active_buckets": plan.active_buckets,
            "conserved": plan.conserved,
        }
