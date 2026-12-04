"""Service facade for mutually-exclusive conflict checks and strict claim arbitration."""

from __future__ import annotations

from typing import Sequence

from mutex_holdout_guard.core.holdout_db import ConflictRejectedError
from mutex_holdout_guard.domain_slot_allocator.contracts import (
    BucketRange,
    DomainAllocationPlan,
    SlotAllocation,
)

from .contracts import ArbitrationDecision, ConflictScanReport, DomainClaim
from .interval_arbiter import arbitrate_competing_claims, intersect_half_open, scan_pairwise_conflicts


class MutexConflictCheckerService:
    """Guards traffic domains against overlapping bucket claims and holdout intrusions."""

    def __init__(self, total_buckets: int = 10000) -> None:
        self.total_buckets = total_buckets

    def verify_plan(self, plan: DomainAllocationPlan) -> ConflictScanReport:
        """Verify that every active slot in a DomainAllocationPlan is mutually exclusive."""
        claims = [
            DomainClaim(
                experiment_id=slot.experiment_id,
                bucket_range=slot.bucket_range,
                priority=slot.priority,
                frozen=slot.frozen,
                owner=slot.owner,
            )
            for slot in plan.allocations
        ]
        return scan_pairwise_conflicts(
            domain_id=plan.domain_id,
            claims=claims,
            holdout_range=plan.holdout_range,
            total_buckets=plan.total_buckets,
        )

    def scan_claims(
        self,
        domain_id: str,
        claims: Sequence[DomainClaim],
        *,
        holdout_range: BucketRange | None = None,
    ) -> ConflictScanReport:
        """Inspect arbitrary candidate claims for overlaps or holdout intrusions."""
        return scan_pairwise_conflicts(
            domain_id=domain_id,
            claims=claims,
            holdout_range=holdout_range,
            total_buckets=self.total_buckets,
        )

    def arbitrate(
        self,
        domain_id: str,
        candidate_claims: Sequence[DomainClaim],
        *,
        existing_slots: Sequence[SlotAllocation] = (),
        holdout_range: BucketRange | None = None,
        strict_reject: bool = False,
    ) -> ArbitrationDecision:
        """Arbitrate competing bucket claims; optionally raise ConflictRejectedError on any conflict."""
        decision = arbitrate_competing_claims(
            domain_id=domain_id,
            candidate_claims=candidate_claims,
            existing_slots=existing_slots,
            holdout_range=holdout_range,
            total_buckets=self.total_buckets,
        )
        if strict_reject and decision.rejected:
            raise ConflictRejectedError(
                f"Rejected {len(decision.rejected)} conflicting claim(s) in domain {domain_id}",
                details=decision.to_dict(),
            )
        return decision

    def check_overlap(self, first: BucketRange, second: BucketRange) -> BucketRange | None:
        """Compute half-open intersection between two bucket intervals."""
        return intersect_half_open(first, second)

    def build_conflict_matrix(
        self,
        claims: Sequence[DomainClaim],
    ) -> dict[str, list[str]]:
        """Return adjacency list of conflicting experiment IDs for diagnostics."""
        matrix: dict[str, list[str]] = {claim.experiment_id: [] for claim in claims}
        for i, left in enumerate(claims):
            for right in claims[i + 1 :]:
                if intersect_half_open(left.bucket_range, right.bucket_range) is not None:
                    matrix[left.experiment_id].append(right.experiment_id)
                    matrix[right.experiment_id].append(left.experiment_id)
        return matrix
