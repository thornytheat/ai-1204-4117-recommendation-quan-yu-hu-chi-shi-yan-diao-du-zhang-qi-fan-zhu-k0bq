"""Service facade for long-term reverse-holdout isolation and leakage prevention."""

from __future__ import annotations

from typing import Sequence

from mutex_holdout_guard.core.holdout_db import LeakageViolationError
from mutex_holdout_guard.domain_slot_allocator.contracts import DomainAllocationPlan

from .cohort_isolator import (
    assign_user_holdout,
    check_holdout_slot_disjointness,
    filter_temporal_leakage,
    summarize_holdout_cohort,
)
from .contracts import (
    HoldoutAssignment,
    HoldoutCohortSummary,
    HoldoutPolicy,
    LeakageAuditResult,
    UserExposureEvent,
)


class LongtermHoldoutPoolService:
    """Manages immutable long-term reverse holdout membership and temporal barriers."""

    def assign_user(self, user_id: str, policy: HoldoutPolicy) -> HoldoutAssignment:
        """Deterministically assign a single user to holdout or eligible pool."""
        return assign_user_holdout(user_id, policy)

    def assign_batch(
        self,
        user_ids: Sequence[str],
        policy: HoldoutPolicy,
    ) -> list[HoldoutAssignment]:
        """Deterministically assign a cohort of users under the same sticky epoch."""
        return [assign_user_holdout(uid, policy) for uid in user_ids]

    def enforce_temporal_barrier(
        self,
        events: Sequence[UserExposureEvent],
        cutoff_ts: int,
        *,
        strict: bool = False,
    ) -> LeakageAuditResult:
        """Strip or reject events whose timestamps exceed cutoff_ts (TRAP-42)."""
        result = filter_temporal_leakage(events, cutoff_ts)
        if strict and result.leakage_detected:
            raise LeakageViolationError(
                f"Detected {len(result.dropped_future_events)} future-timestamp event(s) past cutoff {cutoff_ts}",
                details=result.to_dict(),
            )
        return result

    def evaluate_cohort_baseline(
        self,
        policy: HoldoutPolicy,
        events: Sequence[UserExposureEvent],
        *,
        strict_no_leakage: bool = False,
    ) -> tuple[HoldoutCohortSummary, LeakageAuditResult]:
        """Produce leak-free reverse-holdout vs eligible baseline statistics."""
        summary, audit = summarize_holdout_cohort(policy, events)
        if strict_no_leakage and audit.leakage_detected:
            raise LeakageViolationError(
                f"Holdout baseline contaminated by {len(audit.dropped_future_events)} future event(s)",
                details=audit.to_dict(),
            )
        return summary, audit

    def verify_plan_isolation(
        self,
        policy: HoldoutPolicy,
        plan: DomainAllocationPlan,
    ) -> dict[str, object]:
        """Confirm that a domain allocation plan leaves the holdout partition untouched."""
        violators = check_holdout_slot_disjointness(policy.holdout_range, plan.allocations)
        range_matches = plan.holdout_range == policy.holdout_range
        return {
            "domain_id": policy.domain_id,
            "holdout_range_matches": range_matches,
            "violating_experiments": violators,
            "isolated": range_matches and len(violators) == 0,
        }
