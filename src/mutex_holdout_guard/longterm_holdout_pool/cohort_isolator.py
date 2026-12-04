"""Keyed sticky holdout hashing and strict temporal cutoff leakage isolator."""

from __future__ import annotations

import hashlib
from typing import Sequence

from mutex_holdout_guard.domain_slot_allocator.contracts import BucketRange, SlotAllocation

from .contracts import (
    HoldoutAssignment,
    HoldoutCohortSummary,
    HoldoutPolicy,
    LeakageAuditResult,
    UserExposureEvent,
)


def compute_sticky_bucket(user_id: str, hash_salt: str, cohort_epoch: str, total_buckets: int) -> int:
    """Compute epoch-sticky user bucket independent of any post-exposure outcomes.

    Uses only (hash_salt, cohort_epoch, user_id) so experiment churn or user
    conversion history can never flip a user out of long-term reverse holdout.
    """
    material = f"{hash_salt}|{cohort_epoch}|{user_id}".encode("utf-8")
    digest = hashlib.sha256(material).digest()
    return int.from_bytes(digest[:8], byteorder="big", signed=False) % total_buckets


def assign_user_holdout(user_id: str, policy: HoldoutPolicy) -> HoldoutAssignment:
    """Assign a single user into the reverse holdout or experiment-eligible pool."""
    bucket_id = compute_sticky_bucket(
        user_id=user_id,
        hash_salt=policy.hash_salt,
        cohort_epoch=policy.cohort_epoch,
        total_buckets=policy.total_buckets,
    )
    in_holdout = policy.holdout_range.contains(bucket_id)
    return HoldoutAssignment(
        user_id=user_id,
        bucket_id=bucket_id,
        in_holdout=in_holdout,
        cohort_epoch=policy.cohort_epoch,
        eligible_for_experiments=not in_holdout,
    )


def filter_temporal_leakage(
    events: Sequence[UserExposureEvent],
    cutoff_ts: int,
) -> LeakageAuditResult:
    """Enforce strict point-in-time event barrier (TRAP-42).

    Any event with event_ts > cutoff_ts or feature_ts > cutoff_ts is classified
    as future-label leakage and stripped before cohort aggregation or calibration.
    """
    accepted: list[UserExposureEvent] = []
    dropped: list[UserExposureEvent] = []
    reasons: list[str] = []

    for ev in events:
        if ev.event_ts > cutoff_ts:
            dropped.append(ev)
            reasons.append(
                f"user={ev.user_id} event_ts={ev.event_ts} exceeds cutoff_ts={cutoff_ts}"
            )
            continue
        if ev.feature_ts is not None and ev.feature_ts > cutoff_ts:
            dropped.append(ev)
            reasons.append(
                f"user={ev.user_id} feature_ts={ev.feature_ts} exceeds cutoff_ts={cutoff_ts}"
            )
            continue
        accepted.append(ev)

    return LeakageAuditResult(
        cutoff_ts=cutoff_ts,
        accepted_events=tuple(accepted),
        dropped_future_events=tuple(dropped),
        leakage_detected=len(dropped) > 0,
        reasons=tuple(reasons),
    )


def summarize_holdout_cohort(
    policy: HoldoutPolicy,
    events: Sequence[UserExposureEvent],
) -> tuple[HoldoutCohortSummary, LeakageAuditResult]:
    """Compute leak-free baseline metrics for reverse holdout vs experiment-eligible users."""
    audit = filter_temporal_leakage(events, policy.cutoff_ts)

    holdout_metrics: list[float] = []
    holdout_conv = 0
    eligible_metrics: list[float] = []
    eligible_conv = 0

    for ev in audit.accepted_events:
        assignment = assign_user_holdout(ev.user_id, policy)
        if assignment.in_holdout:
            holdout_metrics.append(ev.metric_value)
            holdout_conv += 1 if ev.converted > 0 else 0
        else:
            eligible_metrics.append(ev.metric_value)
            eligible_conv += 1 if ev.converted > 0 else 0

    h_n = len(holdout_metrics)
    e_n = len(eligible_metrics)
    h_mean = sum(holdout_metrics) / h_n if h_n > 0 else 0.0
    e_mean = sum(eligible_metrics) / e_n if e_n > 0 else 0.0
    h_cvr = holdout_conv / h_n if h_n > 0 else 0.0
    e_cvr = eligible_conv / e_n if e_n > 0 else 0.0

    summary = HoldoutCohortSummary(
        domain_id=policy.domain_id,
        cohort_epoch=policy.cohort_epoch,
        cutoff_ts=policy.cutoff_ts,
        holdout_user_count=h_n,
        eligible_user_count=e_n,
        holdout_mean_metric=h_mean,
        eligible_mean_metric=e_mean,
        holdout_cvr=h_cvr,
        eligible_cvr=e_cvr,
        dropped_future_count=len(audit.dropped_future_events),
        leakage_free=not audit.leakage_detected,
    )
    return summary, audit


def check_holdout_slot_disjointness(
    holdout_range: BucketRange,
    allocations: Sequence[SlotAllocation],
) -> list[str]:
    """Return list of experiment IDs whose allocated slices unlawfully overlap holdout."""
    violators: list[str] = []
    for slot in allocations:
        if slot.bucket_range.overlaps(holdout_range):
            violators.append(slot.experiment_id)
    return violators
