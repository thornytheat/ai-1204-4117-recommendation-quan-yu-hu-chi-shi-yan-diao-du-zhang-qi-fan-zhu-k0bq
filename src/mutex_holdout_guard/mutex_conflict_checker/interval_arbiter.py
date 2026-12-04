"""Sweep-line half-open interval intersection detector and priority arbiter."""

from __future__ import annotations

from typing import Sequence

from mutex_holdout_guard.domain_slot_allocator.contracts import BucketRange, SlotAllocation

from .contracts import ArbitrationDecision, ConflictRecord, ConflictScanReport, DomainClaim


def intersect_half_open(left: BucketRange, right: BucketRange) -> BucketRange | None:
    """Return overlapping half-open sub-interval [max(s1,s2), min(e1,e2)) or None (TRAP-23).

    Touching intervals like [500, 1000) and [1000, 1500) produce max=1000, min=1000
    and therefore return None (zero overlap).
    """
    overlap_start = max(left.start, right.start)
    overlap_end = min(left.end, right.end)
    if overlap_start < overlap_end:
        return BucketRange(overlap_start, overlap_end)
    return None


def scan_pairwise_conflicts(
    domain_id: str,
    claims: Sequence[DomainClaim],
    *,
    holdout_range: BucketRange | None = None,
    total_buckets: int = 10000,
) -> ConflictScanReport:
    """Sweep-line scan detecting out-of-bounds, holdout intrusion, and pairwise overlaps."""
    conflicts: list[ConflictRecord] = []
    holdout = holdout_range or BucketRange(0, 0)

    for claim in claims:
        if claim.bucket_range.end > total_buckets:
            overflow_start = min(claim.bucket_range.start, total_buckets)
            conflicts.append(
                ConflictRecord(
                    claim_experiment_id=claim.experiment_id,
                    conflicting_with="__domain_bounds__",
                    conflict_kind="out_of_bounds",
                    overlap_range=BucketRange(overflow_start, claim.bucket_range.end),
                    reason=f"Claim end {claim.bucket_range.end} exceeds domain ceiling {total_buckets}",
                )
            )
        if holdout.width > 0:
            intrusion = intersect_half_open(claim.bucket_range, holdout)
            if intrusion is not None:
                conflicts.append(
                    ConflictRecord(
                        claim_experiment_id=claim.experiment_id,
                        conflicting_with="__longterm_holdout__",
                        conflict_kind="holdout_intrusion",
                        overlap_range=intrusion,
                        reason=(
                            f"Claim overlaps immutable holdout range "
                            f"[{holdout.start}, {holdout.end})"
                        ),
                    )
                )

    ordered = sorted(
        claims,
        key=lambda c: (c.bucket_range.start, c.bucket_range.end, c.experiment_id),
    )
    active_window: list[DomainClaim] = []
    for current in ordered:
        active_window = [
            prev for prev in active_window if prev.bucket_range.end > current.bucket_range.start
        ]
        for prev in active_window:
            overlap = intersect_half_open(prev.bucket_range, current.bucket_range)
            if overlap is not None:
                conflicts.append(
                    ConflictRecord(
                        claim_experiment_id=current.experiment_id,
                        conflicting_with=prev.experiment_id,
                        conflict_kind="bucket_overlap",
                        overlap_range=overlap,
                        reason=(
                            f"Half-open slice [{current.bucket_range.start}, {current.bucket_range.end}) "
                            f"overlaps {prev.experiment_id} [{prev.bucket_range.start}, {prev.bucket_range.end})"
                        ),
                    )
                )
        active_window.append(current)

    return ConflictScanReport(
        domain_id=domain_id,
        is_mutually_exclusive=len(conflicts) == 0,
        checked_claims=len(claims),
        conflicts=tuple(conflicts),
    )


def arbitrate_competing_claims(
    domain_id: str,
    candidate_claims: Sequence[DomainClaim],
    *,
    existing_slots: Sequence[SlotAllocation] = (),
    holdout_range: BucketRange | None = None,
    total_buckets: int = 10000,
) -> ArbitrationDecision:
    """Admit mutually-exclusive claims using strict precedence: holdout > frozen > priority.

    Existing active slots are anchored first (frozen slots can never be preempted).
    Candidate claims are sorted deterministically by (frozen desc, priority desc,
    width desc, experiment_id asc) and admitted greedily if disjoint from all
    protected ranges and previously admitted claims.
    """
    holdout = holdout_range or BucketRange(0, 0)
    anchored: list[DomainClaim] = [
        DomainClaim(
            experiment_id=slot.experiment_id,
            bucket_range=slot.bucket_range,
            priority=slot.priority,
            frozen=slot.frozen,
            owner=slot.owner,
        )
        for slot in existing_slots
    ]

    ranked_candidates = sorted(
        candidate_claims,
        key=lambda c: (not c.frozen, -c.priority, -c.bucket_range.width, c.experiment_id),
    )

    accepted: list[DomainClaim] = []
    rejected: list[DomainClaim] = []
    conflicts: list[ConflictRecord] = []
    occupied: list[DomainClaim] = list(anchored)

    for claim in ranked_candidates:
        if claim.bucket_range.width == 0:
            rejected.append(claim)
            conflicts.append(
                ConflictRecord(
                    claim_experiment_id=claim.experiment_id,
                    conflicting_with="__empty_slice__",
                    conflict_kind="empty_range",
                    overlap_range=claim.bucket_range,
                    reason="Zero-width bucket slice cannot be admitted",
                )
            )
            continue

        if claim.bucket_range.end > total_buckets:
            rejected.append(claim)
            conflicts.append(
                ConflictRecord(
                    claim_experiment_id=claim.experiment_id,
                    conflicting_with="__domain_bounds__",
                    conflict_kind="out_of_bounds",
                    overlap_range=BucketRange(min(claim.bucket_range.start, total_buckets), claim.bucket_range.end),
                    reason=f"Claim end {claim.bucket_range.end} exceeds total_buckets {total_buckets}",
                )
            )
            continue

        if holdout.width > 0:
            intrusion = intersect_half_open(claim.bucket_range, holdout)
            if intrusion is not None:
                rejected.append(claim)
                conflicts.append(
                    ConflictRecord(
                        claim_experiment_id=claim.experiment_id,
                        conflicting_with="__longterm_holdout__",
                        conflict_kind="holdout_intrusion",
                        overlap_range=intrusion,
                        reason="Long-term reverse holdout partition is immutable and cannot be claimed",
                    )
                )
                continue

        blocker: tuple[DomainClaim, BucketRange] | None = None
        for other in occupied:
            overlap = intersect_half_open(claim.bucket_range, other.bucket_range)
            if overlap is not None:
                blocker = (other, overlap)
                break

        if blocker is not None:
            winner, overlap = blocker
            rejected.append(claim)
            kind = "frozen_slot_conflict" if winner.frozen else "priority_preempted"
            conflicts.append(
                ConflictRecord(
                    claim_experiment_id=claim.experiment_id,
                    conflicting_with=winner.experiment_id,
                    conflict_kind=kind,
                    overlap_range=overlap,
                    reason=(
                        f"Rejected in favor of {winner.experiment_id} "
                        f"(frozen={winner.frozen}, priority={winner.priority})"
                    ),
                )
            )
            continue

        accepted.append(claim)
        occupied.append(claim)

    return ArbitrationDecision(
        domain_id=domain_id,
        accepted=tuple(accepted),
        rejected=tuple(rejected),
        conflicts=tuple(conflicts),
    )
