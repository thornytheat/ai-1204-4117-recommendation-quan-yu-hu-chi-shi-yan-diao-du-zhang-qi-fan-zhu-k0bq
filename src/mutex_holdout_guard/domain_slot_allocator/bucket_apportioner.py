"""Largest-remainder integer bucket apportioner and half-open interval partitioner."""

from __future__ import annotations

import hashlib
from decimal import Decimal, ROUND_FLOOR
from typing import Sequence

from mutex_holdout_guard.core.holdout_db import ConservationError

from .contracts import BucketRange, DomainAllocationPlan, ExperimentSlotRequest, SlotAllocation


def hash_user_to_bucket(user_id: str, hash_salt: str, total_buckets: int = 10000) -> int:
    """Deterministically map a user_id + domain salt into [0, total_buckets)."""
    if total_buckets <= 0:
        raise ValueError("total_buckets must be positive")
    digest = hashlib.sha256(f"{hash_salt}:{user_id}".encode("utf-8")).digest()
    raw_int = int.from_bytes(digest[:8], byteorder="big", signed=False)
    return raw_int % total_buckets


def apportion_largest_remainder(
    requests: Sequence[ExperimentSlotRequest],
    available_buckets: int,
) -> dict[str, int]:
    """Allocate integer bucket counts via Hamilton largest-remainder method (TRAP-24).

    Guarantees exact integer conservation: sum(counts.values()) == available_buckets
    whenever total positive weight > 0, with deterministic tie-breaking by priority
    and experiment_id.
    """
    if available_buckets < 0:
        raise ConservationError(f"available_buckets cannot be negative: {available_buckets}")
    if not requests or available_buckets == 0:
        return {req.experiment_id: 0 for req in requests}

    seen_ids: set[str] = set()
    dec_weights: list[tuple[ExperimentSlotRequest, Decimal]] = []
    total_weight = Decimal("0")
    for req in requests:
        if req.experiment_id in seen_ids:
            raise ValueError(f"Duplicate experiment_id in slot request: {req.experiment_id}")
        seen_ids.add(req.experiment_id)
        w = Decimal(str(req.weight))
        dec_weights.append((req, w))
        total_weight += w

    if total_weight <= Decimal("0"):
        return {req.experiment_id: 0 for req in requests}

    exact_shares: list[tuple[ExperimentSlotRequest, int, Decimal]] = []
    floor_total = 0
    budget_dec = Decimal(available_buckets)
    for req, weight in dec_weights:
        quota = (weight * budget_dec) / total_weight
        floored = int(quota.to_integral_value(rounding=ROUND_FLOOR))
        remainder = quota - Decimal(floored)
        exact_shares.append((req, floored, remainder))
        floor_total += floored

    leftover = available_buckets - floor_total
    if leftover < 0:
        raise ConservationError("Floor sum exceeded available bucket budget")

    # Sort deterministically: highest remainder, then highest priority, then lexicographical id
    ranked = sorted(
        exact_shares,
        key=lambda item: (-item[2], -item[0].priority, item[0].experiment_id),
    )
    allocated: dict[str, int] = {req.experiment_id: floored for req, floored, _ in exact_shares}
    for idx in range(leftover):
        req = ranked[idx][0]
        allocated[req.experiment_id] += 1

    if sum(allocated.values()) != available_buckets:
        raise ConservationError(
            f"Integer conservation violated: {sum(allocated.values())} != {available_buckets}"
        )
    return allocated


def merge_adjacent_ranges(ranges: Sequence[BucketRange]) -> tuple[BucketRange, ...]:
    """Sort and coalesce adjacent or touching half-open intervals [a, b) + [b, c) -> [a, c)."""
    non_empty = sorted((r for r in ranges if r.width > 0), key=lambda r: (r.start, r.end))
    if not non_empty:
        return ()
    merged: list[BucketRange] = [non_empty[0]]
    for current in non_empty[1:]:
        prev = merged[-1]
        if current.start < prev.end:
            raise ConservationError(
                f"Overlapping intervals detected while merging: [{prev.start},{prev.end}) vs [{current.start},{current.end})"
            )
        if current.start == prev.end:
            merged[-1] = BucketRange(prev.start, current.end)
        else:
            merged.append(current)
    return tuple(merged)


def partition_half_open_slots(
    domain_id: str,
    requests: Sequence[ExperimentSlotRequest],
    *,
    total_buckets: int = 10000,
    holdout_range: BucketRange | None = None,
    fill_ratio: float = 1.0,
) -> DomainAllocationPlan:
    """Partition non-holdout space into strictly contiguous half-open [start, end) slots (TRAP-23).

    Adjacent experiments share boundary endpoints without overlapping:
    slot[i].end == slot[i+1].start, and point membership is start <= bucket < end.
    """
    if total_buckets <= 0:
        raise ConservationError(f"total_buckets must be positive: {total_buckets}")
    if not (0.0 <= fill_ratio <= 1.0):
        raise ValueError(f"fill_ratio must be in [0.0, 1.0], got {fill_ratio}")

    holdout = holdout_range or BucketRange(0, 0)
    if holdout.end > total_buckets:
        raise ConservationError(f"Holdout end {holdout.end} exceeds total_buckets {total_buckets}")

    free_segments: list[BucketRange] = []
    if holdout.start > 0:
        free_segments.append(BucketRange(0, holdout.start))
    if holdout.end < total_buckets:
        free_segments.append(BucketRange(holdout.end, total_buckets))

    total_non_holdout = sum(seg.width for seg in free_segments)
    target_active = int((Decimal(total_non_holdout) * Decimal(str(fill_ratio))).to_integral_value(rounding=ROUND_FLOOR))

    counts = apportion_largest_remainder(requests, target_active)
    ordered_reqs = sorted(requests, key=lambda r: (-r.priority, r.experiment_id))

    allocations: list[SlotAllocation] = []
    remaining_free: list[BucketRange] = []
    seg_idx = 0
    cursor = free_segments[0].start if free_segments else total_buckets

    for req in ordered_reqs:
        need = counts.get(req.experiment_id, 0)
        if need == 0:
            continue
        # Advance to a segment with enough contiguous space if possible
        while seg_idx < len(free_segments) and (free_segments[seg_idx].end - cursor) < need:
            if cursor < free_segments[seg_idx].end:
                remaining_free.append(BucketRange(cursor, free_segments[seg_idx].end))
            seg_idx += 1
            cursor = free_segments[seg_idx].start if seg_idx < len(free_segments) else total_buckets
        if seg_idx >= len(free_segments):
            raise ConservationError(
                f"Insufficient contiguous bucket segment for {req.experiment_id} requiring {need} buckets"
            )
        end_pos = cursor + need
        allocations.append(
            SlotAllocation(
                experiment_id=req.experiment_id,
                owner=req.owner,
                bucket_range=BucketRange(cursor, end_pos),
                priority=req.priority,
                frozen=req.frozen,
                status="active",
            )
        )
        cursor = end_pos

    while seg_idx < len(free_segments):
        if cursor < free_segments[seg_idx].end:
            remaining_free.append(BucketRange(cursor, free_segments[seg_idx].end))
        seg_idx += 1
        cursor = free_segments[seg_idx].start if seg_idx < len(free_segments) else total_buckets

    plan = DomainAllocationPlan(
        domain_id=domain_id,
        total_buckets=total_buckets,
        holdout_range=holdout,
        allocations=tuple(allocations),
        reserve_ranges=merge_adjacent_ranges(remaining_free),
    )
    verify_plan_conservation(plan)
    return plan


def verify_plan_conservation(plan: DomainAllocationPlan) -> None:
    """Assert pairwise disjointness and exact 10,000-bucket conservation across all slices."""
    all_slices: list[BucketRange] = []
    if plan.holdout_range.width > 0:
        all_slices.append(plan.holdout_range)
    all_slices.extend(slot.bucket_range for slot in plan.allocations)
    all_slices.extend(plan.reserve_ranges)

    sorted_slices = sorted(all_slices, key=lambda r: (r.start, r.end))
    cursor = 0
    for rng in sorted_slices:
        if rng.start < cursor:
            raise ConservationError(
                f"Half-open bucket overlap at {rng.start} < {cursor} in domain {plan.domain_id}"
            )
        if rng.start > cursor:
            raise ConservationError(
                f"Unaccounted bucket gap [{cursor}, {rng.start}) in domain {plan.domain_id}"
            )
        cursor = rng.end
    if cursor != plan.total_buckets:
        raise ConservationError(
            f"Domain {plan.domain_id} bucket total {cursor} != expected {plan.total_buckets}"
        )
