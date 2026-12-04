"""Data contracts for versioned traffic snapshots and config-hash routing cache."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from mutex_holdout_guard.domain_slot_allocator.contracts import (
    BucketRange,
    DomainAllocationPlan,
    SlotAllocation,
)


@dataclass(frozen=True)
class TrafficSnapshot:
    """Immutable persisted snapshot of a mutex traffic domain at a specific version."""

    domain_id: str
    version: int
    config_hash: str
    plan: DomainAllocationPlan
    reason: str
    created_at: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "version": self.version,
            "config_hash": self.config_hash,
            "reason": self.reason,
            "created_at": self.created_at,
            "plan": self.plan.to_dict(),
        }

    @classmethod
    def from_row(cls, row: Any) -> TrafficSnapshot:
        import json

        allocs_raw = json.loads(row["allocations_json"])
        reserves_raw = json.loads(row["reserve_ranges_json"])
        plan = DomainAllocationPlan(
            domain_id=str(row["domain_id"]),
            total_buckets=int(row["total_buckets"]),
            holdout_range=BucketRange(int(row["holdout_start"]), int(row["holdout_end"])),
            allocations=tuple(SlotAllocation.from_dict(item) for item in allocs_raw),
            reserve_ranges=tuple(BucketRange.from_dict(item) for item in reserves_raw),
        )
        return cls(
            domain_id=str(row["domain_id"]),
            version=int(row["version"]),
            config_hash=str(row["config_hash"]),
            plan=plan,
            reason=str(row["reason"]),
            created_at=int(row["created_at"]),
        )


@dataclass(frozen=True)
class SnapshotCommitRequest:
    """Optimistic-lock commit request targeting expected_version of a traffic domain."""

    domain_id: str
    expected_version: int
    config_hash: str
    plan: DomainAllocationPlan
    reason: str
    timestamp: int


@dataclass(frozen=True)
class SnapshotCommitResult:
    """Confirmation of a versioned traffic snapshot commit."""

    snapshot: TrafficSnapshot
    previous_version: int
    cache_invalidated: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.snapshot.domain_id,
            "previous_version": self.previous_version,
            "new_version": self.snapshot.version,
            "config_hash": self.snapshot.config_hash,
            "cache_invalidated": self.cache_invalidated,
            "snapshot": self.snapshot.to_dict(),
        }


@dataclass(frozen=True)
class RoutingCacheEntry:
    """Compiled bucket-slice routing index tied to (domain_id, version, config_hash)."""

    domain_id: str
    version: int
    config_hash: str
    holdout_range: BucketRange
    slot_index: tuple[tuple[int, int, str], ...]
    cache_generation: int

    def resolve_bucket(self, bucket_id: int) -> str:
        if self.holdout_range.contains(bucket_id):
            return "__longterm_holdout__"
        for start, end, exp_id in self.slot_index:
            if start <= bucket_id < end:
                return exp_id
        return "__reserve_pool__"
