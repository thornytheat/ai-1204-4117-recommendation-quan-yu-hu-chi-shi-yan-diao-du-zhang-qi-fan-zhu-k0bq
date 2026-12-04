"""Data contracts for mutually-exclusive domain bucket allocation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class BucketRange:
    """Half-open bucket slice [start, end) within [0, total_buckets)."""

    start: int
    end: int

    def __post_init__(self) -> None:
        if self.start < 0 or self.end < self.start:
            raise ValueError(f"Invalid half-open BucketRange [{self.start}, {self.end})")

    @property
    def width(self) -> int:
        return self.end - self.start

    def contains(self, bucket_id: int) -> bool:
        return self.start <= bucket_id < self.end

    def overlaps(self, other: BucketRange) -> bool:
        return max(self.start, other.start) < min(self.end, other.end)

    def to_dict(self) -> dict[str, int]:
        return {"start": self.start, "end": self.end, "width": self.width}

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> BucketRange:
        return cls(start=int(raw["start"]), end=int(raw["end"]))


@dataclass(frozen=True)
class ExperimentSlotRequest:
    """Traffic allocation request for a single experiment inside a mutex domain."""

    experiment_id: str
    owner: str
    weight: float
    priority: int = 50
    frozen: bool = False

    def __post_init__(self) -> None:
        if not self.experiment_id.strip():
            raise ValueError("experiment_id must be non-empty")
        if self.weight < 0:
            raise ValueError(f"weight must be non-negative: {self.weight}")


@dataclass(frozen=True)
class SlotAllocation:
    """Concrete half-open bucket assignment owned by an active experiment."""

    experiment_id: str
    owner: str
    bucket_range: BucketRange
    priority: int
    frozen: bool = False
    status: str = "active"

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "owner": self.owner,
            "start": self.bucket_range.start,
            "end": self.bucket_range.end,
            "buckets": self.bucket_range.width,
            "priority": self.priority,
            "frozen": self.frozen,
            "status": self.status,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> SlotAllocation:
        return cls(
            experiment_id=str(raw["experiment_id"]),
            owner=str(raw.get("owner", "unknown")),
            bucket_range=BucketRange(int(raw["start"]), int(raw["end"])),
            priority=int(raw.get("priority", 50)),
            frozen=bool(raw.get("frozen", False)),
            status=str(raw.get("status", "active")),
        )


@dataclass(frozen=True)
class DomainAllocationPlan:
    """Complete mutually-exclusive partition of a 10,000-bucket traffic domain."""

    domain_id: str
    total_buckets: int
    holdout_range: BucketRange
    allocations: tuple[SlotAllocation, ...]
    reserve_ranges: tuple[BucketRange, ...] = field(default_factory=tuple)

    @property
    def active_buckets(self) -> int:
        return sum(slot.bucket_range.width for slot in self.allocations)

    @property
    def reserve_buckets(self) -> int:
        return sum(rng.width for rng in self.reserve_ranges)

    @property
    def conserved(self) -> bool:
        return (self.holdout_range.width + self.active_buckets + self.reserve_buckets) == self.total_buckets

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "total_buckets": self.total_buckets,
            "holdout_range": self.holdout_range.to_dict(),
            "active_buckets": self.active_buckets,
            "reserve_buckets": self.reserve_buckets,
            "conserved": self.conserved,
            "allocations": [slot.to_dict() for slot in self.allocations],
            "reserve_ranges": [rng.to_dict() for rng in self.reserve_ranges],
        }


@dataclass(frozen=True)
class ReclaimResult:
    """Result of reclaiming an experiment's bucket slice back into reserve."""

    domain_id: str
    reclaimed_experiment_id: str
    reclaimed_buckets: int
    reclaimed_range: BucketRange | None
    updated_plan: DomainAllocationPlan
