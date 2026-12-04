"""Contracts for mutex bucket claims, conflict records, and priority arbitration."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from mutex_holdout_guard.domain_slot_allocator.contracts import BucketRange


@dataclass(frozen=True)
class DomainClaim:
    """Candidate bucket slice claim submitted for admission into a mutex domain."""

    experiment_id: str
    bucket_range: BucketRange
    priority: int = 50
    frozen: bool = False
    owner: str = "unassigned"

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "start": self.bucket_range.start,
            "end": self.bucket_range.end,
            "buckets": self.bucket_range.width,
            "priority": self.priority,
            "frozen": self.frozen,
            "owner": self.owner,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> DomainClaim:
        return cls(
            experiment_id=str(raw["experiment_id"]),
            bucket_range=BucketRange(int(raw["start"]), int(raw["end"])),
            priority=int(raw.get("priority", 50)),
            frozen=bool(raw.get("frozen", False)),
            owner=str(raw.get("owner", "unassigned")),
        )


@dataclass(frozen=True)
class ConflictRecord:
    """Detailed overlap record between two half-open bucket intervals."""

    claim_experiment_id: str
    conflicting_with: str
    conflict_kind: str
    overlap_range: BucketRange
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "claim_experiment_id": self.claim_experiment_id,
            "conflicting_with": self.conflicting_with,
            "conflict_kind": self.conflict_kind,
            "overlap_start": self.overlap_range.start,
            "overlap_end": self.overlap_range.end,
            "overlap_buckets": self.overlap_range.width,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class ArbitrationDecision:
    """Outcome of priority and freeze-window arbitration across competing claims."""

    domain_id: str
    accepted: tuple[DomainClaim, ...]
    rejected: tuple[DomainClaim, ...]
    conflicts: tuple[ConflictRecord, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "accepted_count": len(self.accepted),
            "rejected_count": len(self.rejected),
            "accepted": [claim.to_dict() for claim in self.accepted],
            "rejected": [claim.to_dict() for claim in self.rejected],
            "conflicts": [rec.to_dict() for rec in self.conflicts],
        }


@dataclass(frozen=True)
class ConflictScanReport:
    """Disjointness verification report for a full set of domain bucket slices."""

    domain_id: str
    is_mutually_exclusive: bool
    checked_claims: int
    conflicts: tuple[ConflictRecord, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "is_mutually_exclusive": self.is_mutually_exclusive,
            "checked_claims": self.checked_claims,
            "conflict_count": len(self.conflicts),
            "conflicts": [rec.to_dict() for rec in self.conflicts],
        }
