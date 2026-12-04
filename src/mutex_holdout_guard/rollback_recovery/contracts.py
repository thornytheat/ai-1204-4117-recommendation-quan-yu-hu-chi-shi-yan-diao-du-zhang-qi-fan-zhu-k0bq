"""Contracts for selective publish rollback orders (M8).

A rollback order withdraws a mistakenly published experiment *selectively*: only the
flagged experiment's bucket slice is removed while every healthy experiment shipped in
the same publish keeps its slots. The whole-version snapshot is never restored because
that would also take the healthy experiments offline.

Status lifecycle
----------------
``pending``      the order has been registered but not executed yet (reserved for async flows)
``executed``     the erroneous slice was removed exactly once and a new snapshot was committed
``conflict``     a concurrent publish committed after the anchor point; the order is parked,
                 the new traffic split is never rewritten back to old values
``superseded``   a late order arrived after a newer publish/stop-loss decision had already taken
                 effect past the anchored version; it can no longer roll anything back
``not_found``    every requested experiment was already absent at decision time (nothing to do)
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

# Terminal lifecycle states for a rollback order.
ROLLBACK_STATUS_PENDING = "pending"
ROLLBACK_STATUS_EXECUTED = "executed"
ROLLBACK_STATUS_CONFLICT = "conflict"
ROLLBACK_STATUS_SUPERSEDED = "superseded"
ROLLBACK_STATUS_NOT_FOUND = "not_found"

TERMINAL_STATUSES = frozenset(
    {
        ROLLBACK_STATUS_EXECUTED,
        ROLLBACK_STATUS_CONFLICT,
        ROLLBACK_STATUS_SUPERSEDED,
        ROLLBACK_STATUS_NOT_FOUND,
    }
)


@dataclass(frozen=True)
class RollbackRequest:
    """Selective rollback request anchored at the publish version it intends to withdraw."""

    rollback_id: str
    domain_id: str
    experiment_ids: tuple[str, ...]
    target_version: int
    reason: str = "erroneous_publish_withdrawal"
    timestamp: int | None = None

    def __post_init__(self) -> None:
        if not self.rollback_id.strip():
            raise ValueError("rollback_id must be non-empty")
        if not self.domain_id.strip():
            raise ValueError("domain_id must be non-empty")
        if not self.experiment_ids:
            raise ValueError("experiment_ids must contain at least one experiment to withdraw")
        if any(not str(exp).strip() for exp in self.experiment_ids):
            raise ValueError("experiment_ids entries must be non-empty")
        if self.target_version <= 0:
            raise ValueError(
                f"target_version must reference a published version >= 1, got {self.target_version}"
            )


@dataclass(frozen=True)
class RollbackOrder:
    """Persisted rollback order; a given (domain_id, rollback_id) is processed at most once."""

    rollback_id: str
    domain_id: str
    target_version: int
    base_version: int
    experiment_ids: tuple[str, ...]
    status: str
    reason: str
    conflict_detail: str
    new_snapshot_version: int | None
    reclaimed_buckets: int
    created_at: int
    updated_at: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "rollback_id": self.rollback_id,
            "domain_id": self.domain_id,
            "target_version": self.target_version,
            "base_version": self.base_version,
            "experiment_ids": list(self.experiment_ids),
            "status": self.status,
            "reason": self.reason,
            "conflict_detail": self.conflict_detail,
            "new_snapshot_version": self.new_snapshot_version,
            "reclaimed_buckets": self.reclaimed_buckets,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_row(cls, row: Any) -> RollbackOrder:
        return cls(
            rollback_id=str(row["rollback_id"]),
            domain_id=str(row["domain_id"]),
            target_version=int(row["target_version"]),
            base_version=int(row["base_version"]),
            experiment_ids=tuple(json.loads(row["experiment_ids_json"])),
            status=str(row["status"]),
            reason=str(row["reason"]),
            conflict_detail=str(row["conflict_detail"]),
            new_snapshot_version=(
                int(row["new_snapshot_version"]) if row["new_snapshot_version"] is not None else None
            ),
            reclaimed_buckets=int(row["reclaimed_buckets"]),
            created_at=int(row["created_at"]),
            updated_at=int(row["updated_at"]),
        )


@dataclass(frozen=True)
class RollbackExecutionReport:
    """Outcome of submitting (or retrying) one selective rollback order."""

    order: RollbackOrder
    withdrawn_experiments: tuple[str, ...] = field(default_factory=tuple)
    retained_experiments: tuple[str, ...] = field(default_factory=tuple)
    absent_experiments: tuple[str, ...] = field(default_factory=tuple)
    idempotent_replay: bool = False
    snapshot: Any | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "order": self.order.to_dict(),
            "withdrawn_experiments": list(self.withdrawn_experiments),
            "retained_experiments": list(self.retained_experiments),
            "absent_experiments": list(self.absent_experiments),
            "idempotent_replay": self.idempotent_replay,
            "snapshot": self.snapshot.to_dict() if self.snapshot is not None else None,
        }
