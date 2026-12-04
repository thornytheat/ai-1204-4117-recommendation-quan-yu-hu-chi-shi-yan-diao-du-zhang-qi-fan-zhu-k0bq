"""Contracts for bucket conservation checks, holdout integrity, and audit ledger entries."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class BucketConservationCheck:
    """Reconciliation result verifying exact 10,000-bucket conservation and disjointness."""

    domain_id: str
    snapshot_version: int
    total_buckets: int
    holdout_buckets: int
    active_buckets: int
    reserve_buckets: int
    sum_matches: bool
    disjoint_slices: bool
    anomalies: tuple[str, ...] = field(default_factory=tuple)

    @property
    def passed(self) -> bool:
        return self.sum_matches and self.disjoint_slices and len(self.anomalies) == 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "snapshot_version": self.snapshot_version,
            "total_buckets": self.total_buckets,
            "holdout_buckets": self.holdout_buckets,
            "active_buckets": self.active_buckets,
            "reserve_buckets": self.reserve_buckets,
            "sum_matches": self.sum_matches,
            "disjoint_slices": self.disjoint_slices,
            "passed": self.passed,
            "anomalies": list(self.anomalies),
        }


@dataclass(frozen=True)
class HoldoutIntegrityCheck:
    """Reconciliation result verifying holdout range immutability and tripwire consistency."""

    domain_id: str
    holdout_immutable_across_history: bool
    tripped_experiments_reclaimed: bool
    unreclaimed_experiments: tuple[str, ...] = field(default_factory=tuple)
    history_versions_checked: int = 0

    @property
    def passed(self) -> bool:
        return self.holdout_immutable_across_history and self.tripped_experiments_reclaimed

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "holdout_immutable_across_history": self.holdout_immutable_across_history,
            "tripped_experiments_reclaimed": self.tripped_experiments_reclaimed,
            "unreclaimed_experiments": list(self.unreclaimed_experiments),
            "history_versions_checked": self.history_versions_checked,
            "passed": self.passed,
        }


@dataclass(frozen=True)
class AuditLedgerEntry:
    """Hash-chained SQLite WAL audit ledger row recording allocation or stop-loss events."""

    seq_id: int
    domain_id: str
    event_type: str
    snapshot_version: int
    holdout_buckets: int
    active_buckets: int
    reserve_buckets: int
    conserved: bool
    payload: dict[str, Any]
    prev_hash: str
    entry_hash: str
    created_at: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq_id": self.seq_id,
            "domain_id": self.domain_id,
            "event_type": self.event_type,
            "snapshot_version": self.snapshot_version,
            "holdout_buckets": self.holdout_buckets,
            "active_buckets": self.active_buckets,
            "reserve_buckets": self.reserve_buckets,
            "conserved": self.conserved,
            "payload": self.payload,
            "prev_hash": self.prev_hash,
            "entry_hash": self.entry_hash,
            "created_at": self.created_at,
        }

    @classmethod
    def from_row(cls, row: Any) -> AuditLedgerEntry:
        return cls(
            seq_id=int(row["seq_id"]),
            domain_id=str(row["domain_id"]),
            event_type=str(row["event_type"]),
            snapshot_version=int(row["snapshot_version"]),
            holdout_buckets=int(row["holdout_buckets"]),
            active_buckets=int(row["active_buckets"]),
            reserve_buckets=int(row["reserve_buckets"]),
            conserved=bool(int(row["conserved"])),
            payload=json.loads(row["payload_json"]),
            prev_hash=str(row["prev_hash"]),
            entry_hash=str(row["entry_hash"]),
            created_at=int(row["created_at"]),
        )


@dataclass(frozen=True)
class DomainAuditReport:
    """Comprehensive cross-module audit report for a mutex experiment domain."""

    domain_id: str
    latest_version: int
    conservation: BucketConservationCheck
    holdout_integrity: HoldoutIntegrityCheck
    ledger_chain_valid: bool
    ledger_entries_count: int
    stop_loss_orders_count: int
    overall_passed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "latest_version": self.latest_version,
            "conservation": self.conservation.to_dict(),
            "holdout_integrity": self.holdout_integrity.to_dict(),
            "ledger_chain_valid": self.ledger_chain_valid,
            "ledger_entries_count": self.ledger_entries_count,
            "stop_loss_orders_count": self.stop_loss_orders_count,
            "overall_passed": self.overall_passed,
        }
