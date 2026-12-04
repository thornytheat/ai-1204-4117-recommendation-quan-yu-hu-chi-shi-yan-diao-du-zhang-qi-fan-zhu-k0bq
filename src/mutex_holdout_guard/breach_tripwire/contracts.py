"""Contracts for guardrail thresholds, sequential tripwire evaluations, and stop-loss orders."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class GuardrailThreshold:
    """Breach threshold definition for a single recommendation guardrail metric."""

    metric_name: str
    max_relative_drop: float
    min_z_score: float = -2.33
    direction: str = "higher_is_better"
    consecutive_windows_to_trip: int = 2
    min_sample_size: int = 20

    def __post_init__(self) -> None:
        if self.max_relative_drop <= 0:
            raise ValueError("max_relative_drop must be positive")
        if self.direction not in {"higher_is_better", "lower_is_better"}:
            raise ValueError(f"Unsupported direction: {self.direction}")
        if self.consecutive_windows_to_trip < 1:
            raise ValueError("consecutive_windows_to_trip must be >= 1")


@dataclass(frozen=True)
class TripwireEvaluation:
    """Sequential monitoring verdict for one experiment guardrail comparison."""

    domain_id: str
    experiment_id: str
    metric_name: str
    severity: str
    should_trip: bool
    effective_drop: float
    effective_z: float
    critical_z: float
    window_index: int
    total_windows: int
    breach_streak: int
    reasons: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "experiment_id": self.experiment_id,
            "metric_name": self.metric_name,
            "severity": self.severity,
            "should_trip": self.should_trip,
            "effective_drop": round(self.effective_drop, 6),
            "effective_z": round(self.effective_z, 6),
            "critical_z": round(self.critical_z, 6),
            "window_index": self.window_index,
            "total_windows": self.total_windows,
            "breach_streak": self.breach_streak,
            "reasons": list(self.reasons),
        }


@dataclass(frozen=True)
class StopLossOrder:
    """Persisted stop-loss order issued when a guardrail breach trips the fuse."""

    order_id: str
    domain_id: str
    experiment_id: str
    metric_name: str
    severity: str
    relative_drop: float
    z_score: float
    reclaimed_buckets: int
    snapshot_version: int
    status: str
    created_at: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "domain_id": self.domain_id,
            "experiment_id": self.experiment_id,
            "metric_name": self.metric_name,
            "severity": self.severity,
            "relative_drop": round(self.relative_drop, 6),
            "z_score": round(self.z_score, 6),
            "reclaimed_buckets": self.reclaimed_buckets,
            "snapshot_version": self.snapshot_version,
            "status": self.status,
            "created_at": self.created_at,
        }

    @classmethod
    def from_row(cls, row: Any) -> StopLossOrder:
        return cls(
            order_id=str(row["order_id"]),
            domain_id=str(row["domain_id"]),
            experiment_id=str(row["experiment_id"]),
            metric_name=str(row["metric_name"]),
            severity=str(row["severity"]),
            relative_drop=float(row["relative_drop"]),
            z_score=float(row["z_score"]),
            reclaimed_buckets=int(row["reclaimed_buckets"]),
            snapshot_version=int(row["snapshot_version"]),
            status=str(row["status"]),
            created_at=int(row["created_at"]),
        )


@dataclass(frozen=True)
class ReclaimExecutionReport:
    """End-to-end outcome of evaluating a breach and reclaiming traffic slots."""

    evaluation: TripwireEvaluation
    order: StopLossOrder | None
    reclaimed_buckets: int
    new_snapshot_version: int | None
    holdout_untouched: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "evaluation": self.evaluation.to_dict(),
            "order": self.order.to_dict() if self.order else None,
            "reclaimed_buckets": self.reclaimed_buckets,
            "new_snapshot_version": self.new_snapshot_version,
            "holdout_untouched": self.holdout_untouched,
        }
