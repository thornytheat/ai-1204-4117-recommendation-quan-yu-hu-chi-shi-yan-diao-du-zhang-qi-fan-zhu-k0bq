"""Data contracts for long-term reverse holdout cohorts and temporal leakage audits."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from mutex_holdout_guard.domain_slot_allocator.contracts import BucketRange


@dataclass(frozen=True)
class HoldoutPolicy:
    """Configuration for a long-term global reverse-holdout pool."""

    domain_id: str
    holdout_range: BucketRange
    hash_salt: str
    cohort_epoch: str
    cutoff_ts: int
    total_buckets: int = 10000

    def __post_init__(self) -> None:
        if not self.hash_salt.strip():
            raise ValueError("hash_salt must be non-empty")
        if self.holdout_range.end > self.total_buckets:
            raise ValueError("holdout_range exceeds total_buckets")

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "holdout_start": self.holdout_range.start,
            "holdout_end": self.holdout_range.end,
            "holdout_buckets": self.holdout_range.width,
            "hash_salt": self.hash_salt,
            "cohort_epoch": self.cohort_epoch,
            "cutoff_ts": self.cutoff_ts,
            "total_buckets": self.total_buckets,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> HoldoutPolicy:
        return cls(
            domain_id=str(raw["domain_id"]),
            holdout_range=BucketRange(int(raw["holdout_start"]), int(raw["holdout_end"])),
            hash_salt=str(raw["hash_salt"]),
            cohort_epoch=str(raw.get("cohort_epoch", "default_epoch")),
            cutoff_ts=int(raw["cutoff_ts"]),
            total_buckets=int(raw.get("total_buckets", 10000)),
        )


@dataclass(frozen=True)
class UserExposureEvent:
    """Timestamped user observation fed into holdout baseline or cohort evaluation."""

    user_id: str
    event_ts: int
    metric_value: float
    converted: int = 0
    feature_ts: int | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> UserExposureEvent:
        return cls(
            user_id=str(raw["user_id"]),
            event_ts=int(raw["event_ts"]),
            metric_value=float(raw.get("metric_value", 0.0)),
            converted=int(raw.get("converted", 0)),
            feature_ts=int(raw["feature_ts"]) if raw.get("feature_ts") is not None else None,
        )


@dataclass(frozen=True)
class HoldoutAssignment:
    """Deterministic assignment of a user to reverse-holdout or eligible-experiment pool."""

    user_id: str
    bucket_id: int
    in_holdout: bool
    cohort_epoch: str
    eligible_for_experiments: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "user_id": self.user_id,
            "bucket_id": self.bucket_id,
            "in_holdout": self.in_holdout,
            "cohort_epoch": self.cohort_epoch,
            "eligible_for_experiments": self.eligible_for_experiments,
        }


@dataclass(frozen=True)
class LeakageAuditResult:
    """Outcome of enforcing the temporal cutoff barrier against future-label leakage."""

    cutoff_ts: int
    accepted_events: tuple[UserExposureEvent, ...]
    dropped_future_events: tuple[UserExposureEvent, ...]
    leakage_detected: bool
    reasons: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "cutoff_ts": self.cutoff_ts,
            "accepted_count": len(self.accepted_events),
            "dropped_future_count": len(self.dropped_future_events),
            "leakage_detected": self.leakage_detected,
            "reasons": list(self.reasons),
        }


@dataclass(frozen=True)
class HoldoutCohortSummary:
    """Clean baseline statistics comparing long-term reverse holdout vs eligible pool."""

    domain_id: str
    cohort_epoch: str
    cutoff_ts: int
    holdout_user_count: int
    eligible_user_count: int
    holdout_mean_metric: float
    eligible_mean_metric: float
    holdout_cvr: float
    eligible_cvr: float
    dropped_future_count: int
    leakage_free: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "cohort_epoch": self.cohort_epoch,
            "cutoff_ts": self.cutoff_ts,
            "holdout_user_count": self.holdout_user_count,
            "eligible_user_count": self.eligible_user_count,
            "holdout_mean_metric": round(self.holdout_mean_metric, 6),
            "eligible_mean_metric": round(self.eligible_mean_metric, 6),
            "holdout_cvr": round(self.holdout_cvr, 6),
            "eligible_cvr": round(self.eligible_cvr, 6),
            "dropped_future_count": self.dropped_future_count,
            "leakage_free": self.leakage_free,
        }
