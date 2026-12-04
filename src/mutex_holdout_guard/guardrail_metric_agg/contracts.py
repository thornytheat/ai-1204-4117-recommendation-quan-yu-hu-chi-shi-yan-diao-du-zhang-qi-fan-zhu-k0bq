"""Contracts for guardrail metric observations, Welford snapshots, and arm comparisons."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class MetricObservation:
    """Batch of raw guardrail observations for a single (experiment, arm, metric)."""

    experiment_id: str
    arm: str
    metric_name: str
    values: tuple[float, ...]
    conversions: int = 0
    exposures: int = 0

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> MetricObservation:
        raw_vals = raw.get("values", ())
        vals = tuple(float(v) for v in raw_vals)
        exposures = int(raw.get("exposures", len(vals)))
        conversions = int(raw.get("conversions", 0))
        return cls(
            experiment_id=str(raw["experiment_id"]),
            arm=str(raw["arm"]),
            metric_name=str(raw["metric_name"]),
            values=vals,
            conversions=conversions,
            exposures=exposures,
        )


@dataclass(frozen=True)
class ArmMetricSnapshot:
    """Welford-stabilized sufficient statistics for one arm of an experiment."""

    experiment_id: str
    arm: str
    metric_name: str
    count: int
    mean: float
    m2: float
    variance: float
    std_error: float
    conversions: int
    exposures: int
    conversion_rate: float
    wilson_low: float
    wilson_high: float
    status: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "arm": self.arm,
            "metric_name": self.metric_name,
            "count": self.count,
            "mean": round(self.mean, 8),
            "variance": round(self.variance, 8),
            "std_error": round(self.std_error, 8),
            "conversions": self.conversions,
            "exposures": self.exposures,
            "conversion_rate": round(self.conversion_rate, 6),
            "wilson_low": round(self.wilson_low, 6),
            "wilson_high": round(self.wilson_high, 6),
            "status": self.status,
        }


@dataclass(frozen=True)
class GuardrailComparison:
    """Comparison of treatment vs control arm for a guardrail metric."""

    experiment_id: str
    metric_name: str
    control: ArmMetricSnapshot
    treatment: ArmMetricSnapshot
    absolute_diff: float
    relative_lift: float
    z_score: float
    status: str
    warnings: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "metric_name": self.metric_name,
            "control": self.control.to_dict(),
            "treatment": self.treatment.to_dict(),
            "absolute_diff": round(self.absolute_diff, 8),
            "relative_lift": round(self.relative_lift, 6),
            "z_score": round(self.z_score, 6),
            "status": self.status,
            "warnings": list(self.warnings),
        }


@dataclass(frozen=True)
class GuardrailBatchSummary:
    """Aggregated comparison batch across multiple guardrail metrics."""

    comparisons: tuple[GuardrailComparison, ...]
    degraded_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_comparisons": len(self.comparisons),
            "degraded_count": self.degraded_count,
            "comparisons": [c.to_dict() for c in self.comparisons],
        }
