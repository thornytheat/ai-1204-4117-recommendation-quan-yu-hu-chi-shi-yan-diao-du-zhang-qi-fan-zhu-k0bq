"""Welford variance accumulator, Chan parallel merge, and zero-safe guardrail math."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Iterable

from .contracts import ArmMetricSnapshot, GuardrailComparison


@dataclass
class WelfordState:
    """Mutable online accumulator maintaining count, mean, and M2 = sum((x - mean)^2)."""

    count: int = 0
    mean: float = 0.0
    m2: float = 0.0

    def update(self, value: float) -> None:
        """Ingest one finite observation using Welford recurrence (TRAP-32)."""
        if not math.isfinite(value):
            return
        self.count += 1
        delta = value - self.mean
        self.mean += delta / self.count
        delta2 = value - self.mean
        self.m2 += delta * delta2

    def update_many(self, values: Iterable[float]) -> None:
        for val in values:
            self.update(val)

    def sample_variance(self) -> float:
        """Return unbiased sample variance clamped at 0.0 for numerical safety."""
        if self.count < 2:
            return 0.0
        return max(0.0, self.m2 / (self.count - 1))

    def std_error(self) -> float:
        if self.count < 2:
            return 0.0
        return math.sqrt(self.sample_variance() / self.count)


def merge_welford_states(left: WelfordState, right: WelfordState) -> WelfordState:
    """Merge two shard Welford accumulators via Chan's numerically stable formula (TRAP-32)."""
    if left.count == 0:
        return WelfordState(count=right.count, mean=right.mean, m2=right.m2)
    if right.count == 0:
        return WelfordState(count=left.count, mean=left.mean, m2=left.m2)
    total_n = left.count + right.count
    delta = right.mean - left.mean
    merged_mean = left.mean + delta * (right.count / total_n)
    merged_m2 = left.m2 + right.m2 + (delta * delta) * (left.count * right.count / total_n)
    return WelfordState(count=total_n, mean=merged_mean, m2=max(0.0, merged_m2))


def wilson_interval(conversions: int, exposures: int, z: float = 1.96) -> tuple[float, float]:
    """Compute safe Wilson score confidence bounds for binomial conversion rate (TRAP-43)."""
    if exposures <= 0:
        return 0.0, 0.0
    clamped_conv = max(0, min(conversions, exposures))
    p = clamped_conv / exposures
    z2 = z * z
    denom = 1.0 + z2 / exposures
    center = (p + z2 / (2.0 * exposures)) / denom
    half_width = (z * math.sqrt((p * (1.0 - p) + z2 / (4.0 * exposures)) / exposures)) / denom
    return max(0.0, center - half_width), min(1.0, center + half_width)


def build_arm_snapshot(
    experiment_id: str,
    arm: str,
    metric_name: str,
    values: Iterable[float],
    *,
    conversions: int = 0,
    exposures: int = 0,
) -> ArmMetricSnapshot:
    """Aggregate raw observations into a Welford-stabilized, zero-safe ArmMetricSnapshot."""
    acc = WelfordState()
    acc.update_many(values)

    effective_exposures = max(0, exposures)
    effective_conversions = max(0, min(conversions, effective_exposures)) if effective_exposures > 0 else 0
    cvr = (effective_conversions / effective_exposures) if effective_exposures > 0 else 0.0
    w_low, w_high = wilson_interval(effective_conversions, effective_exposures)

    if acc.count == 0 and effective_exposures == 0:
        status = "empty_arm"
    elif acc.count < 2:
        status = "insufficient_samples"
    elif effective_exposures > 0 and effective_conversions == 0:
        status = "zero_conversion"
    else:
        status = "ok"

    return ArmMetricSnapshot(
        experiment_id=experiment_id,
        arm=arm,
        metric_name=metric_name,
        count=acc.count,
        mean=acc.mean,
        m2=acc.m2,
        variance=acc.sample_variance(),
        std_error=acc.std_error(),
        conversions=effective_conversions,
        exposures=effective_exposures,
        conversion_rate=cvr,
        wilson_low=w_low,
        wilson_high=w_high,
        status=status,
    )


def compare_arm_snapshots(
    control: ArmMetricSnapshot,
    treatment: ArmMetricSnapshot,
    *,
    min_sample_size: int = 2,
    zero_epsilon: float = 1e-12,
) -> GuardrailComparison:
    """Compare treatment vs control with empty-arm and zero-baseline safeguards (TRAP-43)."""
    warnings: list[str] = []

    if control.count == 0 or treatment.count == 0:
        warnings.append("empty_arm_detected")
        return GuardrailComparison(
            experiment_id=treatment.experiment_id,
            metric_name=treatment.metric_name,
            control=control,
            treatment=treatment,
            absolute_diff=0.0,
            relative_lift=0.0,
            z_score=0.0,
            status="insufficient_data",
            warnings=tuple(warnings),
        )

    abs_diff = treatment.mean - control.mean
    if abs(control.mean) <= zero_epsilon:
        warnings.append("zero_control_baseline")
        rel_lift = 0.0
    else:
        rel_lift = abs_diff / abs(control.mean)

    combined_se = math.sqrt(
        (control.variance / max(1, control.count)) + (treatment.variance / max(1, treatment.count))
    )
    if combined_se <= zero_epsilon:
        if abs(abs_diff) <= zero_epsilon:
            z_score = 0.0
        else:
            warnings.append("zero_variance_arm")
            z_score = 0.0
    else:
        z_score = abs_diff / combined_se

    if control.count < min_sample_size or treatment.count < min_sample_size:
        warnings.append(f"below_min_sample_size:{min_sample_size}")
        status = "insufficient_data"
    elif control.status == "zero_conversion" and treatment.status == "zero_conversion":
        warnings.append("both_arms_zero_conversion")
        status = "zero_conversion"
    elif abs(control.mean) <= zero_epsilon:
        status = "zero_baseline"
    else:
        status = "ok"

    return GuardrailComparison(
        experiment_id=treatment.experiment_id,
        metric_name=treatment.metric_name,
        control=control,
        treatment=treatment,
        absolute_diff=abs_diff,
        relative_lift=rel_lift,
        z_score=z_score,
        status=status,
        warnings=tuple(warnings),
    )
