"""Sequential O'Brien-Fleming alpha-spending guardrail breach detector."""

from __future__ import annotations

import hashlib
import math

from mutex_holdout_guard.guardrail_metric_agg.contracts import GuardrailComparison

from .contracts import GuardrailThreshold, TripwireEvaluation


def obrien_fleming_boundary(
    base_z: float,
    window_index: int,
    total_windows: int,
) -> float:
    """Compute O'Brien-Fleming sequential monitoring critical Z-boundary.

    At earlier information fractions t = window_index / total_windows,
    the critical threshold is stricter: z_crit(t) = base_z / sqrt(t),
    protecting against peeking false positives while preserving final power.
    """
    if total_windows < 1:
        raise ValueError("total_windows must be >= 1")
    bounded_window = max(1, min(window_index, total_windows))
    info_fraction = bounded_window / total_windows
    return base_z / math.sqrt(info_fraction)


def compute_directional_degradation(
    comparison: GuardrailComparison,
    direction: str,
) -> tuple[float, float]:
    """Normalize drop magnitude (positive = bad) and signed Z (negative = bad)."""
    if direction == "higher_is_better":
        # Negative relative_lift means degradation
        effective_drop = -comparison.relative_lift
        effective_z = comparison.z_score
    else:
        # Lower is better (e.g., latency or zero-result rate): positive lift means degradation
        effective_drop = comparison.relative_lift
        effective_z = -comparison.z_score
    return effective_drop, effective_z


def evaluate_sequential_breach(
    domain_id: str,
    comparison: GuardrailComparison,
    threshold: GuardrailThreshold,
    *,
    window_index: int = 1,
    total_windows: int = 1,
    previous_breach_streak: int = 0,
) -> TripwireEvaluation:
    """Evaluate a guardrail comparison against sequential Z and drop thresholds."""
    reasons: list[str] = []
    base_z = -abs(threshold.min_z_score)
    critical_z = obrien_fleming_boundary(base_z, window_index, total_windows)

    if comparison.status in {"insufficient_data", "zero_baseline"}:
        reasons.append(f"guardrail_status={comparison.status}:skipped_to_avoid_false_trip")
        return TripwireEvaluation(
            domain_id=domain_id,
            experiment_id=comparison.experiment_id,
            metric_name=comparison.metric_name,
            severity="insufficient_data",
            should_trip=False,
            effective_drop=0.0,
            effective_z=0.0,
            critical_z=critical_z,
            window_index=window_index,
            total_windows=total_windows,
            breach_streak=0,
            reasons=tuple(reasons),
        )

    if (
        comparison.control.count < threshold.min_sample_size
        or comparison.treatment.count < threshold.min_sample_size
    ):
        reasons.append(f"sample_below_floor:{threshold.min_sample_size}")
        return TripwireEvaluation(
            domain_id=domain_id,
            experiment_id=comparison.experiment_id,
            metric_name=comparison.metric_name,
            severity="insufficient_data",
            should_trip=False,
            effective_drop=0.0,
            effective_z=0.0,
            critical_z=critical_z,
            window_index=window_index,
            total_windows=total_windows,
            breach_streak=0,
            reasons=tuple(reasons),
        )

    effective_drop, effective_z = compute_directional_degradation(comparison, threshold.direction)
    drop_violated = effective_drop >= threshold.max_relative_drop
    stat_violated = effective_z <= critical_z

    if drop_violated and stat_violated:
        streak = max(0, previous_breach_streak) + 1
        reasons.append(
            f"drop={effective_drop:.4f}>={threshold.max_relative_drop:.4f}"
        )
        reasons.append(f"z={effective_z:.3f}<={critical_z:.3f}")
        if streak >= threshold.consecutive_windows_to_trip:
            severity = "breach"
            should_trip = True
            reasons.append(
                f"consecutive_streak={streak}>={threshold.consecutive_windows_to_trip}"
            )
        else:
            severity = "watch"
            should_trip = False
            reasons.append(
                f"watch_window_streak={streak}/{threshold.consecutive_windows_to_trip}"
            )
    elif drop_violated or stat_violated:
        streak = 0
        severity = "watch"
        should_trip = False
        reasons.append("single_criterion_warning")
    else:
        streak = 0
        severity = "ok"
        should_trip = False
        reasons.append("within_guardrail_bounds")

    return TripwireEvaluation(
        domain_id=domain_id,
        experiment_id=comparison.experiment_id,
        metric_name=comparison.metric_name,
        severity=severity,
        should_trip=should_trip,
        effective_drop=effective_drop,
        effective_z=effective_z,
        critical_z=critical_z,
        window_index=window_index,
        total_windows=total_windows,
        breach_streak=streak,
        reasons=tuple(reasons),
    )


def build_order_id(domain_id: str, experiment_id: str, metric_name: str, timestamp: int) -> str:
    """Create a deterministic, human-readable stop-loss order identifier."""
    digest = hashlib.sha256(
        f"{domain_id}:{experiment_id}:{metric_name}:{timestamp}".encode("utf-8")
    ).hexdigest()[:10]
    return f"slo_{domain_id}_{digest}"
