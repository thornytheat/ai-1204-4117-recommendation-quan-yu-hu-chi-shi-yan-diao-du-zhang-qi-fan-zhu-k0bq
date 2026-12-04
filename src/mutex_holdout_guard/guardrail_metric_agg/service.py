"""Service facade for numerically stable guardrail aggregation and arm comparison."""

from __future__ import annotations

from typing import Sequence

from .contracts import (
    ArmMetricSnapshot,
    GuardrailBatchSummary,
    GuardrailComparison,
    MetricObservation,
)
from .welford_aggregator import (
    WelfordState,
    build_arm_snapshot,
    compare_arm_snapshots,
    merge_welford_states,
    wilson_interval,
)


class GuardrailMetricAggService:
    """Aggregates streaming guardrail observations and produces safe arm comparisons."""

    def __init__(self, min_sample_size: int = 20) -> None:
        self.min_sample_size = max(2, min_sample_size)

    def summarize_observation(self, obs: MetricObservation) -> ArmMetricSnapshot:
        """Compute Welford-stabilized statistics for a single arm observation batch."""
        return build_arm_snapshot(
            experiment_id=obs.experiment_id,
            arm=obs.arm,
            metric_name=obs.metric_name,
            values=obs.values,
            conversions=obs.conversions,
            exposures=obs.exposures,
        )

    def merge_shards(self, snapshots: Sequence[ArmMetricSnapshot]) -> ArmMetricSnapshot:
        """Merge sharded ArmMetricSnapshots belonging to the same (experiment, arm, metric)."""
        if not snapshots:
            raise ValueError("Cannot merge empty snapshot sequence")
        head = snapshots[0]
        state = WelfordState(count=head.count, mean=head.mean, m2=head.m2)
        total_conv = head.conversions
        total_exp = head.exposures
        for snap in snapshots[1:]:
            if (snap.experiment_id, snap.arm, snap.metric_name) != (
                head.experiment_id,
                head.arm,
                head.metric_name,
            ):
                raise ValueError("Mismatched shard keys during Welford merge")
            state = merge_welford_states(
                state,
                WelfordState(count=snap.count, mean=snap.mean, m2=snap.m2),
            )
            total_conv += snap.conversions
            total_exp += snap.exposures

        cvr = (total_conv / total_exp) if total_exp > 0 else 0.0
        w_low, w_high = wilson_interval(total_conv, total_exp)
        if state.count == 0 and total_exp == 0:
            status = "empty_arm"
        elif state.count < 2:
            status = "insufficient_samples"
        elif total_exp > 0 and total_conv == 0:
            status = "zero_conversion"
        else:
            status = "ok"

        return ArmMetricSnapshot(
            experiment_id=head.experiment_id,
            arm=head.arm,
            metric_name=head.metric_name,
            count=state.count,
            mean=state.mean,
            m2=state.m2,
            variance=state.sample_variance(),
            std_error=state.std_error(),
            conversions=total_conv,
            exposures=total_exp,
            conversion_rate=cvr,
            wilson_low=w_low,
            wilson_high=w_high,
            status=status,
        )

    def compare_observations(
        self,
        control_obs: MetricObservation,
        treatment_obs: MetricObservation,
        *,
        min_sample_size: int | None = None,
    ) -> GuardrailComparison:
        """Aggregate and compare control vs treatment observations safely."""
        control_snap = self.summarize_observation(control_obs)
        treatment_snap = self.summarize_observation(treatment_obs)
        return compare_arm_snapshots(
            control_snap,
            treatment_snap,
            min_sample_size=self.min_sample_size if min_sample_size is None else min_sample_size,
        )

    def evaluate_batch(
        self,
        observations: Sequence[MetricObservation],
        *,
        min_sample_size: int | None = None,
    ) -> GuardrailBatchSummary:
        """Group observations by (experiment_id, metric_name) and compare control vs treatment."""
        grouped: dict[tuple[str, str], dict[str, list[ArmMetricSnapshot]]] = {}
        for obs in observations:
            key = (obs.experiment_id, obs.metric_name)
            snap = self.summarize_observation(obs)
            grouped.setdefault(key, {}).setdefault(obs.arm, []).append(snap)

        comparisons: list[GuardrailComparison] = []
        degraded = 0
        for (exp_id, metric_name), arms in sorted(grouped.items()):
            ctrl_list = arms.get("control", [])
            trt_list = arms.get("treatment", [])
            ctrl_snap = (
                self.merge_shards(ctrl_list)
                if ctrl_list
                else build_arm_snapshot(exp_id, "control", metric_name, ())
            )
            trt_snap = (
                self.merge_shards(trt_list)
                if trt_list
                else build_arm_snapshot(exp_id, "treatment", metric_name, ())
            )
            comp = compare_arm_snapshots(
                ctrl_snap,
                trt_snap,
                min_sample_size=self.min_sample_size if min_sample_size is None else min_sample_size,
            )
            if comp.status != "ok":
                degraded += 1
            comparisons.append(comp)
        return GuardrailBatchSummary(comparisons=tuple(comparisons), degraded_count=degraded)
