"""Unit tests for M4 guardrail_metric_agg (TRAP-32, TRAP-43)."""

from __future__ import annotations

import math
import unittest

from mutex_holdout_guard.guardrail_metric_agg import (
    GuardrailMetricAggService,
    MetricObservation,
)


class TestGuardrailMetricAgg(unittest.TestCase):
    """Verify Welford numerical stability, Chan merge, and zero-safe guardrail comparisons."""

    def setUp(self) -> None:
        self.svc = GuardrailMetricAggService(min_sample_size=5)

    def test_welford_huge_offset_prevents_catastrophic_cancellation_trap32(self) -> None:
        """TRAP-32: Series offset by 1e9 yields exact unbiased variance without float collapse."""
        base = 1e9
        deltas = [0.0, 1.0, 2.0, 3.0, 4.0, 0.5, 1.5, 2.5, 3.5, 4.5]
        obs_shifted = MetricObservation("exp_1", "treatment", "gmv_offset", tuple(base + d for d in deltas), 10, 10)
        obs_plain = MetricObservation("exp_1", "treatment", "gmv_plain", tuple(deltas), 10, 10)

        snap_shifted = self.svc.summarize_observation(obs_shifted)
        snap_plain = self.svc.summarize_observation(obs_plain)
        self.assertAlmostEqual(snap_shifted.variance, snap_plain.variance, places=6)
        self.assertAlmostEqual(snap_shifted.mean - base, snap_plain.mean, places=6)
        self.assertGreater(snap_shifted.variance, 0.0)

    def test_chan_parallel_shard_merge_matches_single_pass_trap32(self) -> None:
        """TRAP-32: Merging two sharded Welford snapshots equals single-pass Welford stats."""
        full_vals = tuple(1e8 + (i * 0.75) for i in range(40))
        full_snap = self.svc.summarize_observation(
            MetricObservation("exp_s", "control", "latency", full_vals, conversions=16, exposures=40)
        )
        shard_a = self.svc.summarize_observation(
            MetricObservation("exp_s", "control", "latency", full_vals[:17], conversions=7, exposures=17)
        )
        shard_b = self.svc.summarize_observation(
            MetricObservation("exp_s", "control", "latency", full_vals[17:], conversions=9, exposures=23)
        )
        merged = self.svc.merge_shards([shard_a, shard_b])
        self.assertEqual(merged.count, full_snap.count)
        self.assertAlmostEqual(merged.mean, full_snap.mean, places=8)
        self.assertAlmostEqual(merged.variance, full_snap.variance, places=6)
        self.assertEqual(merged.conversions, 16)
        self.assertEqual(merged.exposures, 40)

    def test_empty_arm_comparison_returns_finite_insufficient_data_trap43(self) -> None:
        """TRAP-43: Empty treatment arm avoids ZeroDivisionError and returns finite status."""
        ctrl = MetricObservation("exp_empty", "control", "cvr", (0.1, 0.2, 0.1, 0.2, 0.1), conversions=2, exposures=5)
        trt = MetricObservation("exp_empty", "treatment", "cvr", (), conversions=0, exposures=0)
        comp = self.svc.compare_observations(ctrl, trt)
        self.assertEqual(comp.status, "insufficient_data")
        self.assertEqual(comp.treatment.status, "empty_arm")
        self.assertTrue(math.isfinite(comp.relative_lift))
        self.assertTrue(math.isfinite(comp.z_score))
        self.assertIn("empty_arm_detected", comp.warnings)

    def test_zero_conversion_and_zero_baseline_remain_nan_free_trap43(self) -> None:
        """TRAP-43: All-zero control baseline and zero conversions never produce NaN or Inf."""
        ctrl = MetricObservation("exp_z", "control", "checkout_cvr", (0.0, 0.0, 0.0, 0.0, 0.0), conversions=0, exposures=5)
        trt = MetricObservation("exp_z", "treatment", "checkout_cvr", (0.0, 0.0, 0.0, 0.0, 0.0), conversions=0, exposures=5)
        comp = self.svc.compare_observations(ctrl, trt)
        self.assertEqual(comp.status, "zero_conversion")
        self.assertEqual(comp.relative_lift, 0.0)
        self.assertEqual(comp.z_score, 0.0)
        self.assertEqual(comp.control.wilson_low, 0.0)
        self.assertGreater(comp.control.wilson_high, 0.0)
        self.assertIn("zero_control_baseline", comp.warnings)

    def test_healthy_comparison_computes_accurate_relative_lift_and_z_score(self) -> None:
        """Normal drop in treatment produces negative relative lift and significant negative Z."""
        ctrl = MetricObservation(
            "exp_ok", "control", "gmv",
            (10.0, 10.2, 9.8, 10.1, 9.9, 10.3, 9.7, 10.0, 10.2, 9.8),
            conversions=6, exposures=10,
        )
        trt = MetricObservation(
            "exp_ok", "treatment", "gmv",
            (8.5, 8.7, 8.3, 8.6, 8.4, 8.8, 8.2, 8.5, 8.7, 8.3),
            conversions=3, exposures=10,
        )
        comp = self.svc.compare_observations(ctrl, trt)
        self.assertEqual(comp.status, "ok")
        self.assertAlmostEqual(comp.relative_lift, -0.15, places=4)
        self.assertLess(comp.z_score, -10.0)

    def test_batch_evaluation_merges_shards_and_counts_degraded_arms(self) -> None:
        """evaluate_batch groups shards per (experiment, metric) and tracks degraded comparisons."""
        observations = [
            MetricObservation("exp_1", "control", "gmv", (10.0, 10.1, 9.9), 2, 3),
            MetricObservation("exp_1", "control", "gmv", (10.2, 9.8, 10.0), 2, 3),
            MetricObservation("exp_1", "treatment", "gmv", (10.3, 10.4, 10.2, 10.5, 10.1, 10.3), 5, 6),
            MetricObservation("exp_2", "control", "cvr", (0.1, 0.2, 0.1, 0.2, 0.1), 1, 5),
            # exp_2 treatment missing -> empty arm degraded
        ]
        batch = self.svc.evaluate_batch(observations)
        self.assertEqual(len(batch.comparisons), 2)
        self.assertEqual(batch.degraded_count, 1)


if __name__ == "__main__":
    unittest.main()
