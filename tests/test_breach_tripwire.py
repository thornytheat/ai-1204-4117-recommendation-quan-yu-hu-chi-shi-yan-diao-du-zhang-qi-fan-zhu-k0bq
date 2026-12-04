"""Unit tests for M6 breach_tripwire."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from mutex_holdout_guard.breach_tripwire import BreachTripwireService, GuardrailThreshold
from mutex_holdout_guard.core import HoldoutDatabase
from mutex_holdout_guard.domain_slot_allocator import (
    BucketRange,
    DomainSlotAllocatorService,
    ExperimentSlotRequest,
)
from mutex_holdout_guard.guardrail_metric_agg import (
    GuardrailMetricAggService,
    MetricObservation,
)
from mutex_holdout_guard.longterm_holdout_pool import HoldoutPolicy
from mutex_holdout_guard.traffic_snapshot_store import TrafficSnapshotStoreService


class TestBreachTripwire(unittest.TestCase):
    """Verify sequential breach detection, stop-loss orders, and WAL slot reclamation."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="tripwire_")
        self.db = HoldoutDatabase(Path(self._tmp.name) / "tripwire.sqlite3")
        self.allocator = DomainSlotAllocatorService(total_buckets=10000)
        self.store = TrafficSnapshotStoreService(self.db)
        self.metric_svc = GuardrailMetricAggService(min_sample_size=20)
        self.tripwire = BreachTripwireService(self.db, self.allocator, self.store)
        self.policy = HoldoutPolicy(
            domain_id="home_feed_ranker",
            holdout_range=BucketRange(0, 500),
            hash_salt="salt_tw",
            cohort_epoch="2026Q4",
            cutoff_ts=1733290000,
        )
        self.threshold = GuardrailThreshold(
            metric_name="gmv_per_impression",
            max_relative_drop=0.04,
            min_z_score=-2.33,
            direction="higher_is_better",
            consecutive_windows_to_trip=2,
            min_sample_size=20,
        )
        plan = self.allocator.allocate_domain(
            "home_feed_ranker",
            [
                ExperimentSlotRequest("exp_keep", "rec", 0.5, priority=90),
                ExperimentSlotRequest("exp_breach", "rec", 0.5, priority=80),
            ],
            holdout_range=BucketRange(0, 500),
        )
        self.store.commit_plan(
            "home_feed_ranker", plan, expected_version=0, config_hash="cfg_v1", timestamp=1000
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _breach_comparison(self, exp_id: str = "exp_breach"):
        ctrl = MetricObservation(exp_id, "control", "gmv_per_impression", tuple(10.0 + (i % 3) * 0.1 for i in range(30)), 20, 30)
        trt = MetricObservation(exp_id, "treatment", "gmv_per_impression", tuple(8.2 + (i % 3) * 0.1 for i in range(30)), 10, 30)
        return self.metric_svc.compare_observations(ctrl, trt)

    def test_first_breach_window_enters_watch_without_tripping(self) -> None:
        """Single breach window with consecutive_windows_to_trip=2 marks watch, not trip."""
        comp = self._breach_comparison()
        ev = self.tripwire.evaluate(
            "home_feed_ranker",
            comp,
            self.threshold,
            window_index=1,
            total_windows=4,
            previous_breach_streak=0,
        )
        self.assertEqual(ev.severity, "watch")
        self.assertFalse(ev.should_trip)
        self.assertEqual(ev.breach_streak, 1)
        # Early window has stricter O'Brien-Fleming critical boundary (-2.33 / sqrt(0.25) = -4.66)
        self.assertAlmostEqual(ev.critical_z, -4.66, places=2)

    def test_second_consecutive_breach_triggers_reclaim_and_persists_order(self) -> None:
        """Consecutive breach trips fuse, reclaims buckets to reserve, and commits WAL v2."""
        comp = self._breach_comparison()
        report = self.tripwire.evaluate_and_reclaim(
            "home_feed_ranker",
            comp,
            self.threshold,
            config_hash="cfg_v1",
            holdout_policy=self.policy,
            window_index=2,
            total_windows=4,
            previous_breach_streak=1,
            timestamp=1200,
        )
        self.assertTrue(report.evaluation.should_trip)
        self.assertEqual(report.evaluation.severity, "breach")
        self.assertIsNotNone(report.order)
        self.assertEqual(report.reclaimed_buckets, 4750)
        self.assertEqual(report.new_snapshot_version, 2)
        self.assertTrue(report.holdout_untouched)

        latest = self.store.get_latest_snapshot("home_feed_ranker")
        self.assertEqual(latest.version, 2)
        self.assertEqual([s.experiment_id for s in latest.plan.allocations], ["exp_keep"])
        self.assertEqual(latest.plan.reserve_buckets, 4750)
        self.assertEqual(latest.plan.holdout_range, BucketRange(0, 500))

        orders = self.tripwire.list_orders("home_feed_ranker")
        self.assertEqual(len(orders), 1)
        self.assertEqual(orders[0].experiment_id, "exp_breach")

    def test_healthy_metrics_stay_ok_and_leave_snapshot_unchanged(self) -> None:
        """Positive lift guardrail stays ok and does not advance snapshot version."""
        ctrl = MetricObservation("exp_breach", "control", "gmv_per_impression", tuple(10.0 + (i % 3) * 0.1 for i in range(30)), 18, 30)
        trt = MetricObservation("exp_breach", "treatment", "gmv_per_impression", tuple(10.5 + (i % 3) * 0.1 for i in range(30)), 21, 30)
        comp = self.metric_svc.compare_observations(ctrl, trt)
        report = self.tripwire.evaluate_and_reclaim(
            "home_feed_ranker", comp, self.threshold, config_hash="cfg_v1", previous_breach_streak=1
        )
        self.assertEqual(report.evaluation.severity, "ok")
        self.assertIsNone(report.order)
        self.assertIsNone(report.new_snapshot_version)
        self.assertEqual(self.store.get_latest_snapshot("home_feed_ranker").version, 1)

    def test_insufficient_data_arm_never_causes_false_tripwire(self) -> None:
        """Empty or under-sampled arms are skipped safely without tripping stop-loss."""
        ctrl = MetricObservation("exp_breach", "control", "gmv_per_impression", (10.0, 10.1, 9.9), 2, 3)
        trt = MetricObservation("exp_breach", "treatment", "gmv_per_impression", (), 0, 0)
        comp = self.metric_svc.compare_observations(ctrl, trt)
        ev = self.tripwire.evaluate("home_feed_ranker", comp, self.threshold, previous_breach_streak=3)
        self.assertEqual(ev.severity, "insufficient_data")
        self.assertFalse(ev.should_trip)

    def test_lower_is_better_metric_trips_on_latency_spike(self) -> None:
        """For lower_is_better metrics like p99_latency_ms, positive surge triggers breach."""
        lat_threshold = GuardrailThreshold(
            metric_name="p99_latency_ms",
            max_relative_drop=0.15,
            min_z_score=-2.33,
            direction="lower_is_better",
            consecutive_windows_to_trip=1,
            min_sample_size=20,
        )
        ctrl = MetricObservation("exp_breach", "control", "p99_latency_ms", tuple(40.0 + (i % 2) for i in range(25)), 25, 25)
        trt = MetricObservation("exp_breach", "treatment", "p99_latency_ms", tuple(55.0 + (i % 2) for i in range(25)), 25, 25)
        comp = self.metric_svc.compare_observations(ctrl, trt)
        ev = self.tripwire.evaluate("home_feed_ranker", comp, lat_threshold)
        self.assertTrue(ev.should_trip)
        self.assertEqual(ev.severity, "breach")
        self.assertGreater(ev.effective_drop, 0.30)

    def test_reclaiming_already_absent_experiment_is_idempotent_and_safe(self) -> None:
        """Second reclaim of an already-removed experiment records 0 reclaimed buckets safely."""
        comp = self._breach_comparison()
        self.tripwire.evaluate_and_reclaim(
            "home_feed_ranker", comp, self.threshold, config_hash="cfg_v1", previous_breach_streak=1, timestamp=1200
        )
        second = self.tripwire.evaluate_and_reclaim(
            "home_feed_ranker", comp, self.threshold, config_hash="cfg_v1", previous_breach_streak=2, timestamp=1300
        )
        self.assertEqual(second.reclaimed_buckets, 0)
        self.assertEqual(second.order.status, "already_reclaimed")
        self.assertTrue(second.holdout_untouched)


if __name__ == "__main__":
    unittest.main()
