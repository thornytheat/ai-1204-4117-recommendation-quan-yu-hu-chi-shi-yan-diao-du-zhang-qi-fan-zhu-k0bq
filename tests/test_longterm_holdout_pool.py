"""Unit tests for M3 longterm_holdout_pool (TRAP-42)."""

from __future__ import annotations

import unittest

from mutex_holdout_guard.core import LeakageViolationError
from mutex_holdout_guard.domain_slot_allocator import (
    BucketRange,
    DomainSlotAllocatorService,
    ExperimentSlotRequest,
    SlotAllocation,
)
from mutex_holdout_guard.domain_slot_allocator.contracts import DomainAllocationPlan
from mutex_holdout_guard.longterm_holdout_pool import (
    HoldoutPolicy,
    LongtermHoldoutPoolService,
    UserExposureEvent,
)


class TestLongtermHoldoutPool(unittest.TestCase):
    """Verify reverse-holdout cohort determinism, isolation, and temporal leakage barrier."""

    def setUp(self) -> None:
        self.svc = LongtermHoldoutPoolService()
        self.policy = HoldoutPolicy(
            domain_id="home_feed_ranker",
            holdout_range=BucketRange(0, 500),
            hash_salt="salt_holdout_unit",
            cohort_epoch="2026Q4_holdout",
            cutoff_ts=1733290000,
        )

    def test_temporal_barrier_strips_future_events_and_features_trap42(self) -> None:
        """TRAP-42: Events with event_ts or feature_ts > cutoff_ts are dropped as future leakage."""
        events = [
            UserExposureEvent("u1", event_ts=1733289900, metric_value=10.0, converted=1, feature_ts=1733289800),
            UserExposureEvent("u2", event_ts=1733290000, metric_value=12.0, converted=1, feature_ts=1733290000),
            UserExposureEvent("u3_future_ev", event_ts=1733290001, metric_value=999.0, converted=1),
            UserExposureEvent("u4_future_feat", event_ts=1733289500, metric_value=500.0, converted=1, feature_ts=1733290500),
        ]
        audit = self.svc.enforce_temporal_barrier(events, cutoff_ts=1733290000)
        self.assertTrue(audit.leakage_detected)
        self.assertEqual(len(audit.accepted_events), 2)
        self.assertEqual(len(audit.dropped_future_events), 2)
        self.assertEqual({e.user_id for e in audit.accepted_events}, {"u1", "u2"})

    def test_strict_temporal_barrier_raises_leakage_error_trap42(self) -> None:
        """TRAP-42: strict=True raises LeakageViolationError when future labels are supplied."""
        events = [
            UserExposureEvent("u_ok", event_ts=1733289000, metric_value=8.0, converted=0),
            UserExposureEvent("u_leak", event_ts=1733290120, metric_value=120.0, converted=1),
        ]
        with self.assertRaises(LeakageViolationError):
            self.svc.enforce_temporal_barrier(events, cutoff_ts=1733290000, strict=True)

    def test_cohort_baseline_excludes_leaked_outliers_trap42(self) -> None:
        """TRAP-42: Baseline mean and CVR remain unaffected by future-timestamp extreme outliers."""
        clean_events = [
            UserExposureEvent(f"user_{i}", event_ts=1733289000 + i, metric_value=10.0, converted=1)
            for i in range(60)
        ]
        contaminated = list(clean_events) + [
            UserExposureEvent(f"user_future_{i}", event_ts=1733290500 + i, metric_value=50000.0, converted=1)
            for i in range(20)
        ]
        clean_summary, _ = self.svc.evaluate_cohort_baseline(self.policy, clean_events)
        filtered_summary, audit = self.svc.evaluate_cohort_baseline(self.policy, contaminated)
        self.assertEqual(filtered_summary.dropped_future_count, 20)
        self.assertFalse(filtered_summary.leakage_free)
        self.assertTrue(audit.leakage_detected)
        self.assertAlmostEqual(filtered_summary.holdout_mean_metric, clean_summary.holdout_mean_metric, places=6)
        self.assertAlmostEqual(filtered_summary.eligible_mean_metric, clean_summary.eligible_mean_metric, places=6)

    def test_sticky_assignment_determinism_and_holdout_ratio(self) -> None:
        """Reverse holdout assignment is deterministic and approximates configured 5% share."""
        users = [f"shopper_{i}" for i in range(2000)]
        batch1 = self.svc.assign_batch(users, self.policy)
        batch2 = self.svc.assign_batch(users, self.policy)
        self.assertEqual(batch1, batch2)
        in_holdout = sum(1 for a in batch1 if a.in_holdout)
        self.assertGreater(in_holdout, 60)
        self.assertLess(in_holdout, 150)
        for item in batch1:
            self.assertEqual(item.eligible_for_experiments, not item.in_holdout)

    def test_verify_plan_isolation_passes_for_clean_allocator_plan(self) -> None:
        """Clean allocation plan preserves holdout slice with zero overlapping experiments."""
        allocator = DomainSlotAllocatorService(total_buckets=10000)
        plan = allocator.allocate_domain(
            self.policy.domain_id,
            [ExperimentSlotRequest("exp_1", "rec", 1.0, priority=80)],
            holdout_range=self.policy.holdout_range,
        )
        iso = self.svc.verify_plan_isolation(self.policy, plan)
        self.assertTrue(iso["isolated"])
        self.assertEqual(iso["violating_experiments"], [])

    def test_verify_plan_isolation_flags_holdout_overlap(self) -> None:
        """Corrupted plan whose experiment slice touches [0, 500) fails isolation verification."""
        bad_plan = DomainAllocationPlan(
            domain_id=self.policy.domain_id,
            total_buckets=10000,
            holdout_range=BucketRange(0, 500),
            allocations=(
                SlotAllocation("exp_bad", "rec", BucketRange(450, 2000), priority=80),
            ),
            reserve_ranges=(BucketRange(2000, 10000),),
        )
        iso = self.svc.verify_plan_isolation(self.policy, bad_plan)
        self.assertFalse(iso["isolated"])
        self.assertEqual(iso["violating_experiments"], ["exp_bad"])


if __name__ == "__main__":
    unittest.main()
