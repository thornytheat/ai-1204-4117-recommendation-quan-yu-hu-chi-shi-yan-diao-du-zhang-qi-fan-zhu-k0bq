"""Unit tests for M1 domain_slot_allocator (TRAP-23, TRAP-24)."""

from __future__ import annotations

import unittest

from mutex_holdout_guard.domain_slot_allocator import (
    BucketRange,
    DomainSlotAllocatorService,
    ExperimentSlotRequest,
)


class TestDomainSlotAllocator(unittest.TestCase):
    """Verify largest-remainder bucket conservation and half-open interval partitioning."""

    def setUp(self) -> None:
        self.svc = DomainSlotAllocatorService(total_buckets=10000)

    def test_largest_remainder_exact_integer_conservation_trap24(self) -> None:
        """TRAP-24: Equal 1/3 weights over 9500 buckets conserve integer total without drift."""
        reqs = [
            ExperimentSlotRequest("exp_a", "team_1", weight=1.0, priority=90),
            ExperimentSlotRequest("exp_b", "team_2", weight=1.0, priority=80),
            ExperimentSlotRequest("exp_c", "team_3", weight=1.0, priority=70),
        ]
        counts = self.svc.preview_bucket_counts(reqs, available_buckets=9500)
        self.assertEqual(sum(counts.values()), 9500)
        # 9500 = 3166 * 3 + 2 -> top two priorities receive the +1 remainders
        self.assertEqual(counts["exp_a"], 3167)
        self.assertEqual(counts["exp_b"], 3167)
        self.assertEqual(counts["exp_c"], 3166)

    def test_half_open_intervals_adjacent_without_overlap_trap23(self) -> None:
        """TRAP-23: Adjacent half-open [start, end) slices share boundaries with zero overlap."""
        holdout = BucketRange(0, 500)
        reqs = [
            ExperimentSlotRequest("exp_rank_1", "rank", weight=0.5, priority=90),
            ExperimentSlotRequest("exp_rank_2", "rank", weight=0.5, priority=80),
        ]
        plan = self.svc.allocate_domain("home_feed", reqs, holdout_range=holdout)
        self.assertTrue(plan.conserved)
        self.assertEqual(len(plan.allocations), 2)
        first, second = plan.allocations[0].bucket_range, plan.allocations[1].bucket_range
        self.assertEqual(first.start, 500)
        self.assertEqual(first.end, second.start)
        self.assertFalse(first.overlaps(second))
        self.assertFalse(first.contains(first.end))
        self.assertTrue(second.contains(first.end))
        self.assertFalse(holdout.contains(500))
        self.assertTrue(first.contains(500))

    def test_partial_fill_ratio_preserves_reserve_conservation_trap24(self) -> None:
        """TRAP-24: Partial fill_ratio allocates remaining space to reserve with exact 10,000 sum."""
        plan = self.svc.allocate_domain(
            "home_feed",
            [
                ExperimentSlotRequest("exp_1", "rec", weight=0.7, priority=80),
                ExperimentSlotRequest("exp_2", "rec", weight=0.3, priority=70),
            ],
            holdout_range=BucketRange(0, 500),
            fill_ratio=0.6,
        )
        self.assertTrue(plan.conserved)
        self.assertEqual(plan.holdout_range.width, 500)
        self.assertEqual(plan.active_buckets, 5700)
        self.assertEqual(plan.reserve_buckets, 3800)
        self.assertEqual(plan.holdout_range.width + plan.active_buckets + plan.reserve_buckets, 10000)

    def test_reclaim_experiment_slot_coalesces_reserve_and_keeps_holdout(self) -> None:
        """Reclaiming a slot moves its slice to reserve while keeping holdout untouched."""
        plan = self.svc.allocate_domain(
            "home_feed",
            [
                ExperimentSlotRequest("exp_keep", "rec", weight=0.4, priority=90),
                ExperimentSlotRequest("exp_drop", "rec", weight=0.6, priority=80),
            ],
            holdout_range=BucketRange(0, 500),
            fill_ratio=0.8,
        )
        res = self.svc.reclaim_experiment_slot(plan, "exp_drop")
        self.assertEqual(res.reclaimed_experiment_id, "exp_drop")
        self.assertGreater(res.reclaimed_buckets, 0)
        self.assertTrue(res.updated_plan.conserved)
        self.assertEqual(res.updated_plan.holdout_range, BucketRange(0, 500))
        self.assertEqual([s.experiment_id for s in res.updated_plan.allocations], ["exp_keep"])
        # Reclaimed adjacent slice coalesces with trailing reserve into a single contiguous segment
        self.assertEqual(len(res.updated_plan.reserve_ranges), 1)

    def test_user_routing_partitions_every_user_uniquely(self) -> None:
        """Every hashed user maps deterministically to holdout, an experiment, or reserve."""
        plan = self.svc.allocate_domain(
            "home_feed",
            [
                ExperimentSlotRequest("exp_x", "rec", weight=0.5, priority=90),
                ExperimentSlotRequest("exp_y", "rec", weight=0.5, priority=80),
            ],
            holdout_range=BucketRange(0, 500),
            fill_ratio=0.9,
        )
        lanes = set()
        for idx in range(250):
            routed = self.svc.route_user(plan, f"user_{idx}", "salt_route_test")
            self.assertIn(routed["lane"], {"longterm_holdout", "experiment", "reserve_pool"})
            lanes.add(routed["lane"])
            # Deterministic re-routing check
            self.assertEqual(routed, self.svc.route_user(plan, f"user_{idx}", "salt_route_test"))
        self.assertIn("experiment", lanes)

    def test_free_capacity_summary_reports_conserved_totals(self) -> None:
        """Free capacity summary accurately tracks holdout, active, and reserve segments."""
        plan = self.svc.allocate_domain(
            "search_core",
            [ExperimentSlotRequest("exp_s1", "search", weight=1.0, priority=60)],
            holdout_range=BucketRange(0, 400),
            fill_ratio=0.5,
        )
        cap = self.svc.list_free_capacity(plan)
        self.assertTrue(cap["conserved"])
        self.assertEqual(cap["holdout_buckets"], 400)
        self.assertEqual(cap["active_buckets"], 4800)
        self.assertEqual(cap["reserve_buckets"], 4800)


if __name__ == "__main__":
    unittest.main()
