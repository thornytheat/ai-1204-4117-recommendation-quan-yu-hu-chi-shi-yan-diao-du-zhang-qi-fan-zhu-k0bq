"""Unit tests for M7 holdout_audit_report."""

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
from mutex_holdout_guard.holdout_audit_report import HoldoutAuditReportService
from mutex_holdout_guard.longterm_holdout_pool import HoldoutPolicy
from mutex_holdout_guard.traffic_snapshot_store import TrafficSnapshotStoreService


class TestHoldoutAuditReport(unittest.TestCase):
    """Verify cross-module conservation reconciliation and WAL ledger hash chain."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="audit_rep_")
        self.db = HoldoutDatabase(Path(self._tmp.name) / "audit.sqlite3")
        self.allocator = DomainSlotAllocatorService(total_buckets=10000)
        self.store = TrafficSnapshotStoreService(self.db)
        self.tripwire = BreachTripwireService(self.db, self.allocator, self.store)
        self.auditor = HoldoutAuditReportService(self.db, self.store)
        self.policy = HoldoutPolicy(
            domain_id="home_feed_ranker",
            holdout_range=BucketRange(0, 500),
            hash_salt="salt_audit",
            cohort_epoch="2026Q4",
            cutoff_ts=1733290000,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_reconciliation_passes_after_allocate_and_tripwire_reclaim(self) -> None:
        """Full allocate -> breach reclaim -> audit reconciles conservation and holdout."""
        plan = self.allocator.allocate_domain(
            "home_feed_ranker",
            [
                ExperimentSlotRequest("exp_a", "rec", 0.4, priority=90),
                ExperimentSlotRequest("exp_b", "rec", 0.6, priority=80),
            ],
            holdout_range=self.policy.holdout_range,
        )
        c1 = self.store.commit_plan(
            "home_feed_ranker", plan, expected_version=0, config_hash="h1", timestamp=1000
        )
        self.auditor.record_event(c1.snapshot, "allocate", payload={"v": 1}, timestamp=1000)

        metric_svc = GuardrailMetricAggService(min_sample_size=10)
        comp = metric_svc.compare_observations(
            MetricObservation("exp_b", "control", "gmv", tuple(10.0 + (i % 2) * 0.1 for i in range(20)), 12, 20),
            MetricObservation("exp_b", "treatment", "gmv", tuple(8.0 + (i % 2) * 0.1 for i in range(20)), 6, 20),
        )
        thr = GuardrailThreshold("gmv", max_relative_drop=0.05, min_z_score=-2.33, consecutive_windows_to_trip=1, min_sample_size=10)
        rep = self.tripwire.evaluate_and_reclaim(
            "home_feed_ranker", comp, thr, config_hash="h1", holdout_policy=self.policy, timestamp=1100
        )
        latest = self.store.get_latest_snapshot("home_feed_ranker")
        self.auditor.record_event(latest, "tripwire_reclaim", payload={"order": rep.order.order_id}, timestamp=1101)

        audit = self.auditor.generate_audit_report("home_feed_ranker", expected_holdout_policy=self.policy)
        self.assertTrue(audit.overall_passed)
        self.assertTrue(audit.conservation.passed)
        self.assertTrue(audit.holdout_integrity.passed)
        self.assertTrue(audit.ledger_chain_valid)
        self.assertEqual(audit.latest_version, 2)
        self.assertEqual(audit.stop_loss_orders_count, 1)
        self.assertEqual(audit.ledger_entries_count, 2)

    def test_ledger_hash_chain_links_sequential_entries(self) -> None:
        """Each audit ledger entry chains its prev_hash directly to the prior entry_hash."""
        plan = self.allocator.allocate_domain(
            "home_feed_ranker",
            [ExperimentSlotRequest("exp_1", "rec", 1.0, priority=80)],
            holdout_range=self.policy.holdout_range,
        )
        c1 = self.store.commit_plan("home_feed_ranker", plan, expected_version=0, config_hash="h1", timestamp=1000)
        e1 = self.auditor.record_event(c1.snapshot, "allocate", timestamp=1001)
        e2 = self.auditor.record_event(c1.snapshot, "checkpoint", timestamp=1002)
        self.assertEqual(e1.prev_hash, "0" * 64)
        self.assertEqual(e2.prev_hash, e1.entry_hash)

    def test_tampered_ledger_row_breaks_chain_validation(self) -> None:
        """Direct SQL tampering of a ledger row causes ledger_chain_valid to become False."""
        plan = self.allocator.allocate_domain(
            "home_feed_ranker",
            [ExperimentSlotRequest("exp_1", "rec", 1.0, priority=80)],
            holdout_range=self.policy.holdout_range,
        )
        c1 = self.store.commit_plan("home_feed_ranker", plan, expected_version=0, config_hash="h1", timestamp=1000)
        self.auditor.record_event(c1.snapshot, "allocate", timestamp=1001)

        with self.db.write_transaction() as conn:
            conn.execute("UPDATE audit_ledger SET active_buckets = 1234 WHERE domain_id = ?", ("home_feed_ranker",))

        audit = self.auditor.generate_audit_report("home_feed_ranker", expected_holdout_policy=self.policy)
        self.assertFalse(audit.ledger_chain_valid)
        self.assertFalse(audit.overall_passed)

    def test_detects_holdout_drift_across_snapshot_versions(self) -> None:
        """Audit fails holdout_integrity if a later version alters holdout bucket boundaries."""
        p1 = self.allocator.allocate_domain(
            "home_feed_ranker",
            [ExperimentSlotRequest("exp_1", "rec", 1.0, priority=80)],
            holdout_range=BucketRange(0, 500),
        )
        p2 = self.allocator.allocate_domain(
            "home_feed_ranker",
            [ExperimentSlotRequest("exp_1", "rec", 1.0, priority=80)],
            holdout_range=BucketRange(0, 300),
        )
        self.store.commit_plan("home_feed_ranker", p1, expected_version=0, config_hash="h1", timestamp=1000)
        self.store.commit_plan("home_feed_ranker", p2, expected_version=1, config_hash="h2", timestamp=1010)
        audit = self.auditor.generate_audit_report("home_feed_ranker", expected_holdout_policy=self.policy)
        self.assertFalse(audit.holdout_integrity.holdout_immutable_across_history)
        self.assertFalse(audit.overall_passed)

    def test_detects_unreclaimed_tripped_experiment_when_reallocated(self) -> None:
        """Audit flags unreclaimed experiment if a breached experiment remains active in latest snapshot."""
        plan = self.allocator.allocate_domain(
            "home_feed_ranker",
            [ExperimentSlotRequest("exp_bad", "rec", 1.0, priority=80)],
            holdout_range=self.policy.holdout_range,
        )
        self.store.commit_plan("home_feed_ranker", plan, expected_version=0, config_hash="h1", timestamp=1000)
        with self.db.write_transaction() as conn:
            conn.execute(
                "INSERT INTO stop_loss_orders "
                "(order_id, domain_id, experiment_id, metric_name, severity, relative_drop, "
                "z_score, reclaimed_buckets, snapshot_version, status, created_at) "
                "VALUES ('slo_x', 'home_feed_ranker', 'exp_bad', 'gmv', 'breach', 0.1, -4.0, 0, 1, 'pending', 1005)"
            )
        audit = self.auditor.generate_audit_report("home_feed_ranker", expected_holdout_policy=self.policy)
        self.assertFalse(audit.holdout_integrity.tripped_experiments_reclaimed)
        self.assertEqual(audit.holdout_integrity.unreclaimed_experiments, ("exp_bad",))


if __name__ == "__main__":
    unittest.main()
