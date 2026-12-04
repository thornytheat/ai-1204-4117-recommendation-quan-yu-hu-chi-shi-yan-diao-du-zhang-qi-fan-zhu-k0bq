"""Unit tests for M8 rollback_recovery: selective publish withdrawal semantics.

Covers the rollback contract end to end:
* selective withdrawal keeps healthy sibling experiments while removing only the bad one;
* recovery scope preserves stop-loss reclamations that took effect after the anchor point;
* late (expired) rollback orders never overwrite later effective traffic decisions;
* the same rollback_id is idempotent and takes effect at most once;
* a concurrent publish parks the order in conflict without rewriting the new split;
* 10,000-bucket conservation, holdout immutability, and the audit hash chain stay intact.
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from mutex_holdout_guard.core import (
    HoldoutDatabase,
    RollbackConflictError,
    RollbackExpiredError,
    compute_config_hash,
)
from mutex_holdout_guard.domain_slot_allocator import (
    BucketRange,
    DomainSlotAllocatorService,
    ExperimentSlotRequest,
)
from mutex_holdout_guard.holdout_audit_report import HoldoutAuditReportService
from mutex_holdout_guard.rollback_recovery import (
    ROLLBACK_STATUS_CONFLICT,
    ROLLBACK_STATUS_EXECUTED,
    ROLLBACK_STATUS_NOT_FOUND,
    ROLLBACK_STATUS_SUPERSEDED,
    RollbackRecoveryService,
    RollbackRequest,
)
from mutex_holdout_guard.traffic_snapshot_store import TrafficSnapshotStoreService

CFG_HASH = compute_config_hash({"policy": "rollback_test_v1"})


class TestRollbackRecovery(unittest.TestCase):
    """Verify selective rollback lifecycle, idempotency, expiry, and conflict arbitration."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="rollback_")
        self.db = HoldoutDatabase(Path(self._tmp.name) / "rollback.sqlite3")
        self.allocator = DomainSlotAllocatorService(total_buckets=10000)
        self.store = TrafficSnapshotStoreService(self.db)
        self.auditor = HoldoutAuditReportService(self.db, self.store)
        self.rollback = RollbackRecoveryService(self.store, self.auditor)
        # v1: holdout [0,500), three published experiments sharing the remaining 9500 buckets.
        self.plan_v1 = self.allocator.allocate_domain(
            "home_feed_ranker",
            [
                ExperimentSlotRequest("exp_good_a", "rec", 0.4, priority=90),
                ExperimentSlotRequest("exp_bad", "rec", 0.3, priority=80),
                ExperimentSlotRequest("exp_good_b", "rec", 0.3, priority=70),
            ],
            holdout_range=BucketRange(0, 500),
        )
        self.store.commit_plan(
            "home_feed_ranker",
            self.plan_v1,
            expected_version=0,
            config_hash=CFG_HASH,
            reason="batch_publish_v1",
            timestamp=1000,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _plan_ids(self, version: int | None = None) -> list[str]:
        snap = (
            self.store.get_latest_snapshot("home_feed_ranker")
            if version is None
            else self.store.get_snapshot_version("home_feed_ranker", version)
        )
        return [slot.experiment_id for slot in snap.plan.allocations]

    # ------------------------------------------------------------- selective scope

    def test_selective_rollback_removes_only_erroneous_experiment(self) -> None:
        """Withdrawing exp_bad keeps both healthy siblings and commits a new version."""
        report = self.rollback.submit_rollback(
            RollbackRequest(
                rollback_id="rb_001",
                domain_id="home_feed_ranker",
                experiment_ids=("exp_bad",),
                target_version=1,
            ),
            config_hash=CFG_HASH,
            timestamp=1100,
        )
        self.assertEqual(report.order.status, ROLLBACK_STATUS_EXECUTED)
        self.assertEqual(report.withdrawn_experiments, ("exp_bad",))
        self.assertEqual(set(report.retained_experiments), {"exp_good_a", "exp_good_b"})
        self.assertEqual(report.order.new_snapshot_version, 2)
        self.assertGreater(report.order.reclaimed_buckets, 0)

        latest = self.store.get_latest_snapshot("home_feed_ranker")
        self.assertEqual(latest.version, 2)
        self.assertEqual(set(self._plan_ids()), {"exp_good_a", "exp_good_b"})
        # Holdout slice is never touched by a rollback.
        self.assertEqual(latest.plan.holdout_range, BucketRange(0, 500))
        # Conservation still holds exactly over 10,000 buckets.
        self.assertTrue(latest.plan.conserved)
        self.assertEqual(
            latest.plan.holdout_range.width
            + latest.plan.active_buckets
            + latest.plan.reserve_buckets,
            10000,
        )

    def test_full_version_restore_is_not_used_healthy_siblings_survive(self) -> None:
        """Rollback must not restore the whole prior version, which would also drop healthy exps."""
        # A second healthy publish adds another experiment at v2 before the rollback is filed
        # against the original v1 batch — healthy experiments from both versions stay online.
        plan_v2 = self.allocator.allocate_domain(
            "home_feed_ranker",
            [
                ExperimentSlotRequest("exp_good_a", "rec", 0.3, priority=90),
                ExperimentSlotRequest("exp_bad", "rec", 0.2, priority=80),
                ExperimentSlotRequest("exp_good_b", "rec", 0.2, priority=70),
                ExperimentSlotRequest("exp_good_c", "rec", 0.3, priority=60),
            ],
            holdout_range=BucketRange(0, 500),
        )
        self.store.commit_plan(
            "home_feed_ranker",
            plan_v2,
            expected_version=1,
            config_hash=CFG_HASH,
            reason="batch_publish_v2",
            timestamp=1050,
        )
        # The late anchor v1 is already superseded -> expired, nothing is rewritten.
        with self.assertRaises(RollbackExpiredError) as ctx:
            self.rollback.submit_rollback(
                RollbackRequest(
                    rollback_id="rb_late",
                    domain_id="home_feed_ranker",
                    experiment_ids=("exp_bad",),
                    target_version=1,
                ),
                config_hash=CFG_HASH,
                timestamp=1200,
            )
        self.assertEqual(ctx.exception.error_code, "ROLLBACK_EXPIRED")
        order = self.rollback.get_order("home_feed_ranker", "rb_late")
        self.assertEqual(order.status, ROLLBACK_STATUS_SUPERSEDED)
        self.assertIsNone(order.new_snapshot_version)
        # v2 split remains fully intact.
        self.assertEqual(self.store.get_latest_snapshot("home_feed_ranker").version, 2)
        self.assertIn("exp_good_c", self._plan_ids())

    def test_rollback_preserves_stop_loss_reclamation_after_anchor(self) -> None:
        """A stop-loss that became effective after the anchor is not resurrected by rollback."""
        # Tripwire-style reclaim of exp_good_b at v2 (moves its slice into reserve).
        reclaim_v2 = self.allocator.reclaim_experiment_slot(self.plan_v1, "exp_good_b").updated_plan
        self.store.commit_plan(
            "home_feed_ranker",
            reclaim_v2,
            expected_version=1,
            config_hash=CFG_HASH,
            reason="tripwire_reclaim:exp_good_b:gmv",
            timestamp=1080,
        )
        # Late rollback anchored at v1 must expire because the domain moved to v2.
        with self.assertRaises(RollbackExpiredError):
            self.rollback.submit_rollback(
                RollbackRequest(
                    rollback_id="rb_after_reclaim",
                    domain_id="home_feed_ranker",
                    experiment_ids=("exp_bad",),
                    target_version=1,
                ),
                config_hash=CFG_HASH,
                timestamp=1300,
            )
        latest = self.store.get_latest_snapshot("home_feed_ranker")
        self.assertEqual(latest.version, 2)
        # The reclaimed experiment stays out of the active split (decision remains effective).
        self.assertNotIn("exp_good_b", self._plan_ids())

    def test_recovery_scope_merges_withdrawn_slice_into_reserve(self) -> None:
        """Withdrawn buckets are returned to reserve and adjacent reserve ranges are coalesced."""
        before = self.store.get_latest_snapshot("home_feed_ranker")
        reserve_before = before.plan.reserve_buckets
        report = self.rollback.submit_rollback(
            RollbackRequest(
                rollback_id="rb_reserve",
                domain_id="home_feed_ranker",
                experiment_ids=("exp_bad",),
                target_version=1,
            ),
            config_hash=CFG_HASH,
            timestamp=1100,
        )
        after = self.store.get_latest_snapshot("home_feed_ranker")
        self.assertEqual(
            after.plan.reserve_buckets, reserve_before + report.order.reclaimed_buckets
        )
        # Reserve ranges stay pairwise disjoint (adjacent ranges merged, no overlap).
        for i, left in enumerate(after.plan.reserve_ranges):
            for right in after.plan.reserve_ranges[i + 1:]:
                self.assertFalse(left.overlaps(right))

    # ------------------------------------------------------------- idempotency

    def test_same_rollback_id_is_idempotent_and_applies_once(self) -> None:
        """Retrying the same rollback_id returns the stored order and commits no new version."""
        req = RollbackRequest(
            rollback_id="rb_idem",
            domain_id="home_feed_ranker",
            experiment_ids=("exp_bad",),
            target_version=1,
        )
        first = self.rollback.submit_rollback(req, config_hash=CFG_HASH, timestamp=1100)
        self.assertFalse(first.idempotent_replay)
        self.assertEqual(first.order.new_snapshot_version, 2)

        second = self.rollback.submit_rollback(req, config_hash=CFG_HASH, timestamp=1101)
        self.assertTrue(second.idempotent_replay)
        self.assertEqual(second.order.status, ROLLBACK_STATUS_EXECUTED)
        self.assertEqual(second.order.new_snapshot_version, 2)

        # Only one rollback snapshot exists; version did not advance on retry.
        self.assertEqual(self.store.get_latest_snapshot("home_feed_ranker").version, 2)
        orders = self.rollback.list_orders("home_feed_ranker")
        self.assertEqual(len(orders), 1)
        self.assertEqual(orders[0].rollback_id, "rb_idem")

    def test_withdrawing_already_absent_experiment_reports_not_found(self) -> None:
        """An experiment already absent from the effective split yields not_found, no new version."""
        report = self.rollback.submit_rollback(
            RollbackRequest(
                rollback_id="rb_missing",
                domain_id="home_feed_ranker",
                experiment_ids=("exp_never_published",),
                target_version=1,
            ),
            config_hash=CFG_HASH,
            timestamp=1100,
        )
        self.assertEqual(report.order.status, ROLLBACK_STATUS_NOT_FOUND)
        self.assertEqual(report.absent_experiments, ("exp_never_published",))
        self.assertIsNone(report.order.new_snapshot_version)
        self.assertEqual(self.store.get_latest_snapshot("home_feed_ranker").version, 1)
        # Retrying the not_found order is still idempotent.
        replay = self.rollback.submit_rollback(
            RollbackRequest(
                rollback_id="rb_missing",
                domain_id="home_feed_ranker",
                experiment_ids=("exp_never_published",),
                target_version=1,
            ),
            config_hash=CFG_HASH,
            timestamp=1101,
        )
        self.assertTrue(replay.idempotent_replay)
        self.assertEqual(replay.order.status, ROLLBACK_STATUS_NOT_FOUND)

    # ------------------------------------------------------------- concurrency

    def test_concurrent_publish_parks_rollback_in_conflict(self) -> None:
        """A publish committing between rollback anchoring and execution parks the order.

        A real service-level race is exercised: the rollback order is registered first, then a
        concurrent publish advances the version before the order executes. The order parks in
        conflict and the newer split is never rewritten back to old values.
        """
        # Register the rollback order while v1 is still effective.
        self.rollback.registry.insert_pending(
            rollback_id="rb_race",
            domain_id="home_feed_ranker",
            target_version=1,
            base_version=1,
            experiment_ids=("exp_bad",),
            reason="race_case",
            timestamp=1100,
        )
        # A concurrent publish wins the write transaction and moves the domain to v2.
        plan_race = self.allocator.allocate_domain(
            "home_feed_ranker",
            [ExperimentSlotRequest("exp_race", "rec", 1.0, priority=99)],
            holdout_range=BucketRange(0, 500),
        )
        self.store.commit_plan(
            "home_feed_ranker",
            plan_race,
            expected_version=1,
            config_hash=CFG_HASH,
            reason="concurrent_publish",
            timestamp=1150,
        )

        with self.assertRaises(RollbackConflictError) as ctx:
            self.rollback._execute_order(
                self.rollback.get_order("home_feed_ranker", "rb_race"),
                config_hash=CFG_HASH,
                timestamp=1160,
            )
        self.assertEqual(ctx.exception.error_code, "ROLLBACK_CONFLICT")

        order = self.rollback.get_order("home_feed_ranker", "rb_race")
        self.assertEqual(order.status, ROLLBACK_STATUS_CONFLICT)
        self.assertIn("Concurrent publish", order.conflict_detail)
        self.assertIsNone(order.new_snapshot_version)
        # The newer publish wins and remains the effective split (not reverted to old values).
        latest = self.store.get_latest_snapshot("home_feed_ranker")
        self.assertEqual(latest.version, 2)
        self.assertEqual(self._plan_ids(), ["exp_race"])

    def test_optimistic_lock_loss_inside_execution_parks_conflict(self) -> None:
        """A publish landing in the commit race window converts StaleSnapshotError to conflict."""
        # Pending order anchored at v1; execution reads v1 but another writer advances to v2
        # before the optimistic commit, so the snapshot registry rejects the stale write.
        self.rollback.registry.insert_pending(
            rollback_id="rb_lock",
            domain_id="home_feed_ranker",
            target_version=1,
            base_version=1,
            experiment_ids=("exp_bad",),
            reason="lock_race",
            timestamp=1100,
        )
        original_commit = self.store.commit_plan

        def commit_intercept(*args, **kwargs):
            if kwargs.get("reason", "").startswith("selective_rollback:"):
                # Simulate the race window: another publish commits first.
                plan_race = self.allocator.allocate_domain(
                    "home_feed_ranker",
                    [ExperimentSlotRequest("exp_race", "rec", 1.0, priority=99)],
                    holdout_range=BucketRange(0, 500),
                )
                original_commit(
                    "home_feed_ranker",
                    plan_race,
                    expected_version=1,
                    config_hash=CFG_HASH,
                    reason="concurrent_publish",
                    timestamp=1150,
                )
            return original_commit(*args, **kwargs)

        self.store.commit_plan = commit_intercept  # type: ignore[method-assign]
        try:
            with self.assertRaises(RollbackConflictError):
                self.rollback._execute_order(
                    self.rollback.get_order("home_feed_ranker", "rb_lock"),
                    config_hash=CFG_HASH,
                    timestamp=1160,
                )
        finally:
            self.store.commit_plan = original_commit  # type: ignore[method-assign]

        order = self.rollback.get_order("home_feed_ranker", "rb_lock")
        self.assertEqual(order.status, ROLLBACK_STATUS_CONFLICT)
        self.assertEqual(self.store.get_latest_snapshot("home_feed_ranker").version, 2)
        self.assertEqual(self._plan_ids(), ["exp_race"])

    def test_version_drift_between_anchor_and_execute_parks_conflict(self) -> None:
        """If current_version already differs at execution, order parks in conflict directly."""
        # Register the order against v1, then simulate a publish moving the domain to v2.
        self.rollback.registry.insert_pending(
            rollback_id="rb_drift",
            domain_id="home_feed_ranker",
            target_version=1,
            base_version=1,
            experiment_ids=("exp_bad",),
            reason="drift_case",
            timestamp=1100,
        )
        plan_v2 = self.allocator.reclaim_experiment_slot(self.plan_v1, "exp_good_a").updated_plan
        self.store.commit_plan(
            "home_feed_ranker",
            plan_v2,
            expected_version=1,
            config_hash=CFG_HASH,
            reason="other_publish",
            timestamp=1120,
        )
        with self.assertRaises(RollbackConflictError):
            self.rollback._execute_order(
                self.rollback.get_order("home_feed_ranker", "rb_drift"),
                config_hash=CFG_HASH,
                timestamp=1130,
            )
        order = self.rollback.get_order("home_feed_ranker", "rb_drift")
        self.assertEqual(order.status, ROLLBACK_STATUS_CONFLICT)
        # v2 stays effective.
        self.assertEqual(self.store.get_latest_snapshot("home_feed_ranker").version, 2)

    # ------------------------------------------------------------- audit & validation

    def test_executed_rollback_extends_hash_chained_audit_ledger(self) -> None:
        """Each executed rollback appends a hash-chained, conservation-passing ledger entry."""
        self.rollback.submit_rollback(
            RollbackRequest(
                rollback_id="rb_audit",
                domain_id="home_feed_ranker",
                experiment_ids=("exp_bad",),
                target_version=1,
            ),
            config_hash=CFG_HASH,
            timestamp=1100,
        )
        entries = self.auditor.list_ledger_entries("home_feed_ranker")
        self.assertTrue(entries)
        self.assertEqual(entries[-1].event_type, "selective_rollback")
        self.assertTrue(entries[-1].conserved)
        report = self.auditor.generate_audit_report("home_feed_ranker")
        self.assertTrue(report.ledger_chain_valid)
        self.assertTrue(report.overall_passed)
        self.assertTrue(report.holdout_integrity.holdout_immutable_across_history)

    def test_unknown_target_version_is_rejected(self) -> None:
        """Anchoring a rollback at a version that never existed raises a guard error."""
        with self.assertRaises(Exception):
            self.rollback.submit_rollback(
                RollbackRequest(
                    rollback_id="rb_bad_anchor",
                    domain_id="home_feed_ranker",
                    experiment_ids=("exp_bad",),
                    target_version=99,
                ),
                config_hash=CFG_HASH,
                timestamp=1100,
            )

    def test_invalid_request_contracts_are_rejected(self) -> None:
        """RollbackRequest enforces a non-empty id, experiments, and a positive target version."""
        with self.assertRaises(ValueError):
            RollbackRequest(
                rollback_id=" ",
                domain_id="home_feed_ranker",
                experiment_ids=("exp_bad",),
                target_version=1,
            )
        with self.assertRaises(ValueError):
            RollbackRequest(
                rollback_id="rb_x",
                domain_id="home_feed_ranker",
                experiment_ids=(),
                target_version=1,
            )
        with self.assertRaises(ValueError):
            RollbackRequest(
                rollback_id="rb_y",
                domain_id="home_feed_ranker",
                experiment_ids=("exp_bad",),
                target_version=0,
            )


if __name__ == "__main__":
    unittest.main()
