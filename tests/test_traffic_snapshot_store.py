"""Unit tests for M5 traffic_snapshot_store (TRAP-26, TRAP-54)."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from mutex_holdout_guard.core import HoldoutDatabase, StaleSnapshotError, compute_config_hash
from mutex_holdout_guard.domain_slot_allocator import (
    BucketRange,
    DomainSlotAllocatorService,
    ExperimentSlotRequest,
)
from mutex_holdout_guard.traffic_snapshot_store import TrafficSnapshotStoreService


class TestTrafficSnapshotStore(unittest.TestCase):
    """Verify SQLite WAL snapshot persistence, optimistic locking, and cache invalidation."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="snap_store_")
        self.db_path = Path(self._tmp.name) / "snapshots.sqlite3"
        self.db = HoldoutDatabase(self.db_path)
        self.store = TrafficSnapshotStoreService(self.db)
        self.allocator = DomainSlotAllocatorService(total_buckets=10000)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _make_plan(self, exp_ids: list[str]) -> object:
        reqs = [
            ExperimentSlotRequest(eid, "rec", weight=1.0, priority=90 - i * 10)
            for i, eid in enumerate(exp_ids)
        ]
        return self.allocator.allocate_domain(
            "home_feed_ranker",
            reqs,
            holdout_range=BucketRange(0, 500),
        )

    def test_optimistic_concurrency_rejects_stale_expected_version_trap26(self) -> None:
        """TRAP-26: Committing with stale expected_version raises StaleSnapshotError."""
        plan_v1 = self._make_plan(["exp_a", "exp_b"])
        cfg_hash = compute_config_hash({"policy": "v1"})
        res1 = self.store.commit_plan(
            "home_feed_ranker", plan_v1, expected_version=0, config_hash=cfg_hash, timestamp=1000
        )
        self.assertEqual(res1.snapshot.version, 1)

        plan_v2 = self._make_plan(["exp_a"])
        res2 = self.store.commit_plan(
            "home_feed_ranker", plan_v2, expected_version=1, config_hash=cfg_hash, timestamp=1010
        )
        self.assertEqual(res2.snapshot.version, 2)

        # Stale writer still holding expected_version=1 must be rejected
        with self.assertRaises(StaleSnapshotError) as ctx:
            self.store.commit_plan(
                "home_feed_ranker", plan_v1, expected_version=1, config_hash=cfg_hash, timestamp=1020
            )
        self.assertEqual(ctx.exception.details["actual_version"], 2)
        self.assertEqual(self.store.get_latest_snapshot("home_feed_ranker").version, 2)

    def test_initial_commit_rejects_nonzero_expected_version_trap26(self) -> None:
        """TRAP-26: Uninitialized domain rejects commits expecting version > 0."""
        plan = self._make_plan(["exp_init"])
        with self.assertRaises(StaleSnapshotError):
            self.store.commit_plan(
                "search_core", plan, expected_version=3, config_hash="hash_a", timestamp=1000
            )

    def test_config_hash_change_invalidates_routing_cache_trap54(self) -> None:
        """TRAP-54: Changing active config_hash invalidates cached routing table immediately."""
        plan = self._make_plan(["exp_a", "exp_b"])
        hash_v1 = compute_config_hash({"policy_version": "v1", "alpha": 0.01})
        hash_v2 = compute_config_hash({"policy_version": "v2", "alpha": 0.005})
        self.store.commit_plan(
            "home_feed_ranker", plan, expected_version=0, config_hash=hash_v1, timestamp=1000
        )

        entry1, hit1 = self.store.get_routing_table("home_feed_ranker", hash_v1)
        entry2, hit2 = self.store.get_routing_table("home_feed_ranker", hash_v1)
        self.assertFalse(hit1)
        self.assertTrue(hit2)
        self.assertEqual(entry1.cache_generation, entry2.cache_generation)

        # Policy config changes -> cache must miss & rebuild with new generation
        entry3, hit3 = self.store.get_routing_table("home_feed_ranker", hash_v2)
        self.assertFalse(hit3)
        self.assertGreater(entry3.cache_generation, entry2.cache_generation)
        self.assertEqual(entry3.config_hash, hash_v2)
        self.assertGreaterEqual(self.store.cache_stats()["invalidations"], 1)

    def test_new_snapshot_commit_invalidates_prior_routing_cache_trap54(self) -> None:
        """TRAP-54: Committing a reclaimed snapshot invalidates stale routing cache."""
        cfg_hash = compute_config_hash({"policy_version": "v1"})
        plan_v1 = self._make_plan(["exp_a", "exp_b"])
        self.store.commit_plan(
            "home_feed_ranker", plan_v1, expected_version=0, config_hash=cfg_hash, timestamp=1000
        )
        entry_v1, _ = self.store.get_routing_table("home_feed_ranker", cfg_hash)
        self.assertEqual(entry_v1.resolve_bucket(100), "__longterm_holdout__")

        reclaimed = self.allocator.reclaim_experiment_slot(plan_v1, "exp_b").updated_plan
        commit_v2 = self.store.commit_plan(
            "home_feed_ranker", reclaimed, expected_version=1, config_hash=cfg_hash, timestamp=1010
        )
        self.assertTrue(commit_v2.cache_invalidated)
        entry_v2, hit_after = self.store.get_routing_table("home_feed_ranker", cfg_hash)
        self.assertFalse(hit_after)
        self.assertEqual(entry_v2.version, 2)
        self.assertEqual(entry_v2.resolve_bucket(9999), "__reserve_pool__")

    def test_sqlite_wal_mode_and_version_history_persistence(self) -> None:
        """Database runs in WAL mode and preserves ordered historical versions."""
        self.assertEqual(self.db.journal_mode(), "wal")
        cfg_hash = "cfg_hist_1"
        for ver in range(3):
            plan = self._make_plan([f"exp_{ver}"])
            self.store.commit_plan(
                "home_feed_ranker", plan, expected_version=ver, config_hash=cfg_hash, timestamp=2000 + ver
            )
        history = self.store.list_history("home_feed_ranker")
        self.assertEqual([h.version for h in history], [3, 2, 1])
        v2 = self.store.get_snapshot_version("home_feed_ranker", 2)
        self.assertIsNotNone(v2)
        self.assertEqual(v2.plan.allocations[0].experiment_id, "exp_1")

    def test_atomic_manifest_export_writes_valid_json(self) -> None:
        """export_manifest atomically writes latest snapshot state to disk."""
        plan = self._make_plan(["exp_manifest"])
        self.store.commit_plan(
            "home_feed_ranker", plan, expected_version=0, config_hash="cfg_m", timestamp=3000
        )
        out_path = Path(self._tmp.name) / "manifests" / "home_feed.json"
        written = self.store.export_manifest("home_feed_ranker", out_path)
        self.assertTrue(written.is_file())
        parsed = json.loads(written.read_text(encoding="utf-8"))
        self.assertEqual(parsed["version"], 1)
        self.assertEqual(parsed["plan"]["total_buckets"], 10000)


if __name__ == "__main__":
    unittest.main()
