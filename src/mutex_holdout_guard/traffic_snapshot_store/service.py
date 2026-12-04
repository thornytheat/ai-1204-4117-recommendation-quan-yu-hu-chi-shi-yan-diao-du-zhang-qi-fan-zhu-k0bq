"""Service facade for versioned traffic snapshots and config-hash invalidated routing cache."""

from __future__ import annotations

import time
from pathlib import Path

from mutex_holdout_guard.core.holdout_db import HoldoutDatabase, HoldoutGuardError
from mutex_holdout_guard.domain_slot_allocator.contracts import DomainAllocationPlan

from .contracts import (
    RoutingCacheEntry,
    SnapshotCommitRequest,
    SnapshotCommitResult,
    TrafficSnapshot,
)
from .snapshot_registry import SnapshotRegistry, SnapshotRoutingCache


class TrafficSnapshotStoreService:
    """Manages SQLite WAL traffic snapshots with optimistic locks and routing cache coherence."""

    def __init__(self, db: HoldoutDatabase) -> None:
        self.db = db
        self._registry = SnapshotRegistry(db)
        self._cache = SnapshotRoutingCache()

    def commit_plan(
        self,
        domain_id: str,
        plan: DomainAllocationPlan,
        *,
        expected_version: int,
        config_hash: str,
        reason: str = "slot_allocation",
        timestamp: int | None = None,
    ) -> SnapshotCommitResult:
        """Persist a new snapshot version with optimistic locking and invalidate stale cache."""
        ts = int(time.time()) if timestamp is None else int(timestamp)
        req = SnapshotCommitRequest(
            domain_id=domain_id,
            expected_version=expected_version,
            config_hash=config_hash,
            plan=plan,
            reason=reason,
            timestamp=ts,
        )
        snapshot = self._registry.commit_snapshot(req)
        invalidated = self._cache.invalidate(domain_id)
        return SnapshotCommitResult(
            snapshot=snapshot,
            previous_version=expected_version,
            cache_invalidated=invalidated,
        )

    def get_latest_snapshot(self, domain_id: str) -> TrafficSnapshot | None:
        """Load the latest persisted snapshot for a domain."""
        return self._registry.fetch_latest(domain_id)

    def get_snapshot_version(self, domain_id: str, version: int) -> TrafficSnapshot | None:
        """Load a specific historical snapshot version."""
        return self._registry.fetch_version(domain_id, version)

    def list_history(self, domain_id: str, limit: int = 20) -> list[TrafficSnapshot]:
        """List recent snapshot versions in descending order."""
        return self._registry.fetch_history(domain_id, limit=limit)

    def get_routing_table(
        self,
        domain_id: str,
        active_config_hash: str,
    ) -> tuple[RoutingCacheEntry, bool]:
        """Fetch or rebuild routing cache entry keyed by (version, active_config_hash) (TRAP-54)."""
        latest = self._registry.fetch_latest(domain_id)
        if latest is None:
            raise HoldoutGuardError(f"No committed traffic snapshot exists for domain {domain_id}")
        return self._cache.get_or_build(latest, active_config_hash)

    def cache_stats(self) -> dict[str, int]:
        """Inspect routing cache hit/miss/invalidation counters."""
        return self._cache.stats()

    def export_manifest(self, domain_id: str, manifest_path: str | Path) -> Path:
        """Atomically dump the latest snapshot manifest to disk."""
        latest = self._registry.fetch_latest(domain_id)
        if latest is None:
            raise HoldoutGuardError(f"Cannot export manifest: no snapshot for {domain_id}")
        return self._registry.write_manifest(latest, manifest_path)
