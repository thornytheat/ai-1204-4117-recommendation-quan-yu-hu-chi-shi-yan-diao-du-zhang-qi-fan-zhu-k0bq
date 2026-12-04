"""SQLite WAL optimistic-concurrency snapshot registry and config-hash routing cache."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from mutex_holdout_guard.core.holdout_db import (
    ConservationError,
    HoldoutDatabase,
    StaleSnapshotError,
    atomic_write_json,
)

from .contracts import (
    RoutingCacheEntry,
    SnapshotCommitRequest,
    SnapshotCommitResult,
    TrafficSnapshot,
)


class SnapshotRoutingCache:
    """In-memory routing cache invalidated whenever (version, config_hash) drifts (TRAP-54)."""

    def __init__(self) -> None:
        self._entries: dict[str, RoutingCacheEntry] = {}
        self._generation = 0
        self.hits = 0
        self.misses = 0
        self.invalidations = 0

    def get_or_build(
        self,
        snapshot: TrafficSnapshot,
        active_config_hash: str,
    ) -> tuple[RoutingCacheEntry, bool]:
        """Return cached routing table only if version AND config_hash both match (TRAP-54)."""
        cached = self._entries.get(snapshot.domain_id)
        if (
            cached is not None
            and cached.version == snapshot.version
            and cached.config_hash == active_config_hash
            and snapshot.config_hash == active_config_hash
        ):
            self.hits += 1
            return cached, True

        if cached is not None:
            self.invalidations += 1
        self.misses += 1
        self._generation += 1

        slot_index = tuple(
            sorted(
                (slot.bucket_range.start, slot.bucket_range.end, slot.experiment_id)
                for slot in snapshot.plan.allocations
            )
        )
        rebuilt = RoutingCacheEntry(
            domain_id=snapshot.domain_id,
            version=snapshot.version,
            config_hash=active_config_hash,
            holdout_range=snapshot.plan.holdout_range,
            slot_index=slot_index,
            cache_generation=self._generation,
        )
        self._entries[snapshot.domain_id] = rebuilt
        return rebuilt, False

    def invalidate(self, domain_id: str) -> bool:
        if domain_id in self._entries:
            del self._entries[domain_id]
            self.invalidations += 1
            return True
        return False

    def stats(self) -> dict[str, int]:
        return {
            "hits": self.hits,
            "misses": self.misses,
            "invalidations": self.invalidations,
            "generation": self._generation,
        }


class SnapshotRegistry:
    """SQLite WAL snapshot persistence enforcing optimistic concurrency version checks (TRAP-26)."""

    def __init__(self, db: HoldoutDatabase) -> None:
        self.db = db

    def commit_snapshot(self, req: SnapshotCommitRequest) -> TrafficSnapshot:
        """Atomically commit a new version if current_version == expected_version (TRAP-26)."""
        if not req.plan.conserved:
            raise ConservationError(
                f"Cannot persist unconserved plan for domain {req.domain_id}"
            )
        if req.expected_version < 0:
            raise StaleSnapshotError(
                f"expected_version must be >= 0, got {req.expected_version}",
                details={"domain_id": req.domain_id, "expected_version": req.expected_version},
            )

        allocs_json = json.dumps([slot.to_dict() for slot in req.plan.allocations], sort_keys=True)
        reserves_json = json.dumps([rng.to_dict() for rng in req.plan.reserve_ranges], sort_keys=True)

        with self.db.write_transaction() as conn:
            row = conn.execute(
                "SELECT current_version, config_hash FROM domain_versions WHERE domain_id = ?",
                (req.domain_id,),
            ).fetchone()

            if row is None:
                if req.expected_version != 0:
                    raise StaleSnapshotError(
                        f"Domain {req.domain_id} has version 0, cannot commit against expected_version={req.expected_version}",
                        details={"domain_id": req.domain_id, "actual_version": 0, "expected_version": req.expected_version},
                    )
                new_version = 1
                try:
                    conn.execute(
                        "INSERT INTO domain_versions (domain_id, current_version, config_hash, updated_at) "
                        "VALUES (?, ?, ?, ?)",
                        (req.domain_id, new_version, req.config_hash, req.timestamp),
                    )
                except sqlite3.IntegrityError as exc:
                    raise StaleSnapshotError(
                        f"Concurrent initialization race detected for domain {req.domain_id}",
                        details={"domain_id": req.domain_id, "expected_version": req.expected_version},
                    ) from exc
            else:
                actual_version = int(row["current_version"])
                if actual_version != req.expected_version:
                    raise StaleSnapshotError(
                        f"Stale snapshot write rejected for {req.domain_id}: "
                        f"expected_version={req.expected_version}, actual_version={actual_version}",
                        details={
                            "domain_id": req.domain_id,
                            "expected_version": req.expected_version,
                            "actual_version": actual_version,
                        },
                    )
                new_version = actual_version + 1
                cursor = conn.execute(
                    "UPDATE domain_versions SET current_version = ?, config_hash = ?, updated_at = ? "
                    "WHERE domain_id = ? AND current_version = ?",
                    (new_version, req.config_hash, req.timestamp, req.domain_id, req.expected_version),
                )
                if cursor.rowcount != 1:
                    raise StaleSnapshotError(
                        f"Optimistic lock lost for domain {req.domain_id} at version {req.expected_version}",
                        details={"domain_id": req.domain_id, "expected_version": req.expected_version},
                    )

            conn.execute(
                "INSERT INTO traffic_snapshots "
                "(domain_id, version, config_hash, total_buckets, holdout_start, holdout_end, "
                "allocations_json, reserve_ranges_json, reason, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    req.domain_id,
                    new_version,
                    req.config_hash,
                    req.plan.total_buckets,
                    req.plan.holdout_range.start,
                    req.plan.holdout_range.end,
                    allocs_json,
                    reserves_json,
                    req.reason,
                    req.timestamp,
                ),
            )

        return TrafficSnapshot(
            domain_id=req.domain_id,
            version=new_version,
            config_hash=req.config_hash,
            plan=req.plan,
            reason=req.reason,
            created_at=req.timestamp,
        )

    def fetch_latest(self, domain_id: str) -> TrafficSnapshot | None:
        with self.db.read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM traffic_snapshots WHERE domain_id = ? ORDER BY version DESC LIMIT 1",
                (domain_id,),
            ).fetchone()
        return TrafficSnapshot.from_row(row) if row is not None else None

    def fetch_version(self, domain_id: str, version: int) -> TrafficSnapshot | None:
        with self.db.read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM traffic_snapshots WHERE domain_id = ? AND version = ?",
                (domain_id, version),
            ).fetchone()
        return TrafficSnapshot.from_row(row) if row is not None else None

    def fetch_history(self, domain_id: str, limit: int = 20) -> list[TrafficSnapshot]:
        with self.db.read_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM traffic_snapshots WHERE domain_id = ? ORDER BY version DESC LIMIT ?",
                (domain_id, max(1, limit)),
            ).fetchall()
        return [TrafficSnapshot.from_row(row) for row in rows]

    def write_manifest(self, snapshot: TrafficSnapshot, manifest_path: str | Path) -> Path:
        return atomic_write_json(manifest_path, snapshot.to_dict())
