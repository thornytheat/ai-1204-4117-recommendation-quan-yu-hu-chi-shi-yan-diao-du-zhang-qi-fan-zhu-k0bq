"""SQLite WAL persistence for rollback orders with idempotency and concurrency guards.

Concurrency model
-----------------
Every decision is taken inside a single ``BEGIN IMMEDIATE`` write transaction so the
domain version check and the rollback-order state transition are atomic:

* a retry carrying the same ``(domain_id, rollback_id)`` returns the stored order and is
  flagged as an idempotent replay — an order takes effect at most once;
* a publish that commits between anchoring the rollback and executing it advances
  ``current_version``; the order is then parked in ``conflict`` and never rewrites the
  newer traffic split back to old values;
* a late order whose anchored version is already behind an effective later decision is
  persisted as ``superseded`` (expired) without touching any snapshot.
"""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from mutex_holdout_guard.core.holdout_db import HoldoutDatabase, HoldoutGuardError

from .contracts import (
    ROLLBACK_STATUS_CONFLICT,
    ROLLBACK_STATUS_PENDING,
    ROLLBACK_STATUS_SUPERSEDED,
    TERMINAL_STATUSES,
    RollbackOrder,
)


class RollbackRegistry:
    """Stores and transitions rollback orders inside SQLite WAL transactions."""

    def __init__(self, db: HoldoutDatabase) -> None:
        self.db = db

    def insert_pending(
        self,
        *,
        rollback_id: str,
        domain_id: str,
        target_version: int,
        base_version: int,
        experiment_ids: tuple[str, ...],
        reason: str,
        timestamp: int,
    ) -> RollbackOrder:
        """Register a brand-new rollback order; duplicate ids surface the stored order."""
        payload = json.dumps(list(experiment_ids), sort_keys=True)
        with self.db.write_transaction() as conn:
            existing = self._fetch_locked(conn, domain_id, rollback_id)
            if existing is not None:
                return existing
            conn.execute(
                "INSERT INTO rollback_orders "
                "(rollback_id, domain_id, target_version, base_version, experiment_ids_json, "
                "status, reason, conflict_detail, new_snapshot_version, reclaimed_buckets, "
                "created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, 0, ?, ?)",
                (
                    rollback_id,
                    domain_id,
                    target_version,
                    base_version,
                    payload,
                    ROLLBACK_STATUS_PENDING,
                    reason,
                    "",
                    timestamp,
                    timestamp,
                ),
            )
            created = self._fetch_locked(conn, domain_id, rollback_id)
        assert created is not None
        return created

    def fetch(self, domain_id: str, rollback_id: str) -> RollbackOrder | None:
        with self.db.read_connection() as conn:
            row = self._fetch_locked(conn, domain_id, rollback_id)
        return row

    def list_orders(self, domain_id: str) -> list[RollbackOrder]:
        with self.db.read_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM rollback_orders WHERE domain_id = ? ORDER BY created_at ASC, rollback_id ASC",
                (domain_id,),
            ).fetchall()
        return [RollbackOrder.from_row(row) for row in rows]

    def resolve_anchor_state(
        self,
        *,
        domain_id: str,
        target_version: int,
    ) -> dict[str, Any]:
        """Read current version and anchor snapshot existence within one locked transaction.

        Returns a dict describing whether the anchored publish still exists and whether the
        domain has moved past it via later effective traffic decisions.
        """
        with self.db.write_transaction() as conn:
            version_row = conn.execute(
                "SELECT current_version FROM domain_versions WHERE domain_id = ?",
                (domain_id,),
            ).fetchone()
            if version_row is None:
                return {"domain_exists": False, "current_version": 0, "anchor_exists": False}
            current_version = int(version_row["current_version"])
            anchor_row = conn.execute(
                "SELECT version FROM traffic_snapshots WHERE domain_id = ? AND version = ?",
                (domain_id, target_version),
            ).fetchone()
            return {
                "domain_exists": True,
                "current_version": current_version,
                "anchor_exists": anchor_row is not None,
                "moved_past_anchor": current_version > target_version,
            }

    def park_conflict(
        self,
        *,
        domain_id: str,
        rollback_id: str,
        detail: str,
        timestamp: int,
    ) -> RollbackOrder:
        """Park a pending order in conflict because a concurrent publish moved the version."""
        return self._transition(
            domain_id=domain_id,
            rollback_id=rollback_id,
            status=ROLLBACK_STATUS_CONFLICT,
            conflict_detail=detail,
            new_snapshot_version=None,
            reclaimed_buckets=None,
            timestamp=timestamp,
        )

    def mark_superseded(
        self,
        *,
        domain_id: str,
        rollback_id: str,
        detail: str,
        timestamp: int,
    ) -> RollbackOrder:
        """Expire a late order whose anchor version has been overtaken by later decisions."""
        return self._transition(
            domain_id=domain_id,
            rollback_id=rollback_id,
            status=ROLLBACK_STATUS_SUPERSEDED,
            conflict_detail=detail,
            new_snapshot_version=None,
            reclaimed_buckets=None,
            timestamp=timestamp,
        )

    def mark_executed(
        self,
        *,
        domain_id: str,
        rollback_id: str,
        new_snapshot_version: int,
        reclaimed_buckets: int,
        timestamp: int,
    ) -> RollbackOrder:
        return self._transition(
            domain_id=domain_id,
            rollback_id=rollback_id,
            status="executed",
            conflict_detail="",
            new_snapshot_version=new_snapshot_version,
            reclaimed_buckets=reclaimed_buckets,
            timestamp=timestamp,
        )

    def mark_not_found(
        self,
        *,
        domain_id: str,
        rollback_id: str,
        detail: str,
        timestamp: int,
    ) -> RollbackOrder:
        return self._transition(
            domain_id=domain_id,
            rollback_id=rollback_id,
            status="not_found",
            conflict_detail=detail,
            new_snapshot_version=None,
            reclaimed_buckets=0,
            timestamp=timestamp,
        )

    def _transition(
        self,
        *,
        domain_id: str,
        rollback_id: str,
        status: str,
        conflict_detail: str,
        new_snapshot_version: int | None,
        reclaimed_buckets: int | None,
        timestamp: int,
    ) -> RollbackOrder:
        with self.db.write_transaction() as tx_conn:
            current = self._fetch_locked(tx_conn, domain_id, rollback_id)
            if current is None:
                raise HoldoutGuardError(
                    f"Rollback order {rollback_id} for domain {domain_id} does not exist"
                )
            if current.status in TERMINAL_STATUSES:
                # Never overwrite a terminal decision: retries are answered by the stored row.
                return current
            tx_conn.execute(
                "UPDATE rollback_orders SET status = ?, conflict_detail = ?, "
                "new_snapshot_version = COALESCE(?, new_snapshot_version), "
                "reclaimed_buckets = COALESCE(?, reclaimed_buckets), updated_at = ? "
                "WHERE domain_id = ? AND rollback_id = ?",
                (
                    status,
                    conflict_detail,
                    new_snapshot_version,
                    reclaimed_buckets,
                    timestamp,
                    domain_id,
                    rollback_id,
                ),
            )
            updated = self._fetch_locked(tx_conn, domain_id, rollback_id)
        assert updated is not None
        return updated

    @staticmethod
    def _fetch_locked(conn: sqlite3.Connection, domain_id: str, rollback_id: str) -> RollbackOrder | None:
        row = conn.execute(
            "SELECT * FROM rollback_orders WHERE domain_id = ? AND rollback_id = ?",
            (domain_id, rollback_id),
        ).fetchone()
        return RollbackOrder.from_row(row) if row is not None else None
