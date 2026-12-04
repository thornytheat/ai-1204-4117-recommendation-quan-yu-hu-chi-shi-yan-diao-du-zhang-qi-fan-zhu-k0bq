"""Service facade for SQLite WAL audit ledger recording and cross-module reconciliation."""

from __future__ import annotations

import json
import time
from typing import Any

from mutex_holdout_guard.breach_tripwire.contracts import StopLossOrder
from mutex_holdout_guard.core.holdout_db import HoldoutDatabase, HoldoutGuardError
from mutex_holdout_guard.longterm_holdout_pool.contracts import HoldoutPolicy
from mutex_holdout_guard.traffic_snapshot_store.contracts import TrafficSnapshot
from mutex_holdout_guard.traffic_snapshot_store.service import TrafficSnapshotStoreService

from .conservation_reconciler import (
    GENESIS_HASH,
    compute_ledger_hash,
    reconcile_bucket_conservation,
    reconcile_holdout_and_tripwires,
    verify_ledger_chain,
)
from .contracts import AuditLedgerEntry, DomainAuditReport


class HoldoutAuditReportService:
    """Maintains hash-chained SQLite WAL audit ledger and reconciles domain invariants."""

    def __init__(
        self,
        db: HoldoutDatabase,
        snapshot_store: TrafficSnapshotStoreService,
    ) -> None:
        self.db = db
        self.snapshot_store = snapshot_store

    def record_event(
        self,
        snapshot: TrafficSnapshot,
        event_type: str,
        *,
        payload: dict[str, Any] | None = None,
        timestamp: int | None = None,
    ) -> AuditLedgerEntry:
        """Append a hash-chained audit record into SQLite WAL for a traffic snapshot event."""
        ts = int(time.time()) if timestamp is None else int(timestamp)
        event_payload = payload or {}
        plan = snapshot.plan
        holdout_b = plan.holdout_range.width
        active_b = plan.active_buckets
        reserve_b = plan.reserve_buckets
        conserved = plan.conserved

        with self.db.write_transaction() as conn:
            prev_row = conn.execute(
                "SELECT entry_hash FROM audit_ledger WHERE domain_id = ? ORDER BY seq_id DESC LIMIT 1",
                (snapshot.domain_id,),
            ).fetchone()
            prev_hash = str(prev_row["entry_hash"]) if prev_row is not None else GENESIS_HASH
            entry_hash = compute_ledger_hash(
                domain_id=snapshot.domain_id,
                event_type=event_type,
                snapshot_version=snapshot.version,
                holdout_buckets=holdout_b,
                active_buckets=active_b,
                reserve_buckets=reserve_b,
                conserved=conserved,
                payload=event_payload,
                prev_hash=prev_hash,
                created_at=ts,
            )
            cursor = conn.execute(
                "INSERT INTO audit_ledger "
                "(domain_id, event_type, snapshot_version, holdout_buckets, active_buckets, "
                "reserve_buckets, conserved, payload_json, prev_hash, entry_hash, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    snapshot.domain_id,
                    event_type,
                    snapshot.version,
                    holdout_b,
                    active_b,
                    reserve_b,
                    1 if conserved else 0,
                    json.dumps(event_payload, sort_keys=True),
                    prev_hash,
                    entry_hash,
                    ts,
                ),
            )
            seq_id = int(cursor.lastrowid)

        return AuditLedgerEntry(
            seq_id=seq_id,
            domain_id=snapshot.domain_id,
            event_type=event_type,
            snapshot_version=snapshot.version,
            holdout_buckets=holdout_b,
            active_buckets=active_b,
            reserve_buckets=reserve_b,
            conserved=conserved,
            payload=event_payload,
            prev_hash=prev_hash,
            entry_hash=entry_hash,
            created_at=ts,
        )

    def list_ledger_entries(self, domain_id: str) -> list[AuditLedgerEntry]:
        """Fetch all audit ledger entries for a domain in ascending sequence order."""
        with self.db.read_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM audit_ledger WHERE domain_id = ? ORDER BY seq_id ASC",
                (domain_id,),
            ).fetchall()
        return [AuditLedgerEntry.from_row(row) for row in rows]

    def _fetch_stop_loss_orders(self, domain_id: str) -> list[StopLossOrder]:
        with self.db.read_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM stop_loss_orders WHERE domain_id = ? ORDER BY created_at ASC",
                (domain_id,),
            ).fetchall()
        return [StopLossOrder.from_row(row) for row in rows]

    def generate_audit_report(
        self,
        domain_id: str,
        *,
        expected_holdout_policy: HoldoutPolicy | None = None,
    ) -> DomainAuditReport:
        """Reconcile latest snapshot conservation, holdout history, stop-loss orders, and ledger."""
        history = self.snapshot_store.list_history(domain_id, limit=100)
        if not history:
            raise HoldoutGuardError(f"Cannot audit domain {domain_id}: no snapshots recorded")

        latest = history[0]
        conservation = reconcile_bucket_conservation(latest)
        orders = self._fetch_stop_loss_orders(domain_id)
        holdout_check = reconcile_holdout_and_tripwires(
            domain_id=domain_id,
            history=history,
            stop_loss_orders=orders,
            expected_holdout_policy=expected_holdout_policy,
        )
        entries = self.list_ledger_entries(domain_id)
        chain_valid = verify_ledger_chain(entries)
        overall = conservation.passed and holdout_check.passed and chain_valid

        return DomainAuditReport(
            domain_id=domain_id,
            latest_version=latest.version,
            conservation=conservation,
            holdout_integrity=holdout_check,
            ledger_chain_valid=chain_valid,
            ledger_entries_count=len(entries),
            stop_loss_orders_count=len(orders),
            overall_passed=overall,
        )
