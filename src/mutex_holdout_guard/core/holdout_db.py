"""SQLite WAL storage, atomic JSON manifest writer, config loader, and errors."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import sqlite3
import tempfile
from pathlib import Path
from typing import Any, Iterator


class HoldoutGuardError(Exception):
    """Base error for mutually-exclusive experiment domain operations."""

    error_code = "HOLDOUT_GUARD_ERROR"

    def __init__(self, message: str, *, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details = details or {}

    def to_payload(self) -> dict[str, Any]:
        return {
            "error_code": self.error_code,
            "message": self.message,
            "details": self.details,
        }


class ConflictRejectedError(HoldoutGuardError):
    """Raised when a bucket claim violates domain mutual exclusion or holdout bounds."""

    error_code = "MUTEX_CONFLICT_REJECTED"


class StaleSnapshotError(HoldoutGuardError):
    """Raised when an optimistic concurrency write targets an outdated snapshot version."""

    error_code = "STALE_SNAPSHOT_VERSION"


class LeakageViolationError(HoldoutGuardError):
    """Raised when post-decision events attempt to leak into holdout cohort assignment."""

    error_code = "TEMPORAL_LEAKAGE_VIOLATION"


class TripwireActiveError(HoldoutGuardError):
    """Raised when an already-tripped experiment requests new slot allocation."""

    error_code = "TRIPWIRE_ACTIVE"


class ConservationError(HoldoutGuardError):
    """Raised when bucket sums violate 10,000-bucket integer conservation."""

    error_code = "BUCKET_CONSERVATION_ERROR"


class RollbackConflictError(HoldoutGuardError):
    """Raised when a rollback order is blocked by a concurrent publish or a later effective decision."""

    error_code = "ROLLBACK_CONFLICT"


class RollbackExpiredError(HoldoutGuardError):
    """Raised when a late rollback order targets a publish superseded by later effective traffic decisions."""

    error_code = "ROLLBACK_EXPIRED"


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS domain_versions (
    domain_id TEXT PRIMARY KEY,
    current_version INTEGER NOT NULL,
    config_hash TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS traffic_snapshots (
    domain_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    config_hash TEXT NOT NULL,
    total_buckets INTEGER NOT NULL,
    holdout_start INTEGER NOT NULL,
    holdout_end INTEGER NOT NULL,
    allocations_json TEXT NOT NULL,
    reserve_ranges_json TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (domain_id, version)
);

CREATE TABLE IF NOT EXISTS stop_loss_orders (
    order_id TEXT PRIMARY KEY,
    domain_id TEXT NOT NULL,
    experiment_id TEXT NOT NULL,
    metric_name TEXT NOT NULL,
    severity TEXT NOT NULL,
    relative_drop REAL NOT NULL,
    z_score REAL NOT NULL,
    reclaimed_buckets INTEGER NOT NULL,
    snapshot_version INTEGER NOT NULL,
    status TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_ledger (
    seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
    domain_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    snapshot_version INTEGER NOT NULL,
    holdout_buckets INTEGER NOT NULL,
    active_buckets INTEGER NOT NULL,
    reserve_buckets INTEGER NOT NULL,
    conserved INTEGER NOT NULL,
    payload_json TEXT NOT NULL,
    prev_hash TEXT NOT NULL,
    entry_hash TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS rollback_orders (
    rollback_id TEXT NOT NULL,
    domain_id TEXT NOT NULL,
    target_version INTEGER NOT NULL,
    base_version INTEGER NOT NULL,
    experiment_ids_json TEXT NOT NULL,
    status TEXT NOT NULL,
    reason TEXT NOT NULL,
    conflict_detail TEXT NOT NULL,
    new_snapshot_version INTEGER,
    reclaimed_buckets INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (domain_id, rollback_id)
);

CREATE INDEX IF NOT EXISTS idx_rollback_orders_domain
ON rollback_orders (domain_id, created_at);
"""


def compute_config_hash(config_payload: dict[str, Any]) -> str:
    """Compute a deterministic SHA-256 hex digest for policy configuration."""
    canonical = json.dumps(config_payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]


def load_domain_config(config_path: str | Path) -> dict[str, Any]:
    """Load and validate domain policy configuration from disk."""
    path = Path(config_path)
    if not path.is_file():
        raise HoldoutGuardError(f"Domain config not found: {path}")
    data = json.loads(path.read_text(encoding="utf-8"))
    if "domains" not in data or not isinstance(data["domains"], dict):
        raise HoldoutGuardError("Invalid domain config: missing 'domains' mapping")
    return data


def atomic_write_json(target_path: str | Path, payload: dict[str, Any]) -> Path:
    """Atomically write JSON manifest using temp file + fsync + os.replace."""
    target = Path(target_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=".manifest_", suffix=".tmp", dir=str(target.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return target


class HoldoutDatabase:
    """SQLite WAL database wrapper supporting safe concurrent transactions."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def _initialize(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(SCHEMA_SQL)
            # Idempotent migration for databases created before the rollback_orders table existed.
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_rollback_orders_domain "
                "ON rollback_orders (domain_id, created_at)"
            )
        finally:
            conn.close()

    def journal_mode(self) -> str:
        conn = self._connect()
        try:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else ""
        finally:
            conn.close()

    @contextlib.contextmanager
    def read_connection(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    @contextlib.contextmanager
    def write_transaction(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            yield conn
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()
