"""Selective publish rollback and recovery module (M8).

Withdraws erroneously published experiments from a global mutex traffic-splitting entry
while retaining healthy sibling experiments, honoring later effective stop-loss
decisions, idempotent rollback ids, and concurrent-publish conflict arbitration.
"""

from .contracts import (
    ROLLBACK_STATUS_CONFLICT,
    ROLLBACK_STATUS_EXECUTED,
    ROLLBACK_STATUS_NOT_FOUND,
    ROLLBACK_STATUS_PENDING,
    ROLLBACK_STATUS_SUPERSEDED,
    TERMINAL_STATUSES,
    RollbackExecutionReport,
    RollbackOrder,
    RollbackRequest,
)
from .recovery_planner import RollbackPlan, build_selective_rollback_plan
from .rollback_registry import RollbackRegistry
from .service import RollbackRecoveryService

__all__ = [
    "ROLLBACK_STATUS_CONFLICT",
    "ROLLBACK_STATUS_EXECUTED",
    "ROLLBACK_STATUS_NOT_FOUND",
    "ROLLBACK_STATUS_PENDING",
    "ROLLBACK_STATUS_SUPERSEDED",
    "TERMINAL_STATUSES",
    "RollbackExecutionReport",
    "RollbackOrder",
    "RollbackPlan",
    "RollbackRecoveryService",
    "RollbackRegistry",
    "RollbackRequest",
    "build_selective_rollback_plan",
]
