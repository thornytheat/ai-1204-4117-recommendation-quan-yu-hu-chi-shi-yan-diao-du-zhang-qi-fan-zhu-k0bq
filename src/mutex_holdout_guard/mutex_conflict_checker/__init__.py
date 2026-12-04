"""Mutually-exclusive domain conflict detection and priority arbitration module."""

from .contracts import (
    ArbitrationDecision,
    ConflictRecord,
    ConflictScanReport,
    DomainClaim,
)
from .service import MutexConflictCheckerService

__all__ = [
    "ArbitrationDecision",
    "ConflictRecord",
    "ConflictScanReport",
    "DomainClaim",
    "MutexConflictCheckerService",
]
