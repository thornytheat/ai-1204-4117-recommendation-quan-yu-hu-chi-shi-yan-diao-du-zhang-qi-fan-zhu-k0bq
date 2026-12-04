"""Mutually-exclusive 10,000-bucket traffic slot allocator module."""

from .contracts import (
    BucketRange,
    DomainAllocationPlan,
    ExperimentSlotRequest,
    ReclaimResult,
    SlotAllocation,
)
from .service import DomainSlotAllocatorService

__all__ = [
    "BucketRange",
    "DomainAllocationPlan",
    "DomainSlotAllocatorService",
    "ExperimentSlotRequest",
    "ReclaimResult",
    "SlotAllocation",
]
