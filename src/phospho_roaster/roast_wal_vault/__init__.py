"""SQLite WAL vault with optimistic locking, idempotency, retraction, and rollback."""

from .contracts import (
    BatchCommitReceipt,
    BatchContentConflictError,
    DedupBedSpan,
    DedupCommitBundle,
    DedupPointRecord,
    EpochSnapshot,
    RetractionReceipt,
    RollbackReceipt,
    VaultConflictError,
)
from .service import RoastWalVaultService

__all__ = [
    "BatchCommitReceipt",
    "BatchContentConflictError",
    "DedupBedSpan",
    "DedupCommitBundle",
    "DedupPointRecord",
    "EpochSnapshot",
    "RetractionReceipt",
    "RoastWalVaultService",
    "RollbackReceipt",
    "VaultConflictError",
]
