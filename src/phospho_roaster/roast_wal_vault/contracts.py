"""Contracts for SQLite WAL calcination checkpoint ledger and epoch control."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from phospho_roaster.fluidbed_reduce.contracts import MicroUnitAccumulator
from phospho_roaster.kiln_weight_accum.contracts import KilnModelParams


class VaultConflictError(RuntimeError):
    """Raised when optimistic epoch lock or revision token validation fails."""


@dataclass(frozen=True)
class EpochSnapshot:
    """Persisted checkpoint state for a fluidized-bed calcination rule epoch."""

    epoch_id: int
    revision_token: str
    is_active: bool
    committed_batches: int
    active_packet_count: int
    canonical_digest: str
    params: KilnModelParams
    total_accumulator: MicroUnitAccumulator
    created_ts_ms: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_id": self.epoch_id,
            "revision_token": self.revision_token,
            "is_active": self.is_active,
            "committed_batches": self.committed_batches,
            "active_packet_count": self.active_packet_count,
            "canonical_digest": self.canonical_digest,
            "params": self.params.to_dict(),
            "total_accumulator": self.total_accumulator.to_dict(),
            "created_ts_ms": self.created_ts_ms,
        }


@dataclass(frozen=True)
class BatchCommitReceipt:
    """Outcome of committing a batch into the WAL vault under optimistic locking."""

    idempotency_key: str
    epoch_id: int
    revision_token: str
    duplicate: bool
    status: str
    canonical_digest: str
    active_packet_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "idempotency_key": self.idempotency_key,
            "epoch_id": self.epoch_id,
            "revision_token": self.revision_token,
            "duplicate": self.duplicate,
            "status": self.status,
            "canonical_digest": self.canonical_digest,
            "active_packet_count": self.active_packet_count,
        }


@dataclass(frozen=True)
class RetractionReceipt:
    """Outcome of retracting a late or corrupted bed batch from active ledgers."""

    idempotency_key: str
    retracted_bed_ids: tuple[str, ...]
    new_epoch_id: int
    new_revision_token: str
    remaining_packet_count: int
    remaining_accumulator: MicroUnitAccumulator
    canonical_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "idempotency_key": self.idempotency_key,
            "retracted_bed_ids": list(self.retracted_bed_ids),
            "new_epoch_id": self.new_epoch_id,
            "new_revision_token": self.new_revision_token,
            "remaining_packet_count": self.remaining_packet_count,
            "remaining_accumulator": self.remaining_accumulator.to_dict(),
            "canonical_digest": self.canonical_digest,
        }


@dataclass(frozen=True)
class RollbackReceipt:
    """Outcome of rolling back active rule epoch and invalidating newer state."""

    target_epoch_id: int
    new_active_epoch_id: int
    new_revision_token: str
    invalidated_batches: int
    invalidated_quarantine_events: int
    restored_params: KilnModelParams
    restored_accumulator: MicroUnitAccumulator

    def to_dict(self) -> dict[str, Any]:
        return {
            "target_epoch_id": self.target_epoch_id,
            "new_active_epoch_id": self.new_active_epoch_id,
            "new_revision_token": self.new_revision_token,
            "invalidated_batches": self.invalidated_batches,
            "invalidated_quarantine_events": self.invalidated_quarantine_events,
            "restored_params": self.restored_params.to_dict(),
            "restored_accumulator": self.restored_accumulator.to_dict(),
        }
