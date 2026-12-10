"""Contracts for cross-batch measurement-point dedup adjudication and audit slips."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from phospho_roaster.gypsum_feed_win.contracts import FluePacket
from phospho_roaster.roast_wal_vault.contracts import DedupBedSpan, DedupPointRecord

# Dedup enforcement strategies adjudicated per submission.
STRATEGY_BATCH_KEY_ONLY = "BATCH_KEY_ONLY"
STRATEGY_FULL_HISTORY = "FULL_HISTORY"
VALID_STRATEGIES = (STRATEGY_BATCH_KEY_ONLY, STRATEGY_FULL_HISTORY)

# Submission verdicts produced by the preflight classification.
VERDICT_FRESH_COMMIT = "FRESH_COMMIT"
VERDICT_IDEMPOTENT_REPLAY = "IDEMPOTENT_REPLAY"
VERDICT_CONTENT_CONFLICT = "CONTENT_CONFLICT"

# Per-point dispositions assigned during FULL_HISTORY adjudication.
POINT_NOVEL = "NOVEL"
POINT_DUPLICATE_EXACT = "DUPLICATE_EXACT"
POINT_VALUE_CONFLICT = "VALUE_CONFLICT"

AUDIT_SCHEMA_VERSION = "dedup-audit/v1"


@dataclass(frozen=True)
class BatchFingerprint:
    """Arrival-order-invariant content identity of one submitted batch."""

    idempotency_key: str
    content_digest: str
    packet_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "idempotency_key": self.idempotency_key,
            "content_digest": self.content_digest,
            "packet_count": self.packet_count,
        }


@dataclass(frozen=True)
class PointDisposition:
    """Adjudication outcome for one active measurement point."""

    point_key: str
    disposition: str
    point_digest: str
    owner_idempotency_key: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "point_key": self.point_key,
            "disposition": self.disposition,
            "point_digest": self.point_digest,
            "owner_idempotency_key": self.owner_idempotency_key,
        }


@dataclass(frozen=True)
class DedupPlan:
    """Full adjudication plan for a fresh submission prior to reduction."""

    idempotency_key: str
    strategy: str
    strategy_rationale: str
    forced: bool
    overlap_bed_ids: tuple[str, ...]
    fingerprint: BatchFingerprint
    novel_packets: tuple[FluePacket, ...]
    dispositions: tuple[PointDisposition, ...]
    registrations: tuple[DedupPointRecord, ...]
    bed_spans: tuple[DedupBedSpan, ...]
    registry_size_before: int
    registry_over_budget: bool
    lookups_performed: int
    dedup_elapsed_ms: float

    def count_of(self, disposition: str) -> int:
        return sum(1 for d in self.dispositions if d.disposition == disposition)


@dataclass(frozen=True)
class DedupAuditReport:
    """核查单: verification slip emitted for every adjudicated submission."""

    audit_schema: str
    idempotency_key: str
    verdict: str
    strategy: str
    strategy_rationale: str
    forced: bool
    overlap_bed_ids: tuple[str, ...]
    input_packet_count: int
    active_packet_count: int
    novel_point_count: int
    duplicate_point_count: int
    value_conflict_point_count: int
    lookups_performed: int
    registry_size_before: int
    registry_size_after: int
    registry_over_budget: bool
    dedup_elapsed_ms: float
    content_digest: str
    novel_set_digest: str
    duplicate_point_keys: tuple[str, ...] = ()
    value_conflict_points: tuple[dict[str, str], ...] = ()
    outcome_snapshot: dict[str, Any] = field(default_factory=dict)
    created_ts_ms: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "audit_schema": self.audit_schema,
            "idempotency_key": self.idempotency_key,
            "verdict": self.verdict,
            "strategy": self.strategy,
            "strategy_rationale": self.strategy_rationale,
            "forced": self.forced,
            "overlap_bed_ids": list(self.overlap_bed_ids),
            "input_packet_count": self.input_packet_count,
            "active_packet_count": self.active_packet_count,
            "novel_point_count": self.novel_point_count,
            "duplicate_point_count": self.duplicate_point_count,
            "value_conflict_point_count": self.value_conflict_point_count,
            "lookups_performed": self.lookups_performed,
            "registry_size_before": self.registry_size_before,
            "registry_size_after": self.registry_size_after,
            "registry_over_budget": self.registry_over_budget,
            "dedup_elapsed_ms": round(self.dedup_elapsed_ms, 3),
            "content_digest": self.content_digest,
            "novel_set_digest": self.novel_set_digest,
            "duplicate_point_keys": list(self.duplicate_point_keys),
            "value_conflict_points": [dict(item) for item in self.value_conflict_points],
            "outcome_snapshot": self.outcome_snapshot,
            "created_ts_ms": self.created_ts_ms,
        }
