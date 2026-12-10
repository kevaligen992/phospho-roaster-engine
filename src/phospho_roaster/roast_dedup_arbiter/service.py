"""Cross-batch measurement-point dedup adjudicator with audit-slip emission.

Two enforcement strategies are adjudicated per submission:

- ``BATCH_KEY_ONLY`` (仅核批次号): only the idempotency key is consulted; the
  point-level history lookup is skipped. This is *exact* — not approximate —
  whenever no committed bed span can intersect the incoming points, because a
  canonical point key collision requires a shared ``observed_ts_ms``.
- ``FULL_HISTORY`` (全历史测点防重): every active point is checked against the
  durable point registry; exact duplicates are dropped (no double counting
  across overlapping windows) and value conflicts are flagged with
  first-committed-wins semantics.

The adjudicator always registers the novel points and their per-bed timestamp
spans, so later overlapping submissions can be checked thoroughly regardless of
which strategy the earlier batch used.
"""

from __future__ import annotations

import hashlib
import json
import time
from typing import Any, Sequence

from phospho_roaster.gypsum_feed_win.contracts import FluePacket
from phospho_roaster.roast_wal_vault.contracts import (
    BatchCommitReceipt,
    DedupBedSpan,
    DedupPointRecord,
)
from phospho_roaster.roast_wal_vault.service import RoastWalVaultService

from .contracts import (
    AUDIT_SCHEMA_VERSION,
    POINT_DUPLICATE_EXACT,
    POINT_NOVEL,
    POINT_VALUE_CONFLICT,
    STRATEGY_BATCH_KEY_ONLY,
    STRATEGY_FULL_HISTORY,
    VALID_STRATEGIES,
    VERDICT_CONTENT_CONFLICT,
    VERDICT_FRESH_COMMIT,
    VERDICT_IDEMPOTENT_REPLAY,
    BatchFingerprint,
    DedupAuditReport,
    DedupPlan,
    PointDisposition,
)

_DIGEST_HEX_LEN = 24


def _sha24(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()[:_DIGEST_HEX_LEN]


class RoastDedupArbiterService:
    """Adjudicates batch-key-only vs full-history dedup and emits 核查单."""

    def __init__(
        self,
        vault: RoastWalVaultService,
        *,
        registry_point_budget: int = 2_000_000,
        max_report_keys: int = 64,
        forced_strategy: str | None = None,
    ) -> None:
        if forced_strategy is not None and forced_strategy not in VALID_STRATEGIES:
            raise ValueError(f"unknown dedup strategy: {forced_strategy}")
        self._vault = vault
        self._registry_point_budget = max(1_000, int(registry_point_budget))
        self._max_report_keys = max(8, int(max_report_keys))
        self._forced_strategy = forced_strategy

    @property
    def registry_point_budget(self) -> int:
        return self._registry_point_budget

    # ------------------------------------------------------------------
    # Fingerprinting
    # ------------------------------------------------------------------

    @staticmethod
    def point_key_of(pkt: FluePacket) -> str:
        bed, slot, ts_ms, seq = pkt.canonical_key()
        return f"{bed}|{slot}|{ts_ms}|{seq}"

    @staticmethod
    def packet_content_hash(pkt: FluePacket) -> str:
        raw = json.dumps(pkt.to_dict(), sort_keys=True, separators=(",", ":")).encode("utf-8")
        return _sha24(raw)

    def compute_fingerprint(
        self, idempotency_key: str, packets: Sequence[FluePacket]
    ) -> BatchFingerprint:
        """Order-invariant digest over the full raw submission content."""
        key = str(idempotency_key).strip()
        hashes = sorted(self.packet_content_hash(pkt) for pkt in packets)
        raw = json.dumps(
            {"key": key, "count": len(packets), "hashes": hashes},
            sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")
        return BatchFingerprint(key, _sha24(raw), len(packets))

    # ------------------------------------------------------------------
    # Preflight classification (replay / conflict / fresh)
    # ------------------------------------------------------------------

    def classify_submission(self, idempotency_key: str, content_digest: str) -> str:
        stored = self._vault.get_batch_content_digest(idempotency_key)
        if stored is None:
            return VERDICT_FRESH_COMMIT
        if not stored:
            # Legacy row committed before content fingerprinting existed:
            # preserve historical blind idempotency semantics for it.
            return VERDICT_IDEMPOTENT_REPLAY
        if stored == str(content_digest):
            return VERDICT_IDEMPOTENT_REPLAY
        return VERDICT_CONTENT_CONFLICT

    def build_conflict_detail(
        self,
        idempotency_key: str,
        fingerprint: BatchFingerprint,
        active_packets: Sequence[FluePacket],
    ) -> dict[str, Any]:
        """Accurate measurement-point diff against the stored batch's registry set."""
        key = str(idempotency_key).strip()
        stored_points = self._vault.get_batch_point_digests(key)
        incoming = {self.point_key_of(pkt): self.packet_content_hash(pkt) for pkt in active_packets}

        added = sorted(pk for pk in incoming if pk not in stored_points)
        removed = sorted(pk for pk in stored_points if pk not in incoming)
        modified = sorted(
            pk for pk in incoming if pk in stored_points and incoming[pk] != stored_points[pk]
        )
        cap = self._max_report_keys
        return {
            "idempotency_key": key,
            "stored_content_digest": self._vault.get_batch_content_digest(key) or "",
            "incoming_content_digest": fingerprint.content_digest,
            "added_count": len(added),
            "removed_count": len(removed),
            "modified_count": len(modified),
            "added_points": added[:cap],
            "removed_points": removed[:cap],
            "modified_points": modified[:cap],
            "truncated": max(len(added), len(removed), len(modified)) > cap,
            "hint": (
                "retract the stored batch first, then resubmit the corrected "
                "readings under a new idempotency key"
            ),
        }

    # ------------------------------------------------------------------
    # Strategy adjudication and plan building
    # ------------------------------------------------------------------

    def build_plan(
        self,
        idempotency_key: str,
        fingerprint: BatchFingerprint,
        active_packets: Sequence[FluePacket],
        *,
        forced_strategy: str | None = None,
    ) -> DedupPlan:
        t0 = time.perf_counter()
        key = str(idempotency_key).strip()
        active = list(active_packets)
        point_hashes = {self.point_key_of(pkt): self.packet_content_hash(pkt) for pkt in active}
        incoming_spans = self._spans_of(active)

        forced = forced_strategy or self._forced_strategy
        if forced is not None and forced not in VALID_STRATEGIES:
            raise ValueError(f"unknown dedup strategy: {forced}")

        overlap_beds: tuple[str, ...] = ()
        if not active:
            strategy = STRATEGY_BATCH_KEY_ONLY
            rationale = "empty_active_set_no_points_to_check"
            is_forced = False
        elif forced is not None:
            strategy = forced
            overlap_beds = self._vault.find_span_overlap(incoming_spans, exclude_key=key)
            rationale = "operator_forced_override"
            is_forced = True
        else:
            overlap_beds = self._vault.find_span_overlap(incoming_spans, exclude_key=key)
            if overlap_beds:
                strategy = STRATEGY_FULL_HISTORY
                rationale = "window_overlap_detected:" + ",".join(overlap_beds)
            else:
                strategy = STRATEGY_BATCH_KEY_ONLY
                rationale = "no_window_overlap_exact_fast_path"
            is_forced = False

        registry_before = self._vault.count_dedup_points()
        over_budget = registry_before > self._registry_point_budget

        dispositions: list[PointDisposition] = []
        novel_packets: list[FluePacket] = []
        registrations: list[DedupPointRecord] = []
        lookups = 0

        if strategy == STRATEGY_FULL_HISTORY and active:
            existing = self._vault.lookup_points(point_hashes.keys())
            lookups = len(point_hashes)
            for pkt in active:
                pk = self.point_key_of(pkt)
                digest = point_hashes[pk]
                found = existing.get(pk)
                if found is None:
                    dispositions.append(PointDisposition(pk, POINT_NOVEL, digest, ""))
                    novel_packets.append(pkt)
                    registrations.append(DedupPointRecord(pk, digest))
                elif found[0] == digest:
                    dispositions.append(PointDisposition(pk, POINT_DUPLICATE_EXACT, digest, found[1]))
                else:
                    # First-committed-wins: the stored reading stays authoritative;
                    # the changed value is reported as a point-level conflict.
                    dispositions.append(PointDisposition(pk, POINT_VALUE_CONFLICT, digest, found[1]))
        else:
            novel_packets = active
            registrations = [DedupPointRecord(pk, point_hashes[pk]) for pk in point_hashes]
            dispositions = [
                PointDisposition(pk, POINT_NOVEL, point_hashes[pk], "") for pk in point_hashes
            ]

        novel_spans = tuple(
            DedupBedSpan(bed_id, low, high)
            for bed_id, (low, high) in sorted(self._spans_of(novel_packets).items())
        )
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return DedupPlan(
            idempotency_key=key,
            strategy=strategy,
            strategy_rationale=rationale,
            forced=is_forced,
            overlap_bed_ids=overlap_beds,
            fingerprint=fingerprint,
            novel_packets=tuple(novel_packets),
            dispositions=tuple(dispositions),
            registrations=tuple(registrations),
            bed_spans=novel_spans,
            registry_size_before=registry_before,
            registry_over_budget=over_budget,
            lookups_performed=lookups,
            dedup_elapsed_ms=elapsed_ms,
        )

    # ------------------------------------------------------------------
    # Audit slip (核查单) builders
    # ------------------------------------------------------------------

    def build_commit_audit(
        self,
        plan: DedupPlan,
        active_packet_count: int,
        outcome_snapshot: dict[str, Any] | None = None,
    ) -> DedupAuditReport:
        duplicates = tuple(
            d.point_key for d in plan.dispositions if d.disposition == POINT_DUPLICATE_EXACT
        )
        conflicts = tuple(
            {
                "point_key": d.point_key,
                "owner_idempotency_key": d.owner_idempotency_key,
                "incoming_digest": d.point_digest,
            }
            for d in plan.dispositions
            if d.disposition == POINT_VALUE_CONFLICT
        )
        cap = self._max_report_keys
        return DedupAuditReport(
            audit_schema=AUDIT_SCHEMA_VERSION,
            idempotency_key=plan.idempotency_key,
            verdict=VERDICT_FRESH_COMMIT,
            strategy=plan.strategy,
            strategy_rationale=plan.strategy_rationale,
            forced=plan.forced,
            overlap_bed_ids=plan.overlap_bed_ids,
            input_packet_count=plan.fingerprint.packet_count,
            active_packet_count=active_packet_count,
            novel_point_count=len(plan.registrations),
            duplicate_point_count=len(duplicates),
            value_conflict_point_count=len(conflicts),
            lookups_performed=plan.lookups_performed,
            registry_size_before=plan.registry_size_before,
            registry_size_after=plan.registry_size_before + len(plan.registrations),
            registry_over_budget=plan.registry_over_budget,
            dedup_elapsed_ms=plan.dedup_elapsed_ms,
            content_digest=plan.fingerprint.content_digest,
            novel_set_digest=self._novel_set_digest(plan.registrations),
            duplicate_point_keys=duplicates[:cap],
            value_conflict_points=conflicts[:cap],
            outcome_snapshot=dict(outcome_snapshot or {}),
            created_ts_ms=int(time.time() * 1000),
        )

    def build_replay_audit(
        self,
        idempotency_key: str,
        fingerprint: BatchFingerprint,
        receipt: BatchCommitReceipt,
    ) -> DedupAuditReport:
        registry_size = self._vault.count_dedup_points()
        return DedupAuditReport(
            audit_schema=AUDIT_SCHEMA_VERSION,
            idempotency_key=str(idempotency_key).strip(),
            verdict=VERDICT_IDEMPOTENT_REPLAY,
            strategy=STRATEGY_BATCH_KEY_ONLY,
            strategy_rationale="idempotent_replay_original_receipt_returned_no_state_change",
            forced=False,
            overlap_bed_ids=(),
            input_packet_count=fingerprint.packet_count,
            active_packet_count=receipt.active_packet_count,
            novel_point_count=0,
            duplicate_point_count=receipt.active_packet_count,
            value_conflict_point_count=0,
            lookups_performed=0,
            registry_size_before=registry_size,
            registry_size_after=registry_size,
            registry_over_budget=registry_size > self._registry_point_budget,
            dedup_elapsed_ms=0.0,
            content_digest=fingerprint.content_digest,
            novel_set_digest=self._novel_set_digest(()),
            duplicate_point_keys=(),
            value_conflict_points=(),
            outcome_snapshot={},
            created_ts_ms=int(time.time() * 1000),
        )

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _spans_of(packets: Sequence[FluePacket]) -> dict[str, tuple[int, int]]:
        spans: dict[str, list[int]] = {}
        for pkt in packets:
            entry = spans.setdefault(pkt.bed_id, [pkt.observed_ts_ms, pkt.observed_ts_ms])
            entry[0] = min(entry[0], pkt.observed_ts_ms)
            entry[1] = max(entry[1], pkt.observed_ts_ms)
        return {bed_id: (lo, hi) for bed_id, (lo, hi) in spans.items()}

    @staticmethod
    def _novel_set_digest(registrations: Sequence[DedupPointRecord]) -> str:
        items = sorted(f"{rec.point_key}:{rec.point_digest}" for rec in registrations)
        raw = json.dumps(items, separators=(",", ":")).encode("utf-8")
        return _sha24(raw)
