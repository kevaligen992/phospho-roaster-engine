"""End-to-end calcination micro-batch orchestration across all eight subpackages."""

from __future__ import annotations

from dataclasses import dataclass
import threading
from typing import Any, Sequence

from phospho_roaster.flue_outlier_fence import (
    FlueOutlierFenceService,
    OutlierFencePolicy,
)
from phospho_roaster.fluidbed_reduce import FluidbedReduceService
from phospho_roaster.gypsum_feed_win import (
    FeedWindowPolicy,
    FluePacket,
    GypsumFeedWindowService,
)
from phospho_roaster.kiln_weight_accum import (
    KilnWeightAccumService,
    OptimizerConfig,
)
from phospho_roaster.roast_dedup_arbiter import (
    VERDICT_CONTENT_CONFLICT,
    VERDICT_IDEMPOTENT_REPLAY,
    RoastDedupArbiterService,
)
from phospho_roaster.roast_wal_vault import (
    BatchContentConflictError,
    DedupCommitBundle,
    RoastWalVaultService,
)
from phospho_roaster.sulfur_scale_align import SulfurScaleAlignService


@dataclass(frozen=True)
class PipelineBatchOutcome:
    """Structured summary produced for each submitted fluidized-bed batch."""

    idempotency_key: str
    duplicate: bool
    epoch_id: int
    revision_token: str
    total_input_packets: int
    active_packet_count: int
    rejected_packet_count: int
    quarantined_beds: tuple[str, ...]
    mean_conversion_ratio: float
    mean_so2_kpa: float
    mean_bed_temp_c: float
    canonical_digest: str
    optimizer_accepted: bool
    optimizer_was_clipped: bool
    scaling_summary: dict[str, Any]
    fence_summary: dict[str, Any]
    params: dict[str, Any]
    dedup_strategy: str
    dedup_audit: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "idempotency_key": self.idempotency_key,
            "duplicate": self.duplicate,
            "epoch_id": self.epoch_id,
            "revision_token": self.revision_token,
            "total_input_packets": self.total_input_packets,
            "active_packet_count": self.active_packet_count,
            "rejected_packet_count": self.rejected_packet_count,
            "quarantined_beds": list(self.quarantined_beds),
            "mean_conversion_ratio": round(self.mean_conversion_ratio, 9),
            "mean_so2_kpa": round(self.mean_so2_kpa, 9),
            "mean_bed_temp_c": round(self.mean_bed_temp_c, 9),
            "canonical_digest": self.canonical_digest,
            "optimizer_accepted": self.optimizer_accepted,
            "optimizer_was_clipped": self.optimizer_was_clipped,
            "scaling_summary": self.scaling_summary,
            "fence_summary": self.fence_summary,
            "params": self.params,
            "dedup_strategy": self.dedup_strategy,
            "dedup_audit": self.dedup_audit,
        }


class PhosphoRoasterPipeline:
    """Coordinates intake, dedup adjudication, scaling, fencing, reduction, optimization, and WAL storage."""

    def __init__(
        self,
        db_path: str = ":memory:",
        optimizer_config: OptimizerConfig | None = None,
        forced_dedup_strategy: str | None = None,
        dedup_registry_budget: int = 2_000_000,
    ) -> None:
        self._intake = GypsumFeedWindowService()
        self._scaler = SulfurScaleAlignService()
        self._reducer = FluidbedReduceService()
        self._optimizer = KilnWeightAccumService(optimizer_config)
        self._vault = RoastWalVaultService(db_path=db_path)
        self._dedup = RoastDedupArbiterService(
            self._vault,
            registry_point_budget=dedup_registry_budget,
            forced_strategy=forced_dedup_strategy,
        )
        active = self._vault.get_active_epoch()
        self._fence = FlueOutlierFenceService(
            active_epoch=active.epoch_id,
            active_revision=active.revision_token,
        )
        # Serializes classify -> plan -> commit so the dedup registry check and
        # its atomic update can never interleave across threads.
        self._submit_lock = threading.Lock()

    def close(self) -> None:
        self._vault.close()

    @property
    def dedup_arbiter(self) -> RoastDedupArbiterService:
        return self._dedup

    def get_active_epoch(self) -> dict[str, Any]:
        return self._vault.get_active_epoch().to_dict()

    def list_epochs(self) -> list[dict[str, Any]]:
        return [ep.to_dict() for ep in self._vault.list_epochs()]

    def list_quarantine_events(self, active_only: bool = True) -> list[dict[str, Any]]:
        return self._vault.list_quarantine_events(active_only=active_only)

    def list_dedup_audits(self, limit: int = 50) -> list[dict[str, Any]]:
        return self._vault.list_dedup_audits(limit=limit)

    def get_dedup_registry_stats(self) -> dict[str, Any]:
        return {
            "registered_points": self._vault.count_dedup_points(),
            "registry_point_budget": self._dedup.registry_point_budget,
        }

    def submit_batch(
        self,
        idempotency_key: str,
        raw_packets: Sequence[dict[str, Any] | FluePacket],
        window_cutoff_ms: int,
        lookback_ms: int = 3_600_000,
        expected_epoch: int | None = None,
        expected_revision: str | None = None,
        forced_dedup_strategy: str | None = None,
    ) -> PipelineBatchOutcome:
        key = str(idempotency_key).strip()
        if not key:
            raise ValueError("idempotency_key must be non-empty")
        packets = [
            pkt if isinstance(pkt, FluePacket) else FluePacket.from_dict(pkt)
            for pkt in raw_packets
        ]
        with self._submit_lock:
            fingerprint = self._dedup.compute_fingerprint(key, packets)
            verdict = self._dedup.classify_submission(key, fingerprint.content_digest)
            if verdict == VERDICT_IDEMPOTENT_REPLAY:
                return self._build_replay_outcome(key, fingerprint)

            active_epoch = self._vault.get_active_epoch()
            self._fence.sync_revision(active_epoch.epoch_id, active_epoch.revision_token)

            target_epoch = active_epoch.epoch_id if expected_epoch is None else int(expected_epoch)
            target_rev = (
                active_epoch.revision_token
                if expected_revision is None
                else str(expected_revision)
            )

            policy = FeedWindowPolicy(
                window_cutoff_ms=int(window_cutoff_ms),
                lookback_ms=int(lookback_ms),
            )
            sanitized = self._intake.ingest_packets(packets, policy)

            if verdict == VERDICT_CONTENT_CONFLICT:
                detail = self._dedup.build_conflict_detail(
                    key, fingerprint, sanitized.active_packets
                )
                raise BatchContentConflictError(
                    f"batch content conflict for idempotency key '{key}': "
                    "identical batch number carries different flue readings",
                    detail,
                )

            plan = self._dedup.build_plan(
                key,
                fingerprint,
                sanitized.active_packets,
                forced_strategy=forced_dedup_strategy,
            )
            novel_packets = plan.novel_packets

            scaling = self._scaler.align_packets(novel_packets)
            prelim_reduction = self._reducer.reduce_packets(novel_packets)
            fence_policy = OutlierFencePolicy(
                rule_epoch=active_epoch.epoch_id,
                revision_token=active_epoch.revision_token,
            )
            fence_report = self._fence.evaluate_reduction(prelim_reduction, fence_policy)
            aligned_reduction = self._reducer.reduce_packets(
                novel_packets,
                bed_attenuations=fence_report.attenuation_map,
            )

            grad_buf = self._optimizer.accumulate_from_reduction(
                self._optimizer.empty_buffer(active_epoch.params),
                active_epoch.params,
                aligned_reduction,
            )
            step_receipt = self._optimizer.apply_accumulated_step(active_epoch.params, grad_buf)

            audit = self._dedup.build_commit_audit(
                plan,
                active_packet_count=aligned_reduction.total_accumulator.active_count,
                outcome_snapshot={
                    "active_packet_count": aligned_reduction.total_accumulator.active_count,
                    "rejected_packet_count": len(sanitized.rejected_records),
                    "quarantined_beds": list(fence_report.quarantined_beds),
                    "mean_conversion_ratio": aligned_reduction.mean_conversion_ratio,
                    "mean_so2_kpa": aligned_reduction.mean_so2_kpa,
                    "mean_bed_temp_c": aligned_reduction.mean_bed_temp_c,
                    "optimizer_accepted": step_receipt.accepted,
                    "optimizer_was_clipped": step_receipt.was_clipped,
                },
            )
            commit_receipt = self._vault.commit_batch(
                idempotency_key=key,
                expected_epoch=target_epoch,
                expected_revision=target_rev,
                reduction=aligned_reduction,
                updated_params=step_receipt.updated_params,
                fence_decisions=fence_report.decisions.values(),
                dedup=DedupCommitBundle(
                    content_digest=fingerprint.content_digest,
                    points=plan.registrations,
                    bed_spans=plan.bed_spans,
                    audit_report=audit.to_dict(),
                ),
            )

            latest = self._vault.get_active_epoch()
            self._fence.sync_revision(latest.epoch_id, latest.revision_token)

            return PipelineBatchOutcome(
                idempotency_key=commit_receipt.idempotency_key,
                duplicate=commit_receipt.duplicate,
                epoch_id=commit_receipt.epoch_id,
                revision_token=commit_receipt.revision_token,
                total_input_packets=sanitized.total_input,
                active_packet_count=aligned_reduction.total_accumulator.active_count,
                rejected_packet_count=len(sanitized.rejected_records),
                quarantined_beds=fence_report.quarantined_beds,
                mean_conversion_ratio=aligned_reduction.mean_conversion_ratio,
                mean_so2_kpa=aligned_reduction.mean_so2_kpa,
                mean_bed_temp_c=aligned_reduction.mean_bed_temp_c,
                canonical_digest=commit_receipt.canonical_digest,
                optimizer_accepted=step_receipt.accepted,
                optimizer_was_clipped=step_receipt.was_clipped,
                scaling_summary=scaling.to_dict(),
                fence_summary=fence_report.to_dict(),
                params=latest.params.to_dict(),
                dedup_strategy=plan.strategy,
                dedup_audit=audit.to_dict(),
            )

    def _build_replay_outcome(
        self, key: str, fingerprint: Any
    ) -> PipelineBatchOutcome:
        receipt = self._vault.fetch_batch_receipt(key)
        if receipt is None:  # defensive: classify said the row exists
            raise BatchContentConflictError(
                f"batch '{key}' vanished during idempotent replay",
                {"idempotency_key": key, "source": "replay_race"},
            )
        stored_audit = self._vault.get_latest_dedup_audit(key) or {}
        snapshot = dict(stored_audit.get("outcome_snapshot", {}))
        audit = self._dedup.build_replay_audit(key, fingerprint, receipt)
        latest = self._vault.get_active_epoch()
        return PipelineBatchOutcome(
            idempotency_key=receipt.idempotency_key,
            duplicate=True,
            epoch_id=receipt.epoch_id,
            revision_token=receipt.revision_token,
            total_input_packets=fingerprint.packet_count,
            active_packet_count=int(snapshot.get("active_packet_count", receipt.active_packet_count)),
            rejected_packet_count=int(snapshot.get("rejected_packet_count", 0)),
            quarantined_beds=tuple(snapshot.get("quarantined_beds", ())),
            mean_conversion_ratio=float(snapshot.get("mean_conversion_ratio", 0.0)),
            mean_so2_kpa=float(snapshot.get("mean_so2_kpa", 0.0)),
            mean_bed_temp_c=float(snapshot.get("mean_bed_temp_c", 0.0)),
            canonical_digest=receipt.canonical_digest,
            optimizer_accepted=bool(snapshot.get("optimizer_accepted", False)),
            optimizer_was_clipped=bool(snapshot.get("optimizer_was_clipped", False)),
            scaling_summary={},
            fence_summary={},
            params=latest.params.to_dict(),
            dedup_strategy=audit.strategy,
            dedup_audit=audit.to_dict(),
        )

    def retract_batch(
        self,
        idempotency_key: str,
        expected_epoch: int | None = None,
        expected_revision: str | None = None,
    ) -> dict[str, Any]:
        with self._submit_lock:
            active = self._vault.get_active_epoch()
            receipt = self._vault.retract_batch(
                idempotency_key=idempotency_key,
                expected_epoch=active.epoch_id if expected_epoch is None else int(expected_epoch),
                expected_revision=(
                    active.revision_token if expected_revision is None else str(expected_revision)
                ),
            )
            self._fence.sync_revision(receipt.new_epoch_id, receipt.new_revision_token)
            return receipt.to_dict()

    def rollback_to_epoch(self, target_epoch_id: int) -> dict[str, Any]:
        with self._submit_lock:
            receipt = self._vault.rollback_to_epoch(target_epoch_id=int(target_epoch_id))
            self._fence.sync_revision(receipt.new_active_epoch_id, receipt.new_revision_token)
            return receipt.to_dict()
