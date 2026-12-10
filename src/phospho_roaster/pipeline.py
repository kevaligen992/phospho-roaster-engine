"""End-to-end calcination micro-batch orchestration across all seven subpackages."""

from __future__ import annotations

from dataclasses import dataclass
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
from phospho_roaster.roast_equiv_probe import RoastEquivProbeService
from phospho_roaster.roast_wal_vault import RoastWalVaultService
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
        }


class PhosphoRoasterPipeline:
    """Coordinates intake, scaling, outlier fencing, reduction, optimization, and WAL storage."""

    def __init__(
        self,
        db_path: str = ":memory:",
        optimizer_config: OptimizerConfig | None = None,
    ) -> None:
        self._intake = GypsumFeedWindowService()
        self._scaler = SulfurScaleAlignService()
        self._reducer = FluidbedReduceService()
        self._optimizer = KilnWeightAccumService(optimizer_config)
        self._vault = RoastWalVaultService(db_path=db_path)
        active = self._vault.get_active_epoch()
        self._fence = FlueOutlierFenceService(
            active_epoch=active.epoch_id,
            active_revision=active.revision_token,
        )
        self._probe = RoastEquivProbeService()

    def close(self) -> None:
        self._vault.close()

    @property
    def probe(self) -> RoastEquivProbeService:
        return self._probe

    def get_active_epoch(self) -> dict[str, Any]:
        return self._vault.get_active_epoch().to_dict()

    def list_epochs(self) -> list[dict[str, Any]]:
        return [ep.to_dict() for ep in self._vault.list_epochs()]

    def list_quarantine_events(self, active_only: bool = True) -> list[dict[str, Any]]:
        return self._vault.list_quarantine_events(active_only=active_only)

    def submit_batch(
        self,
        idempotency_key: str,
        raw_packets: Sequence[dict[str, Any] | FluePacket],
        window_cutoff_ms: int,
        lookback_ms: int = 3_600_000,
        expected_epoch: int | None = None,
        expected_revision: str | None = None,
    ) -> PipelineBatchOutcome:
        active_epoch = self._vault.get_active_epoch()
        self._fence.sync_revision(active_epoch.epoch_id, active_epoch.revision_token)

        target_epoch = active_epoch.epoch_id if expected_epoch is None else int(expected_epoch)
        target_rev = (
            active_epoch.revision_token
            if expected_revision is None
            else str(expected_revision)
        )

        packets = [
            pkt if isinstance(pkt, FluePacket) else FluePacket.from_dict(pkt)
            for pkt in raw_packets
        ]
        policy = FeedWindowPolicy(
            window_cutoff_ms=int(window_cutoff_ms),
            lookback_ms=int(lookback_ms),
        )
        sanitized = self._intake.ingest_packets(packets, policy)
        scaling = self._scaler.align_packets(sanitized.active_packets)

        prelim_reduction = self._reducer.reduce_packets(sanitized.active_packets)
        fence_policy = OutlierFencePolicy(
            rule_epoch=active_epoch.epoch_id,
            revision_token=active_epoch.revision_token,
        )
        fence_report = self._fence.evaluate_reduction(prelim_reduction, fence_policy)
        aligned_reduction = self._reducer.reduce_packets(
            sanitized.active_packets,
            bed_attenuations=fence_report.attenuation_map,
        )

        grad_buf = self._optimizer.accumulate_from_reduction(
            self._optimizer.empty_buffer(active_epoch.params),
            active_epoch.params,
            aligned_reduction,
        )
        step_receipt = self._optimizer.apply_accumulated_step(active_epoch.params, grad_buf)

        commit_receipt = self._vault.commit_batch(
            idempotency_key=idempotency_key,
            expected_epoch=target_epoch,
            expected_revision=target_rev,
            reduction=aligned_reduction,
            updated_params=step_receipt.updated_params,
            fence_decisions=fence_report.decisions.values(),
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
        )

    def retract_batch(
        self,
        idempotency_key: str,
        expected_epoch: int | None = None,
        expected_revision: str | None = None,
    ) -> dict[str, Any]:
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
        receipt = self._vault.rollback_to_epoch(target_epoch_id=int(target_epoch_id))
        self._fence.sync_revision(receipt.new_active_epoch_id, receipt.new_revision_token)
        return receipt.to_dict()
