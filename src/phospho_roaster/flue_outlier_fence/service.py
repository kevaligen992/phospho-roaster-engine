"""Dust-surge attenuation, outlier bed quarantine, and stable risk normalization."""

from __future__ import annotations

import math
from statistics import median
from typing import Mapping, Sequence

from phospho_roaster.fluidbed_reduce.contracts import CanonicalRoastReduction
from phospho_roaster.gypsum_feed_win.contracts import FluePacket

from .contracts import BedFenceDecision, FenceEvaluationReport, OutlierFencePolicy


class FlueOutlierFenceService:
    """Arbitrates outlier fluidized beds with overflow-safe scoring and epoch fencing."""

    def __init__(self, active_epoch: int = 1, active_revision: str = "rev-epoch-1") -> None:
        self._active_epoch = int(active_epoch)
        self._active_revision = str(active_revision)

    @property
    def active_epoch(self) -> int:
        return self._active_epoch

    @property
    def active_revision(self) -> str:
        return self._active_revision

    def sync_revision(self, epoch_id: int, revision_token: str) -> None:
        self._active_epoch = int(epoch_id)
        self._active_revision = str(revision_token)

    def normalize_extreme_scores(
        self, raw_scores: Mapping[str, float], temperature: float = 1.0
    ) -> tuple[dict[str, float], float]:
        if not raw_scores:
            return {}, 0.0
        inv_temp = 1.0 / max(1e-6, float(temperature))
        keys = sorted(raw_scores.keys())
        scaled = [
            (float(raw_scores[k]) if math.isfinite(float(raw_scores[k])) else 0.0) * inv_temp
            for k in keys
        ]
        # Shift by maximum scaled score before exp() so extreme scores never overflow/underflow.
        peak = max(scaled)
        shifted = [math.exp(max(-700.0, val - peak)) for val in scaled]
        denom = math.fsum(shifted)
        if denom <= 0.0 or not math.isfinite(denom):
            u = 1.0 / len(keys)
            return ({k: u for k in keys}, peak + math.log(len(keys)))
        return ({k: v / denom for k, v in zip(keys, shifted)}, peak + math.log(denom))

    def evaluate_reduction(
        self, reduction: CanonicalRoastReduction, policy: OutlierFencePolicy
    ) -> FenceEvaluationReport:
        self._guard_policy_revision(policy)
        bed_metrics = {
            bid: (l.mean_dust_mg_nm3, l.mean_bed_temp_c, l.mean_conversion_ratio)
            for bid, l in reduction.per_bed_ledgers.items()
        }
        return self._evaluate_bed_metrics(bed_metrics, policy)

    def evaluate_packet_stream(
        self, packets: Sequence[FluePacket], policy: OutlierFencePolicy
    ) -> FenceEvaluationReport:
        self._guard_policy_revision(policy)
        grouped: dict[str, list[FluePacket]] = {}
        for pkt in packets:
            if not (pkt.is_padding or pkt.purge_flag or pkt.mask_weight <= 0.0):
                grouped.setdefault(pkt.bed_id, []).append(pkt)

        bed_metrics: dict[str, tuple[float, float, float]] = {}
        for bid, items in grouped.items():
            w_sum = math.fsum(p.mask_weight for p in items)
            bed_metrics[bid] = (
                math.fsum(p.dust_mg_nm3 * p.mask_weight for p in items) / w_sum,
                math.fsum(p.bed_temp_c * p.mask_weight for p in items) / w_sum,
                math.fsum(p.conversion_ratio * p.mask_weight for p in items) / w_sum,
            )
        return self._evaluate_bed_metrics(bed_metrics, policy)

    def _evaluate_bed_metrics(
        self, bed_metrics: Mapping[str, tuple[float, float, float]], policy: OutlierFencePolicy
    ) -> FenceEvaluationReport:
        if not bed_metrics:
            return FenceEvaluationReport(policy.rule_epoch, policy.revision_token, {}, {}, (), 0.0)

        bed_ids = sorted(bed_metrics.keys())
        temp_med = median([bed_metrics[bid][1] for bid in bed_ids])
        conv_med = median([bed_metrics[bid][2] for bid in bed_ids])

        raw_scores: dict[str, float] = {}
        provisional: dict[str, tuple[float, bool, str, str]] = {}
        for bid in bed_ids:
            dust_val, temp_val, conv_val = bed_metrics[bid]
            temp_dev = abs(temp_val - temp_med)
            conv_drop = max(0.0, conv_med - conv_val)
            raw_scores[bid] = (
                1.4 * max(0.0, dust_val / max(1.0, policy.dust_warn_mg_nm3) - 1.0)
                + 1.1 * (temp_dev / max(1.0, policy.temp_excursion_c))
                + 2.2 * (conv_drop / max(1e-6, policy.conversion_drop_limit))
            )
            provisional[bid] = self._classify_bed(dust_val, temp_dev, conv_drop, policy)

        risk_probs, log_part = self.normalize_extreme_scores(raw_scores, policy.score_temperature)
        decisions: dict[str, BedFenceDecision] = {}
        att_map: dict[str, float] = {}
        quarantined: list[str] = []

        for bid in bed_ids:
            att, is_q, sev, reason = provisional[bid]
            decisions[bid] = BedFenceDecision(
                bed_id=bid,
                rule_epoch=policy.rule_epoch,
                revision_token=policy.revision_token,
                raw_anomaly_score=raw_scores[bid],
                normalized_risk_prob=risk_probs[bid],
                attenuation=att,
                quarantined=is_q,
                severity=sev,
                reason=reason,
            )
            att_map[bid] = att
            if is_q:
                quarantined.append(bid)

        return FenceEvaluationReport(
            rule_epoch=policy.rule_epoch,
            revision_token=policy.revision_token,
            decisions=decisions,
            attenuation_map=att_map,
            quarantined_beds=tuple(quarantined),
            log_partition_value=log_part,
        )

    def _classify_bed(
        self, dust_val: float, temp_dev: float, conv_drop: float, policy: OutlierFencePolicy
    ) -> tuple[float, bool, str, str]:
        if dust_val >= policy.dust_quarantine_mg_nm3:
            return (0.0, True, "QUARANTINE", "dust_surge_quarantine")
        if conv_drop >= policy.conversion_drop_limit and dust_val >= policy.dust_warn_mg_nm3:
            return (0.0, True, "QUARANTINE", "conversion_collapse_with_dust_surge")
        if temp_dev >= policy.temp_excursion_c * 2.0:
            return (0.0, True, "QUARANTINE", "severe_thermal_excursion")
        if dust_val > policy.dust_warn_mg_nm3 or temp_dev > policy.temp_excursion_c:
            dust_span = max(1.0, policy.dust_quarantine_mg_nm3 - policy.dust_warn_mg_nm3)
            dust_ex = max(0.0, (dust_val - policy.dust_warn_mg_nm3) / dust_span)
            temp_ex = max(0.0, (temp_dev - policy.temp_excursion_c) / max(1.0, policy.temp_excursion_c))
            penalty = min(1.0 - policy.min_attenuation, 0.55 * dust_ex + 0.35 * temp_ex)
            reason = "dust_surge_attenuated" if dust_ex >= temp_ex else "thermal_drift_attenuated"
            return (max(policy.min_attenuation, round(1.0 - penalty, 6)), False, "ATTENUATED", reason)
        return (1.0, False, "NOMINAL", "within_envelope")

    def _guard_policy_revision(self, policy: OutlierFencePolicy) -> None:
        if policy.rule_epoch != self._active_epoch or policy.revision_token != self._active_revision:
            raise ValueError(
                f"stale outlier fence policy: active=({self._active_epoch}, {self._active_revision}) "
                f"vs policy=({policy.rule_epoch}, {policy.revision_token})"
            )
