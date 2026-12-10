"""Offset-safe centered moments and overflow-safe spike weighting for flue features."""

from __future__ import annotations

import math
from typing import Sequence

from phospho_roaster.gypsum_feed_win.contracts import FluePacket

from .contracts import (
    FEATURE_NAMES,
    AlignedFeatureRow,
    FeatureMomentStats,
    ScalingSummary,
    SpikeWeightReport,
)


class SulfurScaleAlignService:
    """Computes shift-invariant centered statistics and safe z-score projections."""

    def __init__(self, variance_floor: float = 1e-12, spike_temperature: float = 1.0) -> None:
        self._variance_floor = max(1e-18, float(variance_floor))
        self._spike_temperature = max(1e-6, float(spike_temperature))

    def compute_channel_moments(
        self,
        feature_name: str,
        values: Sequence[float],
        weights: Sequence[float] | None = None,
    ) -> FeatureMomentStats:
        count = len(values)
        if count == 0:
            return self._empty_moment(feature_name)

        if weights is None:
            resolved_weights = [1.0] * count
        else:
            if len(weights) != count:
                raise ValueError("weights length must match values length")
            resolved_weights = [max(0.0, float(w)) for w in weights]

        active_pairs = [
            (float(v), w)
            for v, w in zip(values, resolved_weights)
            if w > 0.0 and math.isfinite(v) and math.isfinite(w)
        ]
        if not active_pairs:
            return self._empty_moment(feature_name)

        # Shift by canonical minimum before accumulation to prevent precision loss on large offsets.
        anchor = min(val for val, _ in active_pairs)
        weight_sum = math.fsum(w for _, w in active_pairs)
        shifted_mean = math.fsum((val - anchor) * w for val, w in active_pairs) / weight_sum
        mean_val = anchor + shifted_mean

        m2_central = max(
            0.0,
            math.fsum(w * ((val - anchor) - shifted_mean) ** 2 for val, w in active_pairs),
        )
        variance = m2_central / weight_sum
        degenerate = variance <= self._variance_floor or len(active_pairs) <= 1
        std_dev = 0.0 if degenerate else math.sqrt(variance)

        return FeatureMomentStats(
            feature_name=feature_name,
            count=len(active_pairs),
            weight_sum=weight_sum,
            anchor_value=anchor,
            mean=mean_val,
            m2_central=m2_central,
            variance=0.0 if degenerate else variance,
            std_dev=std_dev,
            degenerate_variance=degenerate,
        )

    def merge_channel_moments(
        self,
        left: FeatureMomentStats,
        right: FeatureMomentStats,
    ) -> FeatureMomentStats:
        if left.feature_name != right.feature_name:
            raise ValueError("cannot merge moments for mismatched channels")
        if left.count == 0 or left.weight_sum <= 0.0:
            return right
        if right.count == 0 or right.weight_sum <= 0.0:
            return left

        total_weight = left.weight_sum + right.weight_sum
        delta = right.mean - left.mean
        merged_mean = left.mean + delta * (right.weight_sum / total_weight)
        cross_term = (delta * delta) * (left.weight_sum * right.weight_sum / total_weight)
        merged_m2 = max(0.0, left.m2_central + right.m2_central + cross_term)
        merged_var = merged_m2 / total_weight
        total_count = left.count + right.count
        degenerate = merged_var <= self._variance_floor or total_count <= 1

        return FeatureMomentStats(
            feature_name=left.feature_name,
            count=total_count,
            weight_sum=total_weight,
            anchor_value=min(left.anchor_value, right.anchor_value),
            mean=merged_mean,
            m2_central=merged_m2,
            variance=0.0 if degenerate else merged_var,
            std_dev=0.0 if degenerate else math.sqrt(merged_var),
            degenerate_variance=degenerate,
        )

    def compute_spike_weights(
        self,
        raw_scores: Sequence[float],
        temperature: float | None = None,
    ) -> SpikeWeightReport:
        if not raw_scores:
            return SpikeWeightReport(0.0, 0.0, (), 0.0)

        scale = self._spike_temperature if temperature is None else max(1e-6, float(temperature))
        scaled = [float(score) / scale for score in raw_scores]
        peak = max(scaled)
        exps = [math.exp(max(-700.0, val - peak)) for val in scaled]
        denom = math.fsum(exps)
        if denom <= 0.0 or not math.isfinite(denom):
            uniform = 1.0 / len(raw_scores)
            weights = tuple(uniform for _ in raw_scores)
            log_norm = peak + math.log(len(raw_scores))
        else:
            weights = tuple(val / denom for val in exps)
            log_norm = peak + math.log(denom)

        entropy = max(0.0, -math.fsum(w * math.log(w) for w in weights if w > 0.0))
        return SpikeWeightReport(max(float(s) for s in raw_scores), log_norm, weights, entropy)

    def align_packets(self, packets: Sequence[FluePacket]) -> ScalingSummary:
        ordered = sorted(packets, key=lambda pkt: pkt.canonical_key())
        if not ordered:
            return ScalingSummary(
                active_count=0,
                empty_bed_guard_triggered=True,
                moments={name: self._empty_moment(name) for name in FEATURE_NAMES},
                aligned_rows=(),
                spike_report=self.compute_spike_weights(()),
            )

        weights = [pkt.mask_weight for pkt in ordered]
        vectors = {
            "so2_kpa": [pkt.so2_kpa for pkt in ordered],
            "o2_kpa": [pkt.o2_kpa for pkt in ordered],
            "bed_temp_c": [pkt.bed_temp_c for pkt in ordered],
            "feed_tph": [pkt.feed_tph for pkt in ordered],
        }
        moments = {name: self.compute_channel_moments(name, vals, weights) for name, vals in vectors.items()}
        raw_scores = [0.015 * p.bed_temp_c + 0.25 * p.so2_kpa - 0.10 * p.o2_kpa for p in ordered]
        spike_report = self.compute_spike_weights(raw_scores)

        rows = tuple(
            AlignedFeatureRow(
                bed_id=pkt.bed_id,
                sensor_slot=pkt.sensor_slot,
                observed_ts_ms=pkt.observed_ts_ms,
                packet_seq=pkt.packet_seq,
                z_so2=self._safe_z(pkt.so2_kpa, moments["so2_kpa"]),
                z_o2=self._safe_z(pkt.o2_kpa, moments["o2_kpa"]),
                z_temp=self._safe_z(pkt.bed_temp_c, moments["bed_temp_c"]),
                z_feed=self._safe_z(pkt.feed_tph, moments["feed_tph"]),
                spike_weight=spike_w,
                conversion_ratio=pkt.conversion_ratio,
            )
            for pkt, spike_w in zip(ordered, spike_report.weights)
        )
        return ScalingSummary(len(ordered), False, moments, rows, spike_report)

    def _empty_moment(self, feature_name: str) -> FeatureMomentStats:
        return FeatureMomentStats(feature_name, 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, True)

    def _safe_z(self, value: float, stats: FeatureMomentStats) -> float:
        return 0.0 if (stats.degenerate_variance or stats.std_dev <= 0.0) else (value - stats.mean) / stats.std_dev
