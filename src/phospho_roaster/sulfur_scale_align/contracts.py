"""Contracts for centered flue-gas feature alignment and spike-safe weighting."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

FEATURE_NAMES: tuple[str, ...] = (
    "so2_kpa",
    "o2_kpa",
    "bed_temp_c",
    "feed_tph",
)


@dataclass(frozen=True)
class FeatureMomentStats:
    """Shift-invariant central moments for a single numeric channel."""

    feature_name: str
    count: int
    weight_sum: float
    anchor_value: float
    mean: float
    m2_central: float
    variance: float
    std_dev: float
    degenerate_variance: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "feature_name": self.feature_name,
            "count": self.count,
            "weight_sum": round(self.weight_sum, 9),
            "anchor_value": round(self.anchor_value, 9),
            "mean": round(self.mean, 9),
            "variance": round(self.variance, 12),
            "std_dev": round(self.std_dev, 12),
            "degenerate_variance": self.degenerate_variance,
        }


@dataclass(frozen=True)
class AlignedFeatureRow:
    """Standardized feature vector for a single active flue packet."""

    bed_id: str
    sensor_slot: str
    observed_ts_ms: int
    packet_seq: int
    z_so2: float
    z_o2: float
    z_temp: float
    z_feed: float
    spike_weight: float
    conversion_ratio: float

    def feature_vector(self) -> tuple[float, float, float, float]:
        return (self.z_so2, self.z_o2, self.z_temp, self.z_feed)


@dataclass(frozen=True)
class SpikeWeightReport:
    """Stabilized exponential attention weights for flue thermal/pressure spikes."""

    max_raw_score: float
    log_normalizer: float
    weights: tuple[float, ...]
    entropy: float


@dataclass(frozen=True)
class ScalingSummary:
    """Complete standardized feature output and channel moment ledger."""

    active_count: int
    empty_bed_guard_triggered: bool
    moments: dict[str, FeatureMomentStats]
    aligned_rows: tuple[AlignedFeatureRow, ...]
    spike_report: SpikeWeightReport

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_count": self.active_count,
            "empty_bed_guard_triggered": self.empty_bed_guard_triggered,
            "moments": {k: v.to_dict() for k, v in sorted(self.moments.items())},
            "spike_log_normalizer": round(self.spike_report.log_normalizer, 9),
            "spike_entropy": round(self.spike_report.entropy, 9),
        }
