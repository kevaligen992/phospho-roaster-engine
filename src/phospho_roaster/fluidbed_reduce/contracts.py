"""Contracts for exact integer micro-unit bed-shard reduction."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

MICRO_UNIT_SCALE: int = 1_000_000_000
QUADRATIC_MICRO_SCALE: int = 1_000_000


@dataclass(frozen=True)
class MicroUnitAccumulator:
    """Exact arbitrary-precision integer accumulator in 1e9 scaled micro-units."""

    active_count: int = 0
    weight_micro: int = 0
    so2_weighted_micro: int = 0
    o2_weighted_micro: int = 0
    temp_weighted_micro: int = 0
    feed_weighted_micro: int = 0
    dust_weighted_micro: int = 0
    conversion_weighted_micro: int = 0
    temp_sq_offset_micro: int = 0
    so2_sq_offset_micro: int = 0

    def is_empty(self) -> bool:
        return self.active_count <= 0 or self.weight_micro <= 0

    def to_dict(self) -> dict[str, int]:
        return asdict(self)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> MicroUnitAccumulator:
        return cls(**{k: int(payload[k]) for k in cls.__dataclass_fields__})


@dataclass(frozen=True)
class BedShardLedger:
    """Reduced exact ledger for a single fluidized bed shard."""

    bed_id: str
    accumulator: MicroUnitAccumulator
    mean_so2_kpa: float
    mean_o2_kpa: float
    mean_bed_temp_c: float
    mean_feed_tph: float
    mean_dust_mg_nm3: float
    mean_conversion_ratio: float
    temp_variance: float
    so2_variance: float
    attenuation_applied: float = 1.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "bed_id": self.bed_id,
            "accumulator": self.accumulator.to_dict(),
            "mean_so2_kpa": round(self.mean_so2_kpa, 9),
            "mean_o2_kpa": round(self.mean_o2_kpa, 9),
            "mean_bed_temp_c": round(self.mean_bed_temp_c, 9),
            "mean_feed_tph": round(self.mean_feed_tph, 9),
            "mean_dust_mg_nm3": round(self.mean_dust_mg_nm3, 9),
            "mean_conversion_ratio": round(self.mean_conversion_ratio, 9),
            "temp_variance": round(self.temp_variance, 9),
            "so2_variance": round(self.so2_variance, 9),
            "attenuation_applied": round(self.attenuation_applied, 6),
        }


@dataclass(frozen=True)
class CanonicalRoastReduction:
    """Global canonical reduction across all active beds with SHA-256 parity digest."""

    total_accumulator: MicroUnitAccumulator
    per_bed_ledgers: dict[str, BedShardLedger]
    mean_so2_kpa: float
    mean_o2_kpa: float
    mean_bed_temp_c: float
    mean_feed_tph: float
    mean_dust_mg_nm3: float
    mean_conversion_ratio: float
    temp_variance: float
    so2_variance: float
    canonical_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_accumulator": self.total_accumulator.to_dict(),
            "bed_ids": sorted(self.per_bed_ledgers.keys()),
            "mean_so2_kpa": round(self.mean_so2_kpa, 9),
            "mean_o2_kpa": round(self.mean_o2_kpa, 9),
            "mean_bed_temp_c": round(self.mean_bed_temp_c, 9),
            "mean_feed_tph": round(self.mean_feed_tph, 9),
            "mean_dust_mg_nm3": round(self.mean_dust_mg_nm3, 9),
            "mean_conversion_ratio": round(self.mean_conversion_ratio, 9),
            "temp_variance": round(self.temp_variance, 9),
            "so2_variance": round(self.so2_variance, 9),
            "canonical_digest": self.canonical_digest,
        }
