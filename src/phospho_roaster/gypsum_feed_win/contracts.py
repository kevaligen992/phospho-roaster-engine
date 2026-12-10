"""Contracts for phosphogypsum fluidized-bed flue packet ingestion."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
import math
from typing import Any


@dataclass(frozen=True)
class FluePacket:
    """Single sensor packet emitted by a fluidized-bed calcination zone."""

    bed_id: str
    sensor_slot: str
    observed_ts_ms: int
    packet_seq: int
    so2_kpa: float
    o2_kpa: float
    bed_temp_c: float
    feed_tph: float
    dust_mg_nm3: float
    conversion_ratio: float
    mask_weight: float = 1.0
    purge_flag: bool = False
    is_padding: bool = False

    def canonical_key(self) -> tuple[str, str, int, int]:
        return (self.bed_id, self.sensor_slot, int(self.observed_ts_ms), int(self.packet_seq))

    def has_finite_metrics(self) -> bool:
        return all(
            math.isfinite(float(v))
            for v in (
                self.so2_kpa, self.o2_kpa, self.bed_temp_c, self.feed_tph,
                self.dust_mg_nm3, self.conversion_ratio, self.mask_weight,
            )
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> FluePacket:
        return cls(
            bed_id=str(payload["bed_id"]).strip(),
            sensor_slot=str(payload.get("sensor_slot", "S01")).strip(),
            observed_ts_ms=int(payload["observed_ts_ms"]),
            packet_seq=int(payload.get("packet_seq", 0)),
            so2_kpa=float(payload["so2_kpa"]),
            o2_kpa=float(payload["o2_kpa"]),
            bed_temp_c=float(payload["bed_temp_c"]),
            feed_tph=float(payload["feed_tph"]),
            dust_mg_nm3=float(payload.get("dust_mg_nm3", 0.0)),
            conversion_ratio=float(payload["conversion_ratio"]),
            mask_weight=float(payload.get("mask_weight", 1.0)),
            purge_flag=bool(payload.get("purge_flag", False)),
            is_padding=bool(payload.get("is_padding", False)),
        )


@dataclass(frozen=True)
class FeedWindowPolicy:
    """Causal window boundaries and mask isolation policy for bed intake."""

    window_cutoff_ms: int
    lookback_ms: int = 3_600_000
    min_mask_weight: float = 1e-9
    min_valid_temp_c: float = 200.0
    max_valid_temp_c: float = 1_600.0
    allow_negative_conversion: bool = False
    dedupe_by_canonical_key: bool = True

    def lower_bound_ms(self) -> int:
        return self.window_cutoff_ms - max(0, int(self.lookback_ms))


@dataclass(frozen=True)
class RejectedPacketRecord:
    """Audit record describing why an incoming packet contributed zero weight."""

    bed_id: str
    sensor_slot: str
    observed_ts_ms: int
    packet_seq: int
    reason: str


@dataclass(frozen=True)
class BedIntakeStats:
    """Per-bed intake summary produced after causal cutoff and mask filtering."""

    bed_id: str
    total_seen: int
    active_count: int
    masked_count: int
    future_rejected: int
    expired_rejected: int
    invalid_rejected: int
    duplicate_dropped: int


@dataclass(frozen=True)
class SanitizedBedBatch:
    """Deterministically ordered batch containing only causal, active packets."""

    window_cutoff_ms: int
    active_packets: tuple[FluePacket, ...]
    rejected_records: tuple[RejectedPacketRecord, ...]
    per_bed_stats: dict[str, BedIntakeStats] = field(default_factory=dict)
    total_input: int = 0

    def active_bed_ids(self) -> tuple[str, ...]:
        return tuple(sorted({pkt.bed_id for pkt in self.active_packets}))

    def group_by_bed(self) -> dict[str, tuple[FluePacket, ...]]:
        grouped: dict[str, list[FluePacket]] = {}
        for pkt in self.active_packets:
            grouped.setdefault(pkt.bed_id, []).append(pkt)
        return {bed_id: tuple(grouped[bed_id]) for bed_id in sorted(grouped)}
