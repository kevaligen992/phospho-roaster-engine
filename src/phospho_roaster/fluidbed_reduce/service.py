"""Exact integer micro-unit commutative reducer for fluidized-bed flue telemetry."""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_EVEN
import hashlib
import json
from typing import Iterable, Mapping

from phospho_roaster.gypsum_feed_win.contracts import FluePacket
from phospho_roaster.sulfur_scale_align.contracts import FEATURE_NAMES

from .contracts import (
    MICRO_UNIT_SCALE,
    QUADRATIC_MICRO_SCALE,
    BedShardLedger,
    CanonicalRoastReduction,
    MicroUnitAccumulator,
)

TEMP_REF_C = Decimal("1080.0")
SO2_REF_KPA = Decimal("11.0")
SCALE_DEC = Decimal(MICRO_UNIT_SCALE)
QUAD_SCALE_DEC = Decimal(QUADRATIC_MICRO_SCALE)


def _q_linear(val: Decimal) -> int:
    return int((val * SCALE_DEC).to_integral_value(rounding=ROUND_HALF_EVEN))


def _q_quad(val: Decimal) -> int:
    return int((val * QUAD_SCALE_DEC).to_integral_value(rounding=ROUND_HALF_EVEN))


class FluidbedReduceService:
    """Commutative and associative 1e9 integer micro-unit reducer with exact retraction."""

    def __init__(self, expected_features: tuple[str, ...] = FEATURE_NAMES) -> None:
        self._expected_features = expected_features

    def encode_packet(self, pkt: FluePacket, attenuation: float = 1.0) -> MicroUnitAccumulator:
        if pkt.is_padding or pkt.purge_flag or pkt.mask_weight <= 0.0 or attenuation <= 0.0:
            return MicroUnitAccumulator()
        eff_w = Decimal(str(pkt.mask_weight)) * Decimal(str(attenuation))
        if eff_w <= 0:
            return MicroUnitAccumulator()

        so2_d, o2_d = Decimal(str(pkt.so2_kpa)), Decimal(str(pkt.o2_kpa))
        temp_d, feed_d = Decimal(str(pkt.bed_temp_c)), Decimal(str(pkt.feed_tph))
        dust_d, conv_d = Decimal(str(pkt.dust_mg_nm3)), Decimal(str(pkt.conversion_ratio))
        t_delta, s_delta = temp_d - TEMP_REF_C, so2_d - SO2_REF_KPA

        return MicroUnitAccumulator(
            active_count=1,
            weight_micro=_q_linear(eff_w),
            so2_weighted_micro=_q_linear(so2_d * eff_w),
            o2_weighted_micro=_q_linear(o2_d * eff_w),
            temp_weighted_micro=_q_linear(temp_d * eff_w),
            feed_weighted_micro=_q_linear(feed_d * eff_w),
            dust_weighted_micro=_q_linear(dust_d * eff_w),
            conversion_weighted_micro=_q_linear(conv_d * eff_w),
            temp_sq_offset_micro=_q_quad(t_delta * t_delta * eff_w),
            so2_sq_offset_micro=_q_quad(s_delta * s_delta * eff_w),
        )

    def combine(self, left: MicroUnitAccumulator, right: MicroUnitAccumulator) -> MicroUnitAccumulator:
        return MicroUnitAccumulator(
            active_count=left.active_count + right.active_count,
            weight_micro=left.weight_micro + right.weight_micro,
            so2_weighted_micro=left.so2_weighted_micro + right.so2_weighted_micro,
            o2_weighted_micro=left.o2_weighted_micro + right.o2_weighted_micro,
            temp_weighted_micro=left.temp_weighted_micro + right.temp_weighted_micro,
            feed_weighted_micro=left.feed_weighted_micro + right.feed_weighted_micro,
            dust_weighted_micro=left.dust_weighted_micro + right.dust_weighted_micro,
            conversion_weighted_micro=left.conversion_weighted_micro + right.conversion_weighted_micro,
            temp_sq_offset_micro=left.temp_sq_offset_micro + right.temp_sq_offset_micro,
            so2_sq_offset_micro=left.so2_sq_offset_micro + right.so2_sq_offset_micro,
        )

    def retract(self, total: MicroUnitAccumulator, shard: MicroUnitAccumulator) -> MicroUnitAccumulator:
        rem_cnt = total.active_count - shard.active_count
        rem_w = total.weight_micro - shard.weight_micro
        if rem_cnt < 0 or rem_w < 0:
            raise ValueError("retraction exceeds accumulated bed count or weight")
        return MicroUnitAccumulator(
            active_count=rem_cnt,
            weight_micro=rem_w,
            so2_weighted_micro=total.so2_weighted_micro - shard.so2_weighted_micro,
            o2_weighted_micro=total.o2_weighted_micro - shard.o2_weighted_micro,
            temp_weighted_micro=total.temp_weighted_micro - shard.temp_weighted_micro,
            feed_weighted_micro=total.feed_weighted_micro - shard.feed_weighted_micro,
            dust_weighted_micro=total.dust_weighted_micro - shard.dust_weighted_micro,
            conversion_weighted_micro=total.conversion_weighted_micro - shard.conversion_weighted_micro,
            temp_sq_offset_micro=total.temp_sq_offset_micro - shard.temp_sq_offset_micro,
            so2_sq_offset_micro=total.so2_sq_offset_micro - shard.so2_sq_offset_micro,
        )

    def reduce_packets(
        self,
        packets: Iterable[FluePacket],
        bed_attenuations: Mapping[str, float] | None = None,
    ) -> CanonicalRoastReduction:
        att_map = dict(bed_attenuations or {})
        per_bed: dict[str, MicroUnitAccumulator] = {}
        for pkt in packets:
            encoded = self.encode_packet(pkt, attenuation=max(0.0, float(att_map.get(pkt.bed_id, 1.0))))
            if not encoded.is_empty():
                per_bed[pkt.bed_id] = self.combine(per_bed.get(pkt.bed_id, MicroUnitAccumulator()), encoded)
        return self.finalize_bed_accumulators(per_bed, bed_attenuations=att_map)

    def merge_reductions(self, reductions: Iterable[CanonicalRoastReduction]) -> CanonicalRoastReduction:
        merged: dict[str, MicroUnitAccumulator] = {}
        att_map: dict[str, float] = {}
        for red in reductions:
            for bed_id, ledger in red.per_bed_ledgers.items():
                if not ledger.accumulator.is_empty():
                    merged[bed_id] = self.combine(merged.get(bed_id, MicroUnitAccumulator()), ledger.accumulator)
                    att_map[bed_id] = ledger.attenuation_applied
        return self.finalize_bed_accumulators(merged, bed_attenuations=att_map)

    def finalize_bed_accumulators(
        self,
        per_bed_accumulators: Mapping[str, MicroUnitAccumulator],
        bed_attenuations: Mapping[str, float] | None = None,
    ) -> CanonicalRoastReduction:
        att_map = dict(bed_attenuations or {})
        total = MicroUnitAccumulator()
        ledgers: dict[str, BedShardLedger] = {}
        for bed_id in sorted(per_bed_accumulators):
            acc = per_bed_accumulators[bed_id]
            if acc.is_empty():
                continue
            total = self.combine(total, acc)
            m = self._materialize(acc)
            ledgers[bed_id] = BedShardLedger(
                bed_id=bed_id,
                accumulator=acc,
                attenuation_applied=float(att_map.get(bed_id, 1.0)),
                **m,
            )
        gm = self._materialize(total)
        return CanonicalRoastReduction(
            total_accumulator=total,
            per_bed_ledgers=ledgers,
            canonical_digest=self._digest(total, ledgers),
            **gm,
        )

    def _materialize(self, acc: MicroUnitAccumulator) -> dict[str, float]:
        if acc.is_empty():
            return {
                "mean_so2_kpa": 0.0, "mean_o2_kpa": 0.0, "mean_bed_temp_c": 0.0,
                "mean_feed_tph": 0.0, "mean_dust_mg_nm3": 0.0, "mean_conversion_ratio": 0.0,
                "temp_variance": 0.0, "so2_variance": 0.0,
            }
        w_dec = Decimal(acc.weight_micro)
        mean_so2 = Decimal(acc.so2_weighted_micro) / w_dec
        mean_o2 = Decimal(acc.o2_weighted_micro) / w_dec
        mean_temp = Decimal(acc.temp_weighted_micro) / w_dec
        mean_feed = Decimal(acc.feed_weighted_micro) / w_dec
        mean_dust = Decimal(acc.dust_weighted_micro) / w_dec
        mean_conv = Decimal(acc.conversion_weighted_micro) / w_dec

        w_units = w_dec / SCALE_DEC
        t_shift = mean_temp - TEMP_REF_C
        s_shift = mean_so2 - SO2_REF_KPA
        temp_var = max(Decimal("0"), (Decimal(acc.temp_sq_offset_micro) / QUAD_SCALE_DEC) / w_units - t_shift * t_shift)
        so2_var = max(Decimal("0"), (Decimal(acc.so2_sq_offset_micro) / QUAD_SCALE_DEC) / w_units - s_shift * s_shift)
        return {
            "mean_so2_kpa": float(mean_so2),
            "mean_o2_kpa": float(mean_o2),
            "mean_bed_temp_c": float(mean_temp),
            "mean_feed_tph": float(mean_feed),
            "mean_dust_mg_nm3": float(mean_dust),
            "mean_conversion_ratio": float(mean_conv),
            "temp_variance": float(temp_var),
            "so2_variance": float(so2_var),
        }

    def _digest(self, total: MicroUnitAccumulator, ledgers: Mapping[str, BedShardLedger]) -> str:
        payload = {
            "total": total.to_dict(),
            "beds": {bid: ledgers[bid].accumulator.to_dict() for bid in sorted(ledgers)},
        }
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()[:24]
