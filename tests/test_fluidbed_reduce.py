"""Unit tests for fluidbed_reduce exact 1e9 integer micro-unit commutative reduction."""

from __future__ import annotations

import random
import unittest

from phospho_roaster.fluidbed_reduce import (
    FluidbedReduceService,
    MicroUnitAccumulator,
)
from phospho_roaster.gypsum_feed_win import FluePacket


def _sample_packets() -> list[FluePacket]:
    rows = [
        ("FB-A", "S01", 10_100, 1, 11.12, 6.31, 1078.4, 27.8, 145.0, 0.903),
        ("FB-A", "S02", 10_200, 2, 11.44, 6.12, 1084.7, 28.5, 162.0, 0.916),
        ("FB-B", "S01", 10_300, 3, 11.81, 5.93, 1092.3, 29.1, 178.0, 0.927),
        ("FB-B", "S02", 10_400, 4, 10.97, 6.48, 1075.1, 27.2, 151.0, 0.896),
        ("FB-C", "S01", 10_500, 5, 11.63, 6.04, 1088.6, 28.9, 169.0, 0.922),
        ("FB-C", "S02", 10_600, 6, 11.29, 6.21, 1082.9, 28.3, 159.0, 0.911),
    ]
    return [
        FluePacket(
            bed_id=b,
            sensor_slot=s,
            observed_ts_ms=ts,
            packet_seq=seq,
            so2_kpa=so2,
            o2_kpa=o2,
            bed_temp_c=temp,
            feed_tph=feed,
            dust_mg_nm3=dust,
            conversion_ratio=conv,
        )
        for b, s, ts, seq, so2, o2, temp, feed, dust, conv in rows
    ]


class TestFluidbedReduce(unittest.TestCase):
    def setUp(self) -> None:
        self.svc = FluidbedReduceService()

    def test_topology_invariance_single_micro_full_shuffled_padded(self) -> None:
        base = _sample_packets()
        full = self.svc.reduce_packets(base)

        singles = [self.svc.reduce_packets([pkt]) for pkt in base]
        single_merged = self.svc.merge_reductions(singles)

        micros = [
            self.svc.reduce_packets(base[0:2]),
            self.svc.reduce_packets(base[2:5]),
            self.svc.reduce_packets(base[5:6]),
        ]
        micro_merged = self.svc.merge_reductions(micros)

        shuffled = list(base)
        random.Random(9802).shuffle(shuffled)
        shuffled_red = self.svc.reduce_packets(shuffled)

        pad_pkt = FluePacket("FB-PAD", "S99", 10_700, 99, 99.0, 99.0, 1450.0, 99.0, 999.0, 0.1, is_padding=True)
        purge_pkt = FluePacket("FB-A", "S98", 10_750, 98, 0.0, 20.9, 920.0, 0.0, 10.0, 0.0, purge_flag=True)
        padded_red = self.svc.reduce_packets(base + [pad_pkt, purge_pkt])

        for candidate in (single_merged, micro_merged, shuffled_red, padded_red):
            self.assertEqual(candidate.total_accumulator, full.total_accumulator)
            self.assertEqual(candidate.canonical_digest, full.canonical_digest)
            self.assertEqual(candidate.mean_conversion_ratio, full.mean_conversion_ratio)
            self.assertEqual(candidate.temp_variance, full.temp_variance)

    def test_exact_late_bed_retraction_leaves_zero_drift(self) -> None:
        packets = _sample_packets()
        keep = [p for p in packets if p.bed_id != "FB-C"]
        drop = [p for p in packets if p.bed_id == "FB-C"]

        all_red = self.svc.reduce_packets(packets)
        keep_red = self.svc.reduce_packets(keep)
        drop_red = self.svc.reduce_packets(drop)

        retracted_acc = self.svc.retract(all_red.total_accumulator, drop_red.total_accumulator)
        self.assertEqual(retracted_acc, keep_red.total_accumulator)

    def test_retraction_underflow_raises_value_error(self) -> None:
        packets = _sample_packets()
        small = self.svc.reduce_packets(packets[:1]).total_accumulator
        large = self.svc.reduce_packets(packets[:3]).total_accumulator
        with self.assertRaises(ValueError):
            self.svc.retract(small, large)

    def test_attenuation_zero_quarantines_bed_completely(self) -> None:
        packets = _sample_packets()
        without_b = self.svc.reduce_packets([p for p in packets if p.bed_id != "FB-B"])
        quarantined_b = self.svc.reduce_packets(packets, bed_attenuations={"FB-B": 0.0})
        self.assertEqual(quarantined_b.total_accumulator, without_b.total_accumulator)
        self.assertNotIn("FB-B", quarantined_b.per_bed_ledgers)

    def test_empty_packet_stream_returns_safe_zero_reduction(self) -> None:
        red = self.svc.reduce_packets([])
        self.assertTrue(red.total_accumulator.is_empty())
        self.assertEqual(red.mean_conversion_ratio, 0.0)
        self.assertEqual(red.temp_variance, 0.0)
        self.assertEqual(len(red.canonical_digest), 24)

    def test_accumulator_round_trip_serialization(self) -> None:
        red = self.svc.reduce_packets(_sample_packets())
        encoded = red.total_accumulator.to_dict()
        decoded = MicroUnitAccumulator.from_dict(encoded)
        self.assertEqual(decoded, red.total_accumulator)


if __name__ == "__main__":
    unittest.main()
