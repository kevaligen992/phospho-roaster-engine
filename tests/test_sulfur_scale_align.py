"""Unit tests for sulfur_scale_align centered moments and spike weighting."""

from __future__ import annotations

import math
import unittest

from phospho_roaster.gypsum_feed_win import FluePacket
from phospho_roaster.sulfur_scale_align import SulfurScaleAlignService


def _pkt(seq: int, so2: float, o2: float, temp: float, feed: float) -> FluePacket:
    return FluePacket(
        bed_id="FB-01",
        sensor_slot="S01",
        observed_ts_ms=10_000 + seq * 100,
        packet_seq=seq,
        so2_kpa=so2,
        o2_kpa=o2,
        bed_temp_c=temp,
        feed_tph=feed,
        dust_mg_nm3=120.0,
        conversion_ratio=0.91,
    )


class TestSulfurScaleAlign(unittest.TestCase):
    def setUp(self) -> None:
        self.svc = SulfurScaleAlignService(variance_floor=1e-12)

    def test_large_offset_centered_variance_stability(self) -> None:
        base_deltas = [0.1, 0.3, 0.5, 0.7, 0.9]
        offset = 1e9
        shifted_values = [offset + d for d in base_deltas]

        base_stats = self.svc.compute_channel_moments("bed_temp_c", base_deltas)
        shifted_stats = self.svc.compute_channel_moments("bed_temp_c", shifted_values)

        self.assertAlmostEqual(shifted_stats.variance, base_stats.variance, places=10)
        self.assertAlmostEqual(shifted_stats.std_dev, base_stats.std_dev, places=10)
        self.assertAlmostEqual(shifted_stats.mean - offset, base_stats.mean, places=7)

    def test_zero_variance_constant_bed_emits_safe_zeros(self) -> None:
        packets = [_pkt(i, 11.5, 6.2, 1085.0, 28.0) for i in range(1, 5)]
        summary = self.svc.align_packets(packets)
        self.assertFalse(summary.empty_bed_guard_triggered)
        self.assertTrue(summary.moments["so2_kpa"].degenerate_variance)
        for row in summary.aligned_rows:
            self.assertEqual(row.feature_vector(), (0.0, 0.0, 0.0, 0.0))
            self.assertTrue(all(math.isfinite(x) for x in row.feature_vector()))

    def test_empty_bed_guard_produces_clean_summary(self) -> None:
        summary = self.svc.align_packets([])
        self.assertTrue(summary.empty_bed_guard_triggered)
        self.assertEqual(summary.active_count, 0)
        self.assertEqual(summary.aligned_rows, ())
        self.assertTrue(summary.moments["bed_temp_c"].degenerate_variance)

    def test_merge_channel_moments_matches_full_batch(self) -> None:
        values = [1072.5, 1081.0, 1086.2, 1091.8, 1077.4, 1095.1, 1088.9]
        full = self.svc.compute_channel_moments("bed_temp_c", values)
        left = self.svc.compute_channel_moments("bed_temp_c", values[:3])
        right = self.svc.compute_channel_moments("bed_temp_c", values[3:])
        merged = self.svc.merge_channel_moments(left, right)

        self.assertEqual(merged.count, full.count)
        self.assertAlmostEqual(merged.mean, full.mean, places=11)
        self.assertAlmostEqual(merged.variance, full.variance, places=10)
        self.assertAlmostEqual(merged.std_dev, full.std_dev, places=10)

    def test_extreme_flue_spike_weights_avoid_overflow_and_underflow(self) -> None:
        huge = self.svc.compute_spike_weights([980.0, 982.5, 979.0])
        self.assertAlmostEqual(sum(huge.weights), 1.0, places=12)
        self.assertTrue(all(math.isfinite(w) for w in huge.weights))
        self.assertTrue(math.isfinite(huge.log_normalizer))

        tiny = self.svc.compute_spike_weights([-980.0, -982.0, -981.0])
        self.assertAlmostEqual(sum(tiny.weights), 1.0, places=12)
        self.assertTrue(all(w > 0.0 and math.isfinite(w) for w in tiny.weights))

    def test_align_packets_is_order_invariant(self) -> None:
        packets = [
            _pkt(1, 11.1, 6.4, 1078.0, 27.5),
            _pkt(2, 11.5, 6.1, 1085.0, 28.4),
            _pkt(3, 11.9, 5.9, 1094.0, 29.2),
        ]
        fwd = self.svc.align_packets(packets)
        rev = self.svc.align_packets(list(reversed(packets)))
        self.assertEqual(fwd.aligned_rows, rev.aligned_rows)
        self.assertAlmostEqual(
            fwd.moments["so2_kpa"].std_dev,
            rev.moments["so2_kpa"].std_dev,
            places=12,
        )


if __name__ == "__main__":
    unittest.main()
