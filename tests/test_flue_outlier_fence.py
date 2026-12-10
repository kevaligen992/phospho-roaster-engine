"""Unit tests for flue_outlier_fence dust-surge attenuation and quarantine guard."""

from __future__ import annotations

import math
import unittest

from phospho_roaster.flue_outlier_fence import (
    FlueOutlierFenceService,
    OutlierFencePolicy,
)
from phospho_roaster.fluidbed_reduce import FluidbedReduceService
from phospho_roaster.gypsum_feed_win import FluePacket


def _make_bed_packet(
    bed_id: str,
    dust: float,
    temp: float = 1085.0,
    conv: float = 0.915,
    seq: int = 1,
) -> FluePacket:
    return FluePacket(
        bed_id=bed_id,
        sensor_slot="S01",
        observed_ts_ms=10_000 + seq * 50,
        packet_seq=seq,
        so2_kpa=11.5,
        o2_kpa=6.1,
        bed_temp_c=temp,
        feed_tph=28.5,
        dust_mg_nm3=dust,
        conversion_ratio=conv,
    )


class TestFlueOutlierFence(unittest.TestCase):
    def setUp(self) -> None:
        self.fence = FlueOutlierFenceService(active_epoch=1, active_revision="rev-epoch-1")
        self.policy = OutlierFencePolicy(rule_epoch=1, revision_token="rev-epoch-1")
        self.reducer = FluidbedReduceService()

    def test_extreme_scores_avoid_overflow_and_underflow(self) -> None:
        probs_high, log_p_high = self.fence.normalize_extreme_scores(
            {"FB-1": 1200.0, "FB-2": 1201.5, "FB-3": 1198.0}
        )
        self.assertAlmostEqual(sum(probs_high.values()), 1.0, places=12)
        self.assertTrue(all(math.isfinite(v) for v in probs_high.values()))
        self.assertTrue(math.isfinite(log_p_high))

        probs_low, log_p_low = self.fence.normalize_extreme_scores(
            {"FB-1": -1200.0, "FB-2": -1202.0, "FB-3": -1199.0}
        )
        self.assertAlmostEqual(sum(probs_low.values()), 1.0, places=12)
        self.assertTrue(all(v > 0.0 and math.isfinite(v) for v in probs_low.values()))
        self.assertTrue(math.isfinite(log_p_low))

    def test_severe_dust_surge_quarantines_outlier_bed(self) -> None:
        packets = [
            _make_bed_packet("FB-01", dust=150.0, seq=1),
            _make_bed_packet("FB-02", dust=170.0, seq=2),
            _make_bed_packet("FB-03", dust=1250.0, conv=0.72, seq=3),
        ]
        red = self.reducer.reduce_packets(packets)
        report = self.fence.evaluate_reduction(red, self.policy)
        self.assertEqual(report.quarantined_beds, ("FB-03",))
        self.assertEqual(report.attenuation_map["FB-03"], 0.0)
        self.assertEqual(report.attenuation_map["FB-01"], 1.0)
        self.assertEqual(report.decisions["FB-03"].severity, "QUARANTINE")

    def test_moderate_dust_surge_attenuates_bed_weight(self) -> None:
        packets = [
            _make_bed_packet("FB-01", dust=160.0, seq=1),
            _make_bed_packet("FB-02", dust=560.0, seq=2),
            _make_bed_packet("FB-03", dust=180.0, seq=3),
        ]
        red = self.reducer.reduce_packets(packets)
        report = self.fence.evaluate_reduction(red, self.policy)
        self.assertEqual(report.quarantined_beds, ())
        att = report.attenuation_map["FB-02"]
        self.assertGreater(att, 0.15)
        self.assertLess(att, 1.0)
        self.assertEqual(report.decisions["FB-02"].severity, "ATTENUATED")

    def test_stale_policy_revision_is_rejected(self) -> None:
        packets = [_make_bed_packet("FB-01", dust=150.0, seq=1)]
        red = self.reducer.reduce_packets(packets)
        self.fence.sync_revision(epoch_id=3, revision_token="rev-epoch-3")
        with self.assertRaises(ValueError):
            self.fence.evaluate_reduction(red, self.policy)

    def test_stream_evaluation_matches_reduction_evaluation(self) -> None:
        packets = [
            _make_bed_packet("FB-01", dust=140.0, temp=1082.0, conv=0.91, seq=1),
            _make_bed_packet("FB-02", dust=620.0, temp=1092.0, conv=0.90, seq=2),
            _make_bed_packet("FB-03", dust=1180.0, temp=1110.0, conv=0.73, seq=3),
        ]
        red = self.reducer.reduce_packets(packets)
        from_red = self.fence.evaluate_reduction(red, self.policy)
        from_stream = self.fence.evaluate_packet_stream(packets, self.policy)
        self.assertEqual(from_red.quarantined_beds, from_stream.quarantined_beds)
        self.assertEqual(from_red.attenuation_map, from_stream.attenuation_map)

    def test_empty_reduction_returns_empty_report(self) -> None:
        red = self.reducer.reduce_packets([])
        report = self.fence.evaluate_reduction(red, self.policy)
        self.assertEqual(report.decisions, {})
        self.assertEqual(report.quarantined_beds, ())


if __name__ == "__main__":
    unittest.main()
