"""Unit tests for roast_equiv_probe multi-topology parity and memory scaling."""

from __future__ import annotations

import unittest

from phospho_roaster.roast_equiv_probe import RoastEquivProbeService


class TestRoastEquivProbe(unittest.TestCase):
    def setUp(self) -> None:
        self.probe = RoastEquivProbeService()

    def test_six_topology_parity_passes_exactly(self) -> None:
        packets, cutoff = self.probe.synthesize_stream(24, seed=9802)
        report = self.probe.verify_topology_parity(packets, cutoff, seed=13)
        self.assertTrue(report.all_passed)
        self.assertEqual(len(report.runs), 6)
        self.assertLessEqual(report.max_metric_drift, 1e-12)
        self.assertLessEqual(report.max_weight_drift, 1e-12)
        digests = {run.canonical_digest for run in report.runs}
        self.assertEqual(len(digests), 1)

    def test_fault_replay_passes_all_five_checks(self) -> None:
        report = self.probe.run_fault_replay()
        self.assertTrue(report.stale_gradient_rejected)
        self.assertTrue(report.stale_fence_policy_rejected)
        self.assertTrue(report.duplicate_batch_deduped)
        self.assertTrue(report.retraction_zero_drift)
        self.assertTrue(report.rollback_isolated_downstream)
        self.assertTrue(report.all_passed)

    def test_linear_memory_scaling_probe(self) -> None:
        report = self.probe.run_memory_probe(scales=(40, 120, 360), chunk_size=30)
        self.assertEqual(len(report.points), 3)
        self.assertTrue(report.linear_memory_ok)
        for point in report.points:
            self.assertGreater(point.peak_memory_kb, 0.0)
            self.assertGreaterEqual(point.elapsed_ms, 0.0)

    def test_stream_synthesis_is_deterministic_for_fixed_seed(self) -> None:
        p1, c1 = self.probe.synthesize_stream(15, seed=77)
        p2, c2 = self.probe.synthesize_stream(15, seed=77)
        self.assertEqual(c1, c2)
        self.assertEqual(p1, p2)

    def test_parity_report_serialization_contains_all_topologies(self) -> None:
        packets, cutoff = self.probe.synthesize_stream(12, seed=99)
        payload = self.probe.verify_topology_parity(packets, cutoff).to_dict()
        names = [item["topology_name"] for item in payload["runs"]]
        self.assertEqual(
            names,
            ["full_batch", "single_item", "micro_batch", "shuffled", "multi_bed_shard", "padded_purge"],
        )

    def test_parity_holds_with_single_bed_topology(self) -> None:
        packets, cutoff = self.probe.synthesize_stream(10, bed_count=1, seed=55)
        report = self.probe.verify_topology_parity(packets, cutoff, seed=9)
        self.assertTrue(report.all_passed)
        self.assertEqual(report.runs[0].active_count, 10)


if __name__ == "__main__":
    unittest.main()
