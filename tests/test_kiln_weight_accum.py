"""Unit tests for kiln_weight_accum micro-batch gradient accumulation and fencing."""

from __future__ import annotations

import unittest

from phospho_roaster.fluidbed_reduce import FluidbedReduceService
from phospho_roaster.gypsum_feed_win import FluePacket
from phospho_roaster.kiln_weight_accum import (
    KilnWeightAccumService,
    OptimizerConfig,
)


def _sample_rows() -> list[dict[str, float]]:
    return [
        {"so2_kpa": 11.2, "o2_kpa": 6.2, "bed_temp_c": 1082.0, "feed_tph": 28.1, "conversion_ratio": 0.905, "weight": 1.0},
        {"so2_kpa": 11.6, "o2_kpa": 6.0, "bed_temp_c": 1089.0, "feed_tph": 28.8, "conversion_ratio": 0.919, "weight": 1.0},
        {"so2_kpa": 11.9, "o2_kpa": 5.8, "bed_temp_c": 1094.0, "feed_tph": 29.4, "conversion_ratio": 0.928, "weight": 1.0},
        {"so2_kpa": 11.0, "o2_kpa": 6.4, "bed_temp_c": 1076.0, "feed_tph": 27.6, "conversion_ratio": 0.896, "weight": 1.0},
    ]


class TestKilnWeightAccum(unittest.TestCase):
    def setUp(self) -> None:
        self.svc = KilnWeightAccumService(
            OptimizerConfig(
                base_lr=0.05,
                thermal_decay_rate=0.1,
                weight_decay=1e-4,
                max_grad_norm=1.2,
            )
        )

    def test_micro_batch_accumulation_equals_full_batch_step(self) -> None:
        params = self.svc.initial_params(epoch_id=1, revision_token="rev-1")
        rows = _sample_rows()

        full_buf = self.svc.accumulate_samples(self.svc.empty_buffer(params), params, rows)
        full_step = self.svc.apply_accumulated_step(params, full_buf)

        micro_buf = self.svc.empty_buffer(params)
        for row in rows:
            part = self.svc.accumulate_samples(self.svc.empty_buffer(params), params, [row])
            micro_buf = self.svc.merge_buffers(micro_buf, part)
        micro_step = self.svc.apply_accumulated_step(params, micro_buf)

        self.assertEqual(micro_buf, full_buf)
        self.assertEqual(micro_step.updated_params, full_step.updated_params)
        self.assertTrue(full_step.accepted)

    def test_stale_revision_token_fencing(self) -> None:
        params_v1 = self.svc.initial_params(epoch_id=1, revision_token="rev-1")
        buf_v1 = self.svc.accumulate_samples(self.svc.empty_buffer(params_v1), params_v1, _sample_rows())
        params_v2 = self.svc.rebind_revision(params_v1, new_epoch_id=2, new_revision_token="rev-2")

        receipt = self.svc.apply_accumulated_step(params_v2, buf_v1)
        self.assertFalse(receipt.accepted)
        self.assertEqual(receipt.reason, "stale_revision_token_fenced")
        self.assertEqual(receipt.updated_params, params_v2)

        with self.assertRaises(ValueError):
            self.svc.accumulate_samples(
                self.svc.empty_buffer(params_v2),
                params_v2,
                _sample_rows(),
                source_epoch_id=1,
                source_revision_token="rev-1",
            )

    def test_gradient_norm_clipping_caps_extreme_residuals(self) -> None:
        tight = KilnWeightAccumService(OptimizerConfig(base_lr=0.05, max_grad_norm=0.25))
        params = tight.initial_params()
        extreme = [{"so2_kpa": 24.0, "o2_kpa": 1.0, "bed_temp_c": 1350.0, "feed_tph": 50.0, "conversion_ratio": 5.0}]
        buf = tight.accumulate_samples(tight.empty_buffer(params), params, extreme)
        receipt = tight.apply_accumulated_step(params, buf)
        self.assertTrue(receipt.accepted)
        self.assertTrue(receipt.was_clipped)
        self.assertGreater(receipt.raw_grad_norm, 0.25)
        self.assertAlmostEqual(receipt.clipped_grad_norm, 0.25, places=9)

    def test_thermal_step_decay_monotonically_decreases_lr(self) -> None:
        lr_0 = self.svc.compute_effective_lr(0)
        lr_5 = self.svc.compute_effective_lr(5)
        lr_20 = self.svc.compute_effective_lr(20)
        self.assertGreater(lr_0, lr_5)
        self.assertGreater(lr_5, lr_20)
        self.assertGreaterEqual(lr_20, self.svc.config.min_lr)

    def test_empty_gradient_buffer_is_safely_rejected(self) -> None:
        params = self.svc.initial_params()
        empty = self.svc.empty_buffer(params)
        receipt = self.svc.apply_accumulated_step(params, empty)
        self.assertFalse(receipt.accepted)
        self.assertEqual(receipt.reason, "empty_gradient_buffer")

    def test_accumulate_from_canonical_reduction_reduces_loss(self) -> None:
        reducer = FluidbedReduceService()
        packets = [
            FluePacket("FB-1", "S01", 10_000, 1, 11.4, 6.1, 1085.0, 28.4, 140.0, 0.915),
            FluePacket("FB-2", "S01", 10_100, 2, 11.7, 5.9, 1091.0, 29.0, 150.0, 0.924),
        ]
        red = reducer.reduce_packets(packets)
        params = self.svc.initial_params()
        pred_before = self.svc.predict_conversion(params, 11.55, 6.0, 1088.0, 28.7)
        buf = self.svc.accumulate_from_reduction(self.svc.empty_buffer(params), params, red)
        step = self.svc.apply_accumulated_step(params, buf)
        pred_after = self.svc.predict_conversion(step.updated_params, 11.55, 6.0, 1088.0, 28.7)
        self.assertLess(abs(pred_after - 0.9195), abs(pred_before - 0.9195))


if __name__ == "__main__":
    unittest.main()
