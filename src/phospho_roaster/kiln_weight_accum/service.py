"""Micro-batch gradient accumulator with norm clipping, thermal decay, and fencing."""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_EVEN
import math
from typing import Iterable, Mapping

from phospho_roaster.fluidbed_reduce.contracts import MICRO_UNIT_SCALE, CanonicalRoastReduction

from .contracts import KilnModelParams, MicroGradBuffer, OptimizerConfig, OptimizerStepReceipt

GRAD_SCALE_DEC = Decimal(MICRO_UNIT_SCALE)
SO2_SCALE, O2_SCALE = Decimal("12.0"), Decimal("8.0")
TEMP_BASE, TEMP_SCALE, FEED_SCALE = Decimal("1080.0"), Decimal("50.0"), Decimal("30.0")


def _quantize_grad(value: Decimal) -> int:
    return int((value * GRAD_SCALE_DEC).to_integral_value(rounding=ROUND_HALF_EVEN))


class KilnWeightAccumService:
    """Accumulates exact micro-batch sulfur conversion gradients with epoch fencing."""

    def __init__(self, config: OptimizerConfig | None = None) -> None:
        self._config = config or OptimizerConfig()

    @property
    def config(self) -> OptimizerConfig:
        return self._config

    def initial_params(self, epoch_id: int = 1, revision_token: str = "rev-epoch-1") -> KilnModelParams:
        return KilnModelParams(epoch_id=int(epoch_id), revision_token=str(revision_token), step_index=0)

    def empty_buffer(self, params: KilnModelParams) -> MicroGradBuffer:
        return MicroGradBuffer(epoch_id=params.epoch_id, revision_token=params.revision_token)

    def predict_conversion(
        self, params: KilnModelParams, so2_kpa: float, o2_kpa: float, bed_temp_c: float, feed_tph: float
    ) -> float:
        x_s, x_o, x_t, x_f = self._normalize_inputs(
            Decimal(str(so2_kpa)), Decimal(str(o2_kpa)), Decimal(str(bed_temp_c)), Decimal(str(feed_tph))
        )
        return float(
            Decimal(str(params.w_so2)) * x_s + Decimal(str(params.w_o2)) * x_o
            + Decimal(str(params.w_temp)) * x_t + Decimal(str(params.w_feed)) * x_f
            + Decimal(str(params.bias))
        )

    def accumulate_samples(
        self,
        buffer: MicroGradBuffer,
        params: KilnModelParams,
        samples: Iterable[Mapping[str, float]],
        source_epoch_id: int | None = None,
        source_revision_token: str | None = None,
    ) -> MicroGradBuffer:
        eff_epoch = params.epoch_id if source_epoch_id is None else int(source_epoch_id)
        eff_rev = params.revision_token if source_revision_token is None else str(source_revision_token)
        self._assert_revision_match(params, eff_epoch, eff_rev)
        self._assert_revision_match(params, buffer.epoch_id, buffer.revision_token)

        w_s, w_o = Decimal(str(params.w_so2)), Decimal(str(params.w_o2))
        w_t, w_f, bias = Decimal(str(params.w_temp)), Decimal(str(params.w_feed)), Decimal(str(params.bias))
        cnt, w_m = buffer.sample_count, buffer.weight_micro
        g_s, g_o, g_t = buffer.grad_so2_micro, buffer.grad_o2_micro, buffer.grad_temp_micro
        g_f, g_b, l_sum = buffer.grad_feed_micro, buffer.grad_bias_micro, buffer.loss_sum_micro

        for row in samples:
            weight = Decimal(str(row.get("weight", 1.0)))
            if weight <= 0:
                continue
            x_s, x_o, x_t, x_f = self._normalize_inputs(
                Decimal(str(row["so2_kpa"])), Decimal(str(row["o2_kpa"])),
                Decimal(str(row["bed_temp_c"])), Decimal(str(row["feed_tph"])),
            )
            err = (w_s * x_s + w_o * x_o + w_t * x_t + w_f * x_f + bias) - Decimal(str(row["conversion_ratio"]))
            two_w_err = Decimal("2") * weight * err
            cnt += 1
            w_m += _quantize_grad(weight)
            g_s += _quantize_grad(two_w_err * x_s)
            g_o += _quantize_grad(two_w_err * x_o)
            g_t += _quantize_grad(two_w_err * x_t)
            g_f += _quantize_grad(two_w_err * x_f)
            g_b += _quantize_grad(two_w_err)
            l_sum += _quantize_grad(weight * err * err)

        return MicroGradBuffer(buffer.epoch_id, buffer.revision_token, cnt, w_m, g_s, g_o, g_t, g_f, g_b, l_sum)

    def accumulate_from_reduction(
        self,
        buffer: MicroGradBuffer,
        params: KilnModelParams,
        reduction: CanonicalRoastReduction,
        source_epoch_id: int | None = None,
        source_revision_token: str | None = None,
    ) -> MicroGradBuffer:
        rows = [
            {
                "so2_kpa": ledger.mean_so2_kpa,
                "o2_kpa": ledger.mean_o2_kpa,
                "bed_temp_c": ledger.mean_bed_temp_c,
                "feed_tph": ledger.mean_feed_tph,
                "conversion_ratio": ledger.mean_conversion_ratio,
                "weight": float(Decimal(ledger.accumulator.weight_micro) / GRAD_SCALE_DEC),
            }
            for bid in sorted(reduction.per_bed_ledgers)
            for ledger in (reduction.per_bed_ledgers[bid],)
            if not ledger.accumulator.is_empty()
        ]
        return self.accumulate_samples(buffer, params, rows, source_epoch_id, source_revision_token)

    def merge_buffers(self, left: MicroGradBuffer, right: MicroGradBuffer) -> MicroGradBuffer:
        if left.epoch_id != right.epoch_id or left.revision_token != right.revision_token:
            raise ValueError("cannot merge gradient buffers from different policy revisions")
        return MicroGradBuffer(
            epoch_id=left.epoch_id,
            revision_token=left.revision_token,
            sample_count=left.sample_count + right.sample_count,
            weight_micro=left.weight_micro + right.weight_micro,
            grad_so2_micro=left.grad_so2_micro + right.grad_so2_micro,
            grad_o2_micro=left.grad_o2_micro + right.grad_o2_micro,
            grad_temp_micro=left.grad_temp_micro + right.grad_temp_micro,
            grad_feed_micro=left.grad_feed_micro + right.grad_feed_micro,
            grad_bias_micro=left.grad_bias_micro + right.grad_bias_micro,
            loss_sum_micro=left.loss_sum_micro + right.loss_sum_micro,
        )

    def apply_accumulated_step(self, params: KilnModelParams, buffer: MicroGradBuffer) -> OptimizerStepReceipt:
        if buffer.epoch_id != params.epoch_id or buffer.revision_token != params.revision_token:
            return OptimizerStepReceipt(False, "stale_revision_token_fenced", 0.0, 0.0, 0.0, False, 0.0, params)
        if buffer.is_empty():
            return OptimizerStepReceipt(False, "empty_gradient_buffer", 0.0, 0.0, 0.0, False, 0.0, params)

        w_dec = Decimal(buffer.weight_micro)
        wd = self._config.weight_decay
        grads = [
            float(Decimal(buffer.grad_so2_micro) / w_dec) + wd * params.w_so2,
            float(Decimal(buffer.grad_o2_micro) / w_dec) + wd * params.w_o2,
            float(Decimal(buffer.grad_temp_micro) / w_dec) + wd * params.w_temp,
            float(Decimal(buffer.grad_feed_micro) / w_dec) + wd * params.w_feed,
            float(Decimal(buffer.grad_bias_micro) / w_dec),
        ]
        mean_loss = float(Decimal(buffer.loss_sum_micro) / w_dec)
        raw_norm = math.sqrt(math.fsum(g * g for g in grads))
        was_clipped = raw_norm > self._config.max_grad_norm and raw_norm > 0.0
        clip_ratio = (self._config.max_grad_norm / raw_norm) if was_clipped else 1.0
        clipped = [g * clip_ratio for g in grads]
        lr = self.compute_effective_lr(params.step_index)

        next_params = KilnModelParams(
            epoch_id=params.epoch_id,
            revision_token=params.revision_token,
            step_index=params.step_index + 1,
            w_so2=params.w_so2 - lr * clipped[0],
            w_o2=params.w_o2 - lr * clipped[1],
            w_temp=params.w_temp - lr * clipped[2],
            w_feed=params.w_feed - lr * clipped[3],
            bias=params.bias - lr * clipped[4],
        )
        return OptimizerStepReceipt(True, "applied", lr, raw_norm, raw_norm * clip_ratio, was_clipped, mean_loss, next_params)

    def compute_effective_lr(self, step_index: int) -> float:
        decayed = self._config.base_lr / (1.0 + self._config.thermal_decay_rate * max(0, int(step_index)))
        return max(self._config.min_lr, decayed)

    def rebind_revision(self, params: KilnModelParams, new_epoch_id: int, new_revision_token: str) -> KilnModelParams:
        return KilnModelParams(
            int(new_epoch_id), str(new_revision_token), params.step_index,
            params.w_so2, params.w_o2, params.w_temp, params.w_feed, params.bias,
        )

    def _normalize_inputs(
        self, so2_kpa: Decimal, o2_kpa: Decimal, bed_temp_c: Decimal, feed_tph: Decimal
    ) -> tuple[Decimal, Decimal, Decimal, Decimal]:
        return (so2_kpa / SO2_SCALE, o2_kpa / O2_SCALE, (bed_temp_c - TEMP_BASE) / TEMP_SCALE, feed_tph / FEED_SCALE)

    def _assert_revision_match(self, params: KilnModelParams, epoch_id: int, revision_token: str) -> None:
        if epoch_id != params.epoch_id or revision_token != params.revision_token:
            raise ValueError(
                f"revision mismatch: active=({params.epoch_id}, {params.revision_token}) "
                f"vs incoming=({epoch_id}, {revision_token})"
            )
