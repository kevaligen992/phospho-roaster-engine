"""Contracts for sulfur conversion model micro-batch gradient accumulation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class OptimizerConfig:
    """Hyperparameters governing micro-batch gradient clipping and thermal decay."""

    base_lr: float = 0.04
    thermal_decay_rate: float = 0.08
    weight_decay: float = 1e-4
    max_grad_norm: float = 1.5
    min_lr: float = 1e-4


@dataclass(frozen=True)
class KilnModelParams:
    """Linear sulfur conversion predictor weights fenced by epoch and revision token."""

    epoch_id: int
    revision_token: str
    step_index: int
    w_so2: float = 0.045
    w_o2: float = -0.025
    w_temp: float = 0.0005
    w_feed: float = 0.004
    bias: float = 0.35

    def as_vector(self) -> tuple[float, float, float, float, float]:
        return (self.w_so2, self.w_o2, self.w_temp, self.w_feed, self.bias)

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_id": self.epoch_id,
            "revision_token": self.revision_token,
            "step_index": self.step_index,
            "w_so2": round(self.w_so2, 10),
            "w_o2": round(self.w_o2, 10),
            "w_temp": round(self.w_temp, 10),
            "w_feed": round(self.w_feed, 10),
            "bias": round(self.bias, 10),
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> KilnModelParams:
        return cls(
            epoch_id=int(payload["epoch_id"]),
            revision_token=str(payload["revision_token"]),
            step_index=int(payload["step_index"]),
            w_so2=float(payload["w_so2"]),
            w_o2=float(payload["w_o2"]),
            w_temp=float(payload["w_temp"]),
            w_feed=float(payload["w_feed"]),
            bias=float(payload["bias"]),
        )


@dataclass(frozen=True)
class MicroGradBuffer:
    """Exact 1e9 integer-scaled micro-batch gradient accumulator."""

    epoch_id: int
    revision_token: str
    sample_count: int = 0
    weight_micro: int = 0
    grad_so2_micro: int = 0
    grad_o2_micro: int = 0
    grad_temp_micro: int = 0
    grad_feed_micro: int = 0
    grad_bias_micro: int = 0
    loss_sum_micro: int = 0

    def is_empty(self) -> bool:
        return self.sample_count <= 0 or self.weight_micro <= 0


@dataclass(frozen=True)
class OptimizerStepReceipt:
    """Audit record returned after applying or rejecting a micro-batch gradient step."""

    accepted: bool
    reason: str
    effective_lr: float
    raw_grad_norm: float
    clipped_grad_norm: float
    was_clipped: bool
    mean_squared_loss: float
    updated_params: KilnModelParams

    def to_dict(self) -> dict[str, Any]:
        return {
            "accepted": self.accepted,
            "reason": self.reason,
            "effective_lr": round(self.effective_lr, 8),
            "raw_grad_norm": round(self.raw_grad_norm, 9),
            "clipped_grad_norm": round(self.clipped_grad_norm, 9),
            "was_clipped": self.was_clipped,
            "mean_squared_loss": round(self.mean_squared_loss, 9),
            "updated_params": self.updated_params.to_dict(),
        }
