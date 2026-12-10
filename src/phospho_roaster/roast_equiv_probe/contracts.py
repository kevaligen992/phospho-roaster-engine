"""Contracts for multi-topology parity verification and memory scaling probes."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class TopologyRunResult:
    """Captured numerical reduction and model weight outcome for one topology."""

    topology_name: str
    active_count: int
    canonical_digest: str
    mean_conversion_ratio: float
    mean_so2_kpa: float
    mean_bed_temp_c: float
    temp_variance: float
    post_step_vector: tuple[float, float, float, float, float]

    def to_dict(self) -> dict[str, Any]:
        return {
            "topology_name": self.topology_name,
            "active_count": self.active_count,
            "canonical_digest": self.canonical_digest,
            "mean_conversion_ratio": round(self.mean_conversion_ratio, 12),
            "mean_so2_kpa": round(self.mean_so2_kpa, 12),
            "mean_bed_temp_c": round(self.mean_bed_temp_c, 12),
            "temp_variance": round(self.temp_variance, 12),
            "post_step_vector": [round(v, 12) for v in self.post_step_vector],
        }


@dataclass(frozen=True)
class TopologyParityReport:
    """Parity verification summary comparing single/micro/full/shuffled/shard/padded runs."""

    all_passed: bool
    reference_digest: str
    max_metric_drift: float
    max_weight_drift: float
    runs: tuple[TopologyRunResult, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "all_passed": self.all_passed,
            "reference_digest": self.reference_digest,
            "max_metric_drift": self.max_metric_drift,
            "max_weight_drift": self.max_weight_drift,
            "runs": [run.to_dict() for run in self.runs],
        }


@dataclass(frozen=True)
class FaultReplayReport:
    """Structured results from replaying concurrency, revision, and retraction faults."""

    stale_gradient_rejected: bool
    stale_fence_policy_rejected: bool
    duplicate_batch_deduped: bool
    retraction_zero_drift: bool
    rollback_isolated_downstream: bool
    all_passed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "stale_gradient_rejected": self.stale_gradient_rejected,
            "stale_fence_policy_rejected": self.stale_fence_policy_rejected,
            "duplicate_batch_deduped": self.duplicate_batch_deduped,
            "retraction_zero_drift": self.retraction_zero_drift,
            "rollback_isolated_downstream": self.rollback_isolated_downstream,
            "all_passed": self.all_passed,
        }


@dataclass(frozen=True)
class MemoryProbePoint:
    """Single scale measurement point captured via tracemalloc."""

    item_count: int
    elapsed_ms: float
    peak_memory_kb: float
    bytes_per_item: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "item_count": self.item_count,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "peak_memory_kb": round(self.peak_memory_kb, 3),
            "bytes_per_item": round(self.bytes_per_item, 2),
        }


@dataclass(frozen=True)
class MemoryProbeReport:
    """Linearity and throughput verification report across increasing stream sizes."""

    linear_memory_ok: bool
    peak_ratio_large_to_small: float
    points: tuple[MemoryProbePoint, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "linear_memory_ok": self.linear_memory_ok,
            "peak_ratio_large_to_small": round(self.peak_ratio_large_to_small, 3),
            "points": [pt.to_dict() for pt in self.points],
        }


@dataclass(frozen=True)
class DedupReplayReport:
    """核查单汇总: replay verification of dedup adjudication across fault scenarios."""

    idempotent_replay_ok: bool
    content_conflict_ok: bool
    overlap_not_double_counted: bool
    split_whole_alignment_ok: bool
    strategy_adjudication_ok: bool
    extreme_temp_stress_ok: bool
    concurrency_ok: bool
    conflict_detail: dict[str, Any]
    whole_active_count: int
    split_active_count: int
    stress_baseline_p95_ms: float
    stress_full_history_p95_ms: float
    stress_peak_memory_kb: float
    stress_registry_points: int
    concurrent_threads: int
    audit_samples: tuple[dict[str, Any], ...]
    all_passed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "idempotent_replay_ok": self.idempotent_replay_ok,
            "content_conflict_ok": self.content_conflict_ok,
            "overlap_not_double_counted": self.overlap_not_double_counted,
            "split_whole_alignment_ok": self.split_whole_alignment_ok,
            "strategy_adjudication_ok": self.strategy_adjudication_ok,
            "extreme_temp_stress_ok": self.extreme_temp_stress_ok,
            "concurrency_ok": self.concurrency_ok,
            "conflict_detail": self.conflict_detail,
            "whole_active_count": self.whole_active_count,
            "split_active_count": self.split_active_count,
            "stress_baseline_p95_ms": round(self.stress_baseline_p95_ms, 3),
            "stress_full_history_p95_ms": round(self.stress_full_history_p95_ms, 3),
            "stress_peak_memory_kb": round(self.stress_peak_memory_kb, 3),
            "stress_registry_points": self.stress_registry_points,
            "concurrent_threads": self.concurrent_threads,
            "audit_samples": [dict(item) for item in self.audit_samples],
            "all_passed": self.all_passed,
        }
