"""Multi-topology numerical equivalence verifier and tracemalloc scaling probe."""

from __future__ import annotations

import random
import time
import tracemalloc
from typing import Sequence

from phospho_roaster.flue_outlier_fence import FlueOutlierFenceService, OutlierFencePolicy
from phospho_roaster.fluidbed_reduce import CanonicalRoastReduction, FluidbedReduceService
from phospho_roaster.gypsum_feed_win import FeedWindowPolicy, FluePacket, GypsumFeedWindowService
from phospho_roaster.kiln_weight_accum import KilnWeightAccumService, OptimizerConfig
from phospho_roaster.roast_wal_vault import RoastWalVaultService, VaultConflictError
from phospho_roaster.sulfur_scale_align import SulfurScaleAlignService

from .contracts import (
    FaultReplayReport,
    MemoryProbePoint,
    MemoryProbeReport,
    TopologyParityReport,
    TopologyRunResult,
)


class RoastEquivProbeService:
    """Verifies exact parity across topologies, fault scenarios, and memory scaling."""

    def __init__(self) -> None:
        self._intake = GypsumFeedWindowService()
        self._scaler = SulfurScaleAlignService()
        self._reducer = FluidbedReduceService()
        self._optimizer = KilnWeightAccumService(OptimizerConfig())

    def synthesize_stream(
        self, item_count: int, base_ts_ms: int = 1765280000000, bed_count: int = 4, seed: int = 9802
    ) -> tuple[list[FluePacket], int]:
        rng = random.Random(seed)
        packets: list[FluePacket] = []
        cutoff = base_ts_ms + item_count * 500
        for idx in range(item_count):
            b_idx = (idx % max(1, bed_count)) + 1
            temp_c = round(1078.0 + b_idx * 3.1 + rng.uniform(-6.5, 6.5), 3)
            so2 = round(11.1 + b_idx * 0.18 + rng.uniform(-0.35, 0.35), 4)
            o2 = round(6.2 - b_idx * 0.08 + rng.uniform(-0.2, 0.2), 4)
            feed = round(28.0 + b_idx * 0.35 + rng.uniform(-0.6, 0.6), 3)
            dust = round(145.0 + rng.uniform(-25.0, 45.0), 2)
            conv = round(min(0.98, max(0.75, 0.89 + 0.008 * (so2 - 10.5) + 0.0007 * (temp_c - 1075.0))), 5)
            packets.append(
                FluePacket(
                    f"FB-ZONE-{b_idx:02d}", f"S{(idx % 3) + 1:02d}", base_ts_ms + idx * 450,
                    idx + 1, so2, o2, temp_c, feed, dust, conv, 1.0, False, False,
                )
            )
        return packets, cutoff

    def verify_topology_parity(
        self, packets: Sequence[FluePacket], window_cutoff_ms: int, seed: int = 42
    ) -> TopologyParityReport:
        policy = FeedWindowPolicy(window_cutoff_ms=window_cutoff_ms, lookback_ms=86_400_000)
        shuffled = list(packets)
        random.Random(seed).shuffle(shuffled)
        grouped: dict[str, list[FluePacket]] = {}
        for pkt in packets:
            grouped.setdefault(pkt.bed_id, []).append(pkt)

        topologies = (
            ("full_batch", [tuple(packets)]),
            ("single_item", [(pkt,) for pkt in packets]),
            ("micro_batch", self._intake.partition_micro_batches(packets, [2, 3, 5, 1])),
            ("shuffled", self._intake.partition_micro_batches(shuffled, [4, 2, 3])),
            ("multi_bed_shard", [tuple(grouped[bid]) for bid in sorted(grouped)]),
            ("padded_purge", self._intake.partition_micro_batches(self._inject_masked_decoys(packets, window_cutoff_ms), [3, 4])),
        )
        runs = tuple(self._execute_topology(name, chunks, policy) for name, chunks in topologies)
        ref = runs[0]
        max_m_drift = max(
            max(
                abs(r.mean_conversion_ratio - ref.mean_conversion_ratio),
                abs(r.mean_so2_kpa - ref.mean_so2_kpa),
                abs(r.mean_bed_temp_c - ref.mean_bed_temp_c),
                abs(r.temp_variance - ref.temp_variance),
            )
            for r in runs[1:]
        )
        max_w_drift = max(
            max(abs(a - b) for a, b in zip(r.post_step_vector, ref.post_step_vector))
            for r in runs[1:]
        )
        digests_ok = all(r.canonical_digest == ref.canonical_digest and r.active_count == ref.active_count for r in runs[1:])
        return TopologyParityReport(digests_ok and max_m_drift <= 1e-12 and max_w_drift <= 1e-12, ref.canonical_digest, max_m_drift, max_w_drift, runs)

    def run_fault_replay(self) -> FaultReplayReport:
        vault = RoastWalVaultService(":memory:")
        fence = FlueOutlierFenceService(active_epoch=1, active_revision="rev-epoch-1")
        try:
            pkts_a, cut_a = self.synthesize_stream(8, base_ts_ms=1765280000000, seed=101)
            pkts_b, cut_b = self.synthesize_stream(6, base_ts_ms=1765280100000, seed=202)
            red_a = self._reducer.reduce_packets(self._intake.ingest_packets(pkts_a, FeedWindowPolicy(cut_a)).active_packets)
            red_b = self._reducer.reduce_packets(self._intake.ingest_packets(pkts_b, FeedWindowPolicy(cut_b)).active_packets)

            ep1 = vault.get_active_epoch()
            buf_a = self._optimizer.accumulate_from_reduction(self._optimizer.empty_buffer(ep1.params), ep1.params, red_a)
            step_a = self._optimizer.apply_accumulated_step(ep1.params, buf_a)
            commit_a = vault.commit_batch("fault-batch-a", ep1.epoch_id, ep1.revision_token, red_a, step_a.updated_params)

            dup = vault.commit_batch("fault-batch-a", ep1.epoch_id, ep1.revision_token, red_a, step_a.updated_params)
            ep_dup = vault.get_active_epoch()
            dup_ok = dup.duplicate and ep_dup.active_packet_count == red_a.total_accumulator.active_count

            stale_grad = self._optimizer.apply_accumulated_step(ep_dup.params, buf_a)
            stale_grad_ok = (not stale_grad.accepted) and stale_grad.reason == "stale_revision_token_fenced"

            fence.sync_revision(ep_dup.epoch_id, ep_dup.revision_token)
            stale_fence_ok = False
            try:
                fence.evaluate_reduction(red_b, OutlierFencePolicy(ep1.epoch_id, ep1.revision_token))
            except ValueError:
                stale_fence_ok = True

            buf_b = self._optimizer.accumulate_from_reduction(self._optimizer.empty_buffer(ep_dup.params), ep_dup.params, red_b)
            step_b = self._optimizer.apply_accumulated_step(ep_dup.params, buf_b)
            vault.commit_batch("fault-batch-b", ep_dup.epoch_id, ep_dup.revision_token, red_b, step_b.updated_params)
            ep_b = vault.get_active_epoch()
            retract = vault.retract_batch("fault-batch-b", ep_b.epoch_id, ep_b.revision_token)
            retract_ok = retract.remaining_accumulator == red_a.total_accumulator

            rb = vault.rollback_to_epoch(ep1.epoch_id)
            fence.sync_revision(rb.new_active_epoch_id, rb.new_revision_token)
            stale_commit_blocked = False
            try:
                vault.commit_batch("fault-stale-rb", commit_a.epoch_id, commit_a.revision_token, red_b, step_b.updated_params)
            except VaultConflictError:
                stale_commit_blocked = True
            stale_opt_rb = self._optimizer.apply_accumulated_step(rb.restored_params, buf_b)
            rb_ok = stale_commit_blocked and (not stale_opt_rb.accepted) and rb.restored_accumulator.active_count == 0

            checks = (stale_grad_ok, stale_fence_ok, dup_ok, retract_ok, rb_ok)
            return FaultReplayReport(*checks, all(checks))
        finally:
            vault.close()

    def run_memory_probe(
        self, scales: Sequence[int] = (40, 120, 360), chunk_size: int = 32
    ) -> MemoryProbeReport:
        points: list[MemoryProbePoint] = []
        was_tracing = tracemalloc.is_tracing()
        if not was_tracing:
            tracemalloc.start()
        try:
            for count in scales:
                n = max(16, int(count))
                stream, cutoff = self.synthesize_stream(n, seed=7700 + n)
                policy = FeedWindowPolicy(window_cutoff_ms=cutoff, lookback_ms=86_400_000)
                tracemalloc.reset_peak()
                t0 = time.perf_counter()
                running = None
                for idx in range(0, len(stream), max(1, int(chunk_size))):
                    san = self._intake.ingest_packets(stream[idx : idx + chunk_size], policy)
                    red = self._reducer.reduce_packets(san.active_packets)
                    running = red.total_accumulator if running is None else self._reducer.combine(running, red.total_accumulator)
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                _, peak_bytes = tracemalloc.get_traced_memory()
                points.append(MemoryProbePoint(n, elapsed_ms, peak_bytes / 1024.0, peak_bytes / max(1, n)))
        finally:
            if not was_tracing and tracemalloc.is_tracing():
                tracemalloc.stop()

        scale_factor = max(1.0, points[-1].item_count / max(1, points[0].item_count))
        peak_ratio = points[-1].peak_memory_kb / max(1e-6, points[0].peak_memory_kb)
        return MemoryProbeReport(peak_ratio <= (scale_factor * 1.6 + 1.0), peak_ratio, tuple(points))

    def _execute_topology(
        self, name: str, chunks: Sequence[tuple[FluePacket, ...]], policy: FeedWindowPolicy
    ) -> TopologyRunResult:
        partials: list[CanonicalRoastReduction] = []
        base_params = self._optimizer.initial_params(epoch_id=1, revision_token="rev-parity-1")
        merged_buf = self._optimizer.empty_buffer(base_params)
        for chunk in chunks:
            san = self._intake.ingest_packets(chunk, policy)
            self._scaler.align_packets(san.active_packets)
            partials.append(self._reducer.reduce_packets(san.active_packets))
            rows = [
                {
                    "so2_kpa": p.so2_kpa, "o2_kpa": p.o2_kpa, "bed_temp_c": p.bed_temp_c,
                    "feed_tph": p.feed_tph, "conversion_ratio": p.conversion_ratio, "weight": p.mask_weight,
                }
                for p in san.active_packets
            ]
            merged_buf = self._optimizer.merge_buffers(
                merged_buf, self._optimizer.accumulate_samples(self._optimizer.empty_buffer(base_params), base_params, rows)
            )
        merged_red = self._reducer.merge_reductions(partials)
        step = self._optimizer.apply_accumulated_step(base_params, merged_buf)
        return TopologyRunResult(
            name, merged_red.total_accumulator.active_count, merged_red.canonical_digest,
            merged_red.mean_conversion_ratio, merged_red.mean_so2_kpa,
            merged_red.mean_bed_temp_c, merged_red.temp_variance, step.updated_params.as_vector(),
        )

    def _inject_masked_decoys(self, packets: Sequence[FluePacket], window_cutoff_ms: int) -> list[FluePacket]:
        out: list[FluePacket] = []
        for idx, pkt in enumerate(packets):
            out.append(pkt)
            if idx % 2 == 0:
                out.append(FluePacket(pkt.bed_id, "PAD", pkt.observed_ts_ms, 900_000 + idx, 88.8, 88.8, 1490.0, 77.0, 9999.0, 0.1, 1.0, False, True))
            if idx % 3 == 0:
                out.append(FluePacket(pkt.bed_id, "PURGE", pkt.observed_ts_ms, 950_000 + idx, 0.0, 20.9, 910.0, 0.0, 12.0, 0.0, 0.0, True, False))
        out.append(FluePacket("FB-FUTURE-99", "S99", window_cutoff_ms + 15_000, 999_999, 18.5, 2.1, 1180.0, 42.0, 50.0, 0.99, 1.0, False, False))
        return out
