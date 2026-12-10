"""Causal window ingestion and mask isolation service for fluidized-bed streams."""

from __future__ import annotations

from collections import defaultdict
from typing import Iterable, Sequence

from .contracts import (
    BedIntakeStats,
    FeedWindowPolicy,
    FluePacket,
    RejectedPacketRecord,
    SanitizedBedBatch,
)


class GypsumFeedWindowService:
    """Filters future leakage, purge cycles, padding sentinels, and sorts canonically."""

    def __init__(self, default_lookback_ms: int = 3_600_000) -> None:
        self._default_lookback_ms = max(0, int(default_lookback_ms))

    def build_policy(
        self,
        window_cutoff_ms: int,
        lookback_ms: int | None = None,
        dedupe_by_canonical_key: bool = True,
    ) -> FeedWindowPolicy:
        resolved = self._default_lookback_ms if lookback_ms is None else max(0, int(lookback_ms))
        return FeedWindowPolicy(
            window_cutoff_ms=int(window_cutoff_ms),
            lookback_ms=resolved,
            dedupe_by_canonical_key=dedupe_by_canonical_key,
        )

    def ingest_packets(
        self,
        packets: Iterable[FluePacket],
        policy: FeedWindowPolicy,
    ) -> SanitizedBedBatch:
        raw_list = list(packets)
        lower_bound = policy.lower_bound_ms()
        active: list[FluePacket] = []
        rejected: list[RejectedPacketRecord] = []
        counters: dict[str, dict[str, int]] = defaultdict(
            lambda: {
                "total_seen": 0, "active_count": 0, "masked_count": 0,
                "future_rejected": 0, "expired_rejected": 0,
                "invalid_rejected": 0, "duplicate_dropped": 0,
            }
        )

        # Canonicalize incoming order before dedupe so resolution is arrival-order invariant.
        indexed = sorted(
            enumerate(raw_list),
            key=lambda pair: (*pair[1].canonical_key(), pair[0]),
        )

        seen_keys: set[tuple[str, str, int, int]] = set()
        for _, pkt in indexed:
            bucket = counters[pkt.bed_id]
            bucket["total_seen"] += 1

            rejection = self._evaluate_packet(pkt, policy, lower_bound)
            if rejection is not None:
                reason, bucket_key = rejection
                bucket[bucket_key] += 1
                rejected.append(
                    RejectedPacketRecord(
                        pkt.bed_id, pkt.sensor_slot, pkt.observed_ts_ms, pkt.packet_seq, reason
                    )
                )
                continue

            ckey = pkt.canonical_key()
            if policy.dedupe_by_canonical_key and ckey in seen_keys:
                bucket["duplicate_dropped"] += 1
                rejected.append(
                    RejectedPacketRecord(
                        pkt.bed_id, pkt.sensor_slot, pkt.observed_ts_ms, pkt.packet_seq,
                        "duplicate_canonical_key",
                    )
                )
                continue

            seen_keys.add(ckey)
            bucket["active_count"] += 1
            active.append(pkt)

        active.sort(key=lambda item: item.canonical_key())
        rejected.sort(
            key=lambda r: (r.bed_id, r.sensor_slot, r.observed_ts_ms, r.packet_seq, r.reason)
        )

        per_bed_stats = {
            bed_id: BedIntakeStats(bed_id=bed_id, **vals)
            for bed_id, vals in sorted(counters.items())
        }
        return SanitizedBedBatch(
            window_cutoff_ms=policy.window_cutoff_ms,
            active_packets=tuple(active),
            rejected_records=tuple(rejected),
            per_bed_stats=per_bed_stats,
            total_input=len(raw_list),
        )

    def ingest_dicts(
        self,
        raw_packets: Sequence[dict[str, object]],
        policy: FeedWindowPolicy,
    ) -> SanitizedBedBatch:
        return self.ingest_packets((FluePacket.from_dict(item) for item in raw_packets), policy)

    def partition_micro_batches(
        self,
        packets: Sequence[FluePacket],
        batch_sizes: Sequence[int],
    ) -> list[tuple[FluePacket, ...]]:
        if not packets:
            return []
        clean_sizes = [max(1, int(size)) for size in batch_sizes if int(size) > 0] or [len(packets)]
        partitions: list[tuple[FluePacket, ...]] = []
        cursor, idx, total = 0, 0, len(packets)
        while cursor < total:
            step = clean_sizes[idx % len(clean_sizes)]
            partitions.append(tuple(packets[cursor : cursor + step]))
            cursor += step
            idx += 1
        return partitions

    def merge_sanitized_batches(
        self,
        batches: Sequence[SanitizedBedBatch],
        policy: FeedWindowPolicy,
    ) -> SanitizedBedBatch:
        combined = [pkt for batch in batches for pkt in batch.active_packets]
        return self.ingest_packets(combined, policy)

    def _evaluate_packet(
        self,
        pkt: FluePacket,
        policy: FeedWindowPolicy,
        lower_bound: int,
    ) -> tuple[str, str] | None:
        if not pkt.bed_id:
            return ("empty_bed_id", "invalid_rejected")
        if pkt.is_padding:
            return ("padding_sentinel", "masked_count")
        if pkt.purge_flag:
            return ("purge_cycle_masked", "masked_count")
        if not pkt.has_finite_metrics():
            return ("non_finite_metric", "invalid_rejected")
        if pkt.mask_weight <= policy.min_mask_weight:
            return ("zero_or_negative_mask_weight", "masked_count")
        if pkt.observed_ts_ms > policy.window_cutoff_ms:
            return ("causal_horizon_future_packet", "future_rejected")
        if pkt.observed_ts_ms < lower_bound:
            return ("window_lookback_expired", "expired_rejected")
        if not (policy.min_valid_temp_c <= pkt.bed_temp_c <= policy.max_valid_temp_c):
            return ("thermal_range_violation", "invalid_rejected")
        if not policy.allow_negative_conversion and pkt.conversion_ratio < 0.0:
            return ("negative_conversion_ratio", "invalid_rejected")
        if pkt.feed_tph < 0.0 or pkt.so2_kpa < 0.0 or pkt.o2_kpa < 0.0:
            return ("negative_physical_reading", "invalid_rejected")
        return None
