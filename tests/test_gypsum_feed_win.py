"""Unit tests for gypsum_feed_win causal window intake and mask isolation."""

from __future__ import annotations

import math
import unittest

from phospho_roaster.gypsum_feed_win import (
    FeedWindowPolicy,
    FluePacket,
    GypsumFeedWindowService,
)


def _make_packet(
    bed_id: str = "FB-01",
    slot: str = "S01",
    ts: int = 10_000,
    seq: int = 1,
    so2: float = 11.4,
    o2: float = 6.1,
    temp: float = 1085.0,
    feed: float = 28.5,
    dust: float = 150.0,
    conv: float = 0.91,
    weight: float = 1.0,
    purge: bool = False,
    padding: bool = False,
) -> FluePacket:
    return FluePacket(
        bed_id=bed_id,
        sensor_slot=slot,
        observed_ts_ms=ts,
        packet_seq=seq,
        so2_kpa=so2,
        o2_kpa=o2,
        bed_temp_c=temp,
        feed_tph=feed,
        dust_mg_nm3=dust,
        conversion_ratio=conv,
        mask_weight=weight,
        purge_flag=purge,
        is_padding=padding,
    )


class TestGypsumFeedWin(unittest.TestCase):
    def setUp(self) -> None:
        self.svc = GypsumFeedWindowService(default_lookback_ms=5_000)

    def test_causal_horizon_rejects_future_packets(self) -> None:
        policy = FeedWindowPolicy(window_cutoff_ms=10_000, lookback_ms=5_000)
        packets = [
            _make_packet(ts=9_500, seq=1),
            _make_packet(ts=10_000, seq=2),
            _make_packet(ts=10_001, seq=3),
            _make_packet(ts=12_500, seq=4),
        ]
        result = self.svc.ingest_packets(packets, policy)
        self.assertEqual(len(result.active_packets), 2)
        self.assertEqual([p.packet_seq for p in result.active_packets], [1, 2])
        self.assertEqual(result.per_bed_stats["FB-01"].future_rejected, 2)

    def test_purge_and_padding_packets_contribute_zero(self) -> None:
        policy = FeedWindowPolicy(window_cutoff_ms=10_000, lookback_ms=5_000)
        packets = [
            _make_packet(seq=1, conv=0.92),
            _make_packet(seq=2, conv=0.0, purge=True),
            _make_packet(seq=3, conv=0.1, padding=True),
            _make_packet(seq=4, conv=0.5, weight=0.0),
            _make_packet(seq=5, conv=0.5, weight=-0.2),
        ]
        result = self.svc.ingest_packets(packets, policy)
        self.assertEqual(len(result.active_packets), 1)
        self.assertEqual(result.active_packets[0].packet_seq, 1)
        self.assertEqual(result.per_bed_stats["FB-01"].masked_count, 4)

    def test_lookback_expiration_and_non_finite_rejection(self) -> None:
        policy = FeedWindowPolicy(window_cutoff_ms=10_000, lookback_ms=2_000)
        packets = [
            _make_packet(ts=7_999, seq=1),
            _make_packet(ts=8_000, seq=2),
            _make_packet(ts=9_000, seq=3, so2=math.nan),
            _make_packet(ts=9_100, seq=4, temp=math.inf),
            _make_packet(ts=9_200, seq=5, temp=50.0),
        ]
        result = self.svc.ingest_packets(packets, policy)
        self.assertEqual([p.packet_seq for p in result.active_packets], [2])
        stats = result.per_bed_stats["FB-01"]
        self.assertEqual(stats.expired_rejected, 1)
        self.assertEqual(stats.invalid_rejected, 3)

    def test_canonical_ordering_is_permutation_invariant(self) -> None:
        policy = FeedWindowPolicy(window_cutoff_ms=20_000, lookback_ms=20_000)
        original = [
            _make_packet(bed_id="FB-02", slot="S02", ts=11_000, seq=3),
            _make_packet(bed_id="FB-01", slot="S01", ts=10_500, seq=1),
            _make_packet(bed_id="FB-01", slot="S02", ts=10_400, seq=2),
            _make_packet(bed_id="FB-02", slot="S01", ts=10_900, seq=4),
        ]
        res_a = self.svc.ingest_packets(original, policy)
        res_b = self.svc.ingest_packets(list(reversed(original)), policy)
        self.assertEqual(res_a.active_packets, res_b.active_packets)
        self.assertEqual(res_a.active_bed_ids(), ("FB-01", "FB-02"))

    def test_duplicate_canonical_key_deduplication(self) -> None:
        policy = self.svc.build_policy(window_cutoff_ms=15_000, lookback_ms=10_000)
        dup_a = _make_packet(bed_id="FB-01", slot="S01", ts=12_000, seq=7, conv=0.91)
        dup_b = _make_packet(bed_id="FB-01", slot="S01", ts=12_000, seq=7, conv=0.91)
        result = self.svc.ingest_packets([dup_a, dup_b], policy)
        self.assertEqual(len(result.active_packets), 1)
        self.assertEqual(result.per_bed_stats["FB-01"].duplicate_dropped, 1)

    def test_partition_and_merge_sanitized_batches(self) -> None:
        policy = self.svc.build_policy(window_cutoff_ms=20_000, lookback_ms=15_000)
        packets = [_make_packet(bed_id=f"FB-0{(i % 2) + 1}", ts=10_000 + i * 100, seq=i) for i in range(1, 8)]
        parts = self.svc.partition_micro_batches(packets, [2, 3])
        self.assertEqual([len(p) for p in parts], [2, 3, 2])
        sanitized_parts = [self.svc.ingest_packets(p, policy) for p in parts]
        merged = self.svc.merge_sanitized_batches(sanitized_parts, policy)
        direct = self.svc.ingest_packets(packets, policy)
        self.assertEqual(merged.active_packets, direct.active_packets)


if __name__ == "__main__":
    unittest.main()
