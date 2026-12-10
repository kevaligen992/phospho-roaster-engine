"""Unit tests for cross-batch dedup adjudication, conflict reporting, and audit slips."""

from __future__ import annotations

import dataclasses
import io
import json
import os
import sqlite3
import tempfile
import threading
import unittest
from contextlib import redirect_stdout

from phospho_roaster.cli import main as cli_main
from phospho_roaster.gypsum_feed_win import FeedWindowPolicy, FluePacket, GypsumFeedWindowService
from phospho_roaster.http_api import RoasterApiRouter
from phospho_roaster.pipeline import PhosphoRoasterPipeline
from phospho_roaster.roast_dedup_arbiter import (
    STRATEGY_BATCH_KEY_ONLY,
    STRATEGY_FULL_HISTORY,
    VERDICT_FRESH_COMMIT,
    VERDICT_IDEMPOTENT_REPLAY,
    RoastDedupArbiterService,
)
from phospho_roaster.roast_equiv_probe import RoastEquivProbeService
from phospho_roaster.roast_wal_vault import (
    BatchContentConflictError,
    DedupCommitBundle,
    DedupPointRecord,
    RoastWalVaultService,
)

LOOKBACK = 86_400_000
CUTOFF = 1_765_280_000_000


def _pkt(idx: int, bed: str = "FB-T-01", ts_base: int = CUTOFF - 3_600_000, **overrides) -> FluePacket:
    fields = dict(
        bed_id=bed,
        sensor_slot=f"S{(idx % 3) + 1:02d}",
        observed_ts_ms=ts_base + idx * 1_000,
        packet_seq=idx + 1,
        so2_kpa=11.2 + (idx % 5) * 0.1,
        o2_kpa=6.1,
        bed_temp_c=1082.0 + (idx % 4),
        feed_tph=28.2,
        dust_mg_nm3=150.0,
        conversion_ratio=0.9,
    )
    fields.update(overrides)
    return FluePacket(**fields)


def _stream(count: int, bed_prefix: str = "FB-T", ts_base: int = CUTOFF - 3_600_000) -> list[FluePacket]:
    return [
        _pkt(i, bed=f"{bed_prefix}-{(i % 3) + 1:02d}", ts_base=ts_base)
        for i in range(count)
    ]


class TestIdempotentReplay(unittest.TestCase):
    def setUp(self) -> None:
        self.pipeline = PhosphoRoasterPipeline(":memory:")

    def tearDown(self) -> None:
        self.pipeline.close()

    def test_same_key_same_content_replay_is_not_double_counted(self) -> None:
        packets = _stream(10)
        first = self.pipeline.submit_batch("k-1", packets, CUTOFF, lookback_ms=LOOKBACK)
        self.assertFalse(first.duplicate)
        before = self.pipeline.get_active_epoch()

        replay = self.pipeline.submit_batch("k-1", packets, CUTOFF, lookback_ms=LOOKBACK)
        after = self.pipeline.get_active_epoch()

        self.assertTrue(replay.duplicate)
        self.assertEqual(replay.dedup_audit["verdict"], VERDICT_IDEMPOTENT_REPLAY)
        self.assertEqual(replay.epoch_id, first.epoch_id)
        self.assertEqual(replay.revision_token, first.revision_token)
        self.assertEqual(replay.canonical_digest, first.canonical_digest)
        self.assertEqual(replay.active_packet_count, first.active_packet_count)
        self.assertEqual(after["epoch_id"], before["epoch_id"])
        self.assertEqual(after["total_accumulator"], before["total_accumulator"])
        self.assertEqual(after["committed_batches"], before["committed_batches"])

    def test_replay_is_arrival_order_invariant(self) -> None:
        packets = _stream(8)
        self.pipeline.submit_batch("k-ord", packets, CUTOFF, lookback_ms=LOOKBACK)
        shuffled = list(reversed(packets))
        replay = self.pipeline.submit_batch("k-ord", shuffled, CUTOFF, lookback_ms=LOOKBACK)
        self.assertTrue(replay.duplicate)

    def test_replay_receipt_matches_stored_version(self) -> None:
        packets = _stream(6)
        first = self.pipeline.submit_batch("k-ver", packets, CUTOFF, lookback_ms=LOOKBACK)
        # Advance the epoch with another batch so the stored receipt is historical.
        self.pipeline.submit_batch(
            "k-other", _stream(4, bed_prefix="FB-U", ts_base=CUTOFF - 7_200_000),
            CUTOFF, lookback_ms=LOOKBACK,
        )
        replay = self.pipeline.submit_batch("k-ver", packets, CUTOFF, lookback_ms=LOOKBACK)
        self.assertEqual(replay.epoch_id, first.epoch_id)
        self.assertEqual(replay.revision_token, first.revision_token)
        self.assertEqual(replay.mean_so2_kpa, first.mean_so2_kpa)
        self.assertEqual(replay.mean_bed_temp_c, first.mean_bed_temp_c)


class TestContentConflict(unittest.TestCase):
    def setUp(self) -> None:
        self.pipeline = PhosphoRoasterPipeline(":memory:")

    def tearDown(self) -> None:
        self.pipeline.close()

    def test_changed_value_retransmit_reports_accurate_conflict(self) -> None:
        packets = _stream(6)
        self.pipeline.submit_batch("k-c", packets, CUTOFF, lookback_ms=LOOKBACK)
        before = self.pipeline.get_active_epoch()

        mutated = list(packets)
        mutated[1] = dataclasses.replace(mutated[1], so2_kpa=mutated[1].so2_kpa + 0.7)
        mutated[3] = dataclasses.replace(mutated[3], bed_temp_c=mutated[3].bed_temp_c + 12.0)
        with self.assertRaises(BatchContentConflictError) as ctx:
            self.pipeline.submit_batch("k-c", mutated, CUTOFF, lookback_ms=LOOKBACK)

        detail = ctx.exception.detail
        self.assertEqual(detail["modified_count"], 2)
        self.assertEqual(detail["added_count"], 0)
        self.assertEqual(detail["removed_count"], 0)
        expected_keys = {
            RoastDedupArbiterService.point_key_of(packets[1]),
            RoastDedupArbiterService.point_key_of(packets[3]),
        }
        self.assertEqual(set(detail["modified_points"]), expected_keys)
        self.assertNotEqual(
            detail["stored_content_digest"], detail["incoming_content_digest"]
        )
        # No new readings were silently dropped or applied: state is untouched.
        after = self.pipeline.get_active_epoch()
        self.assertEqual(after["epoch_id"], before["epoch_id"])
        self.assertEqual(after["total_accumulator"], before["total_accumulator"])

    def test_added_and_removed_points_are_reported(self) -> None:
        packets = _stream(5)
        self.pipeline.submit_batch("k-d", packets, CUTOFF, lookback_ms=LOOKBACK)
        changed = list(packets[2:])  # drop two -> removed
        changed.append(_pkt(900, bed="FB-T-09"))  # brand new -> added
        with self.assertRaises(BatchContentConflictError) as ctx:
            self.pipeline.submit_batch("k-d", changed, CUTOFF, lookback_ms=LOOKBACK)
        detail = ctx.exception.detail
        self.assertEqual(detail["added_count"], 1)
        self.assertEqual(detail["removed_count"], 2)
        self.assertEqual(detail["modified_count"], 0)

    def test_conflict_error_maps_to_http_409_with_detail(self) -> None:
        router = RoasterApiRouter(self.pipeline)
        payload = {
            "idempotency_key": "http-c",
            "window_cutoff_ms": CUTOFF,
            "lookback_ms": LOOKBACK,
            "packets": [p.to_dict() for p in _stream(4)],
        }
        status, _ = router.dispatch("POST", "/api/v1/roaster/batches", payload)
        self.assertEqual(status, 200)

        mutated = json.loads(json.dumps(payload))
        mutated["packets"][0]["so2_kpa"] += 0.9
        status, body = router.dispatch("POST", "/api/v1/roaster/batches", mutated)
        self.assertEqual(status, 409)
        self.assertEqual(body["error"], "batch_content_conflict")
        self.assertEqual(body["detail"]["modified_count"], 1)

    def test_vault_backstop_flags_digest_mismatch_without_pipeline(self) -> None:
        vault = RoastWalVaultService(":memory:")
        probe = RoastEquivProbeService()
        try:
            packets, cutoff = probe.synthesize_stream(6, seed=5)
            intake = GypsumFeedWindowService()
            active = intake.ingest_packets(packets, FeedWindowPolicy(cutoff)).active_packets
            reducer = probe._reducer
            reduction = reducer.reduce_packets(active)
            epoch = vault.get_active_epoch()
            bundle_a = DedupCommitBundle("digest-a", (), (), {})
            vault.commit_batch(
                "raw-k", epoch.epoch_id, epoch.revision_token, reduction, epoch.params,
                dedup=bundle_a,
            )
            bundle_b = DedupCommitBundle("digest-b", (), (), {})
            with self.assertRaises(BatchContentConflictError):
                vault.commit_batch(
                    "raw-k", epoch.epoch_id, epoch.revision_token, reduction, epoch.params,
                    dedup=bundle_b,
                )
        finally:
            vault.close()


class TestOverlapDedupAndAlignment(unittest.TestCase):
    def test_overlapping_windows_match_whole_batch(self) -> None:
        packets = _stream(24)
        whole = PhosphoRoasterPipeline(":memory:")
        split = PhosphoRoasterPipeline(":memory:")
        try:
            whole.submit_batch("whole", packets, CUTOFF, lookback_ms=LOOKBACK)
            whole_epoch = whole.get_active_epoch()

            chunks = [tuple(packets[i : i + 8]) for i in range(0, 24, 4)]
            outcomes = [
                split.submit_batch(f"ov-{i}", chunk, CUTOFF, lookback_ms=LOOKBACK)
                for i, chunk in enumerate(chunks)
            ]
            split_epoch = split.get_active_epoch()

            self.assertEqual(
                split_epoch["total_accumulator"], whole_epoch["total_accumulator"]
            )
            self.assertEqual(
                split_epoch["canonical_digest"], whole_epoch["canonical_digest"]
            )
            self.assertEqual(
                split_epoch["active_packet_count"], whole_epoch["active_packet_count"]
            )
            # Inflated input (24 unique + 20 overlapping retransmissions) must
            # not leak into the stored totals.
            self.assertEqual(split_epoch["active_packet_count"], 24)
            dup_total = sum(o.dedup_audit["duplicate_point_count"] for o in outcomes)
            self.assertEqual(dup_total, 20)
            self.assertEqual(outcomes[0].dedup_strategy, STRATEGY_BATCH_KEY_ONLY)
            self.assertTrue(
                all(o.dedup_strategy == STRATEGY_FULL_HISTORY for o in outcomes[1:])
            )
        finally:
            whole.close()
            split.close()

    def test_point_value_conflict_first_commit_wins(self) -> None:
        pipeline = PhosphoRoasterPipeline(":memory:")
        try:
            base = _stream(6)
            pipeline.submit_batch("owner", base, CUTOFF, lookback_ms=LOOKBACK)
            epoch_after_owner = pipeline.get_active_epoch()

            mutated = list(base)
            mutated[2] = dataclasses.replace(mutated[2], conversion_ratio=0.05)
            out = pipeline.submit_batch("intruder", mutated, CUTOFF, lookback_ms=LOOKBACK)

            audit = out.dedup_audit
            self.assertEqual(audit["value_conflict_point_count"], 1)
            self.assertEqual(audit["novel_point_count"], 0)
            self.assertEqual(audit["duplicate_point_count"], 5)
            conflict = audit["value_conflict_points"][0]
            self.assertEqual(conflict["owner_idempotency_key"], "owner")
            # The changed reading did not alter the ledger at all.
            final_epoch = pipeline.get_active_epoch()
            self.assertEqual(
                final_epoch["total_accumulator"],
                epoch_after_owner["total_accumulator"],
            )
        finally:
            pipeline.close()

    def test_strategy_adjudication_and_forced_override(self) -> None:
        pipeline = PhosphoRoasterPipeline(":memory:")
        try:
            first = pipeline.submit_batch(
                "adj-1", _stream(6), CUTOFF, lookback_ms=LOOKBACK
            )
            self.assertEqual(first.dedup_audit["strategy"], STRATEGY_BATCH_KEY_ONLY)
            self.assertEqual(first.dedup_audit["lookups_performed"], 0)

            # Disjoint far-future window: still the exact fast path.
            far = pipeline.submit_batch(
                "adj-2",
                _stream(4, bed_prefix="FB-F", ts_base=CUTOFF + 2 * LOOKBACK),
                CUTOFF + 3 * LOOKBACK,
                lookback_ms=LOOKBACK,
            )
            self.assertEqual(far.dedup_audit["strategy"], STRATEGY_BATCH_KEY_ONLY)

            # Overlapping window: full history is adjudicated automatically.
            overlapping = _stream(6)[:3] + _stream(3, bed_prefix="FB-N", ts_base=CUTOFF - 1_000)
            over = pipeline.submit_batch("adj-3", overlapping, CUTOFF, lookback_ms=LOOKBACK)
            self.assertEqual(over.dedup_audit["strategy"], STRATEGY_FULL_HISTORY)
            self.assertGreater(over.dedup_audit["lookups_performed"], 0)
            self.assertTrue(over.dedup_audit["overlap_bed_ids"])

            # Operator override on a disjoint window is honored and recorded.
            forced = pipeline.submit_batch(
                "adj-4",
                _stream(3, bed_prefix="FB-G", ts_base=CUTOFF + 5 * LOOKBACK),
                CUTOFF + 6 * LOOKBACK,
                lookback_ms=LOOKBACK,
                forced_dedup_strategy=STRATEGY_FULL_HISTORY,
            )
            self.assertEqual(forced.dedup_audit["strategy"], STRATEGY_FULL_HISTORY)
            self.assertTrue(forced.dedup_audit["forced"])

            with self.assertRaises(ValueError):
                pipeline.submit_batch(
                    "adj-5",
                    _stream(2, bed_prefix="FB-H", ts_base=CUTOFF + 8 * LOOKBACK),
                    CUTOFF + 9 * LOOKBACK,
                    lookback_ms=LOOKBACK,
                    forced_dedup_strategy="NO_SUCH_STRATEGY",
                )
        finally:
            pipeline.close()


class TestRegistryLifecycle(unittest.TestCase):
    def setUp(self) -> None:
        self.pipeline = PhosphoRoasterPipeline(":memory:")

    def tearDown(self) -> None:
        self.pipeline.close()

    def test_retract_purges_registry_so_resubmit_counts_again(self) -> None:
        packets = _stream(8)
        self.pipeline.submit_batch("rx-1", packets, CUTOFF, lookback_ms=LOOKBACK)
        stats = self.pipeline.get_dedup_registry_stats()
        self.assertEqual(stats["registered_points"], 8)

        self.pipeline.retract_batch("rx-1")
        stats = self.pipeline.get_dedup_registry_stats()
        self.assertEqual(stats["registered_points"], 0)

        resub = self.pipeline.submit_batch("rx-2", packets, CUTOFF, lookback_ms=LOOKBACK)
        self.assertEqual(resub.dedup_audit["novel_point_count"], 8)
        epoch = self.pipeline.get_active_epoch()
        self.assertEqual(epoch["active_packet_count"], 8)

    def test_rollback_purges_registry_of_invalidated_batches(self) -> None:
        self.pipeline.submit_batch("rb-1", _stream(5), CUTOFF, lookback_ms=LOOKBACK)
        self.pipeline.submit_batch(
            "rb-2", _stream(5, bed_prefix="FB-R", ts_base=CUTOFF - 10_000),
            CUTOFF, lookback_ms=LOOKBACK,
        )
        self.assertEqual(self.pipeline.get_dedup_registry_stats()["registered_points"], 10)

        self.pipeline.rollback_to_epoch(1)
        self.assertEqual(self.pipeline.get_dedup_registry_stats()["registered_points"], 0)

        resub = self.pipeline.submit_batch("rb-3", _stream(5), CUTOFF, lookback_ms=LOOKBACK)
        self.assertEqual(resub.dedup_audit["novel_point_count"], 5)

    def test_audit_slips_are_persisted_and_listed(self) -> None:
        self.pipeline.submit_batch("au-1", _stream(4), CUTOFF, lookback_ms=LOOKBACK)
        audits = self.pipeline.list_dedup_audits(limit=10)
        self.assertEqual(len(audits), 1)
        report = audits[0]["report"]
        self.assertEqual(report["audit_schema"], "dedup-audit/v1")
        self.assertEqual(report["verdict"], VERDICT_FRESH_COMMIT)
        self.assertEqual(report["idempotency_key"], "au-1")
        self.assertEqual(report["novel_point_count"], 4)
        self.assertIn("content_digest", report)

        router = RoasterApiRouter(self.pipeline)
        status, body = router.dispatch("GET", "/api/v1/roaster/dedup/audits?limit=5")
        self.assertEqual(status, 200)
        self.assertEqual(len(body["audits"]), 1)
        self.assertEqual(body["registry"]["registered_points"], 4)

    def test_schema_migration_adds_content_digest_to_legacy_db(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = os.path.join(tmp, "legacy.db")
            conn = sqlite3.connect(db_path)
            conn.execute(
                "CREATE TABLE bed_batches ("
                "idempotency_key TEXT PRIMARY KEY, epoch_id INTEGER NOT NULL, "
                "revision_token TEXT NOT NULL, bed_ids_json TEXT NOT NULL, "
                "status TEXT NOT NULL, packet_count INTEGER NOT NULL, "
                "accumulator_json TEXT NOT NULL, canonical_digest TEXT NOT NULL, "
                "created_ts_ms INTEGER NOT NULL)"
            )
            conn.commit()
            conn.close()

            vault = RoastWalVaultService(db_path=db_path)
            try:
                cols = {
                    row[1]
                    for row in vault._conn.execute("PRAGMA table_info(bed_batches)")
                }
                self.assertIn("content_digest", cols)
            finally:
                vault.close()


class TestExtremeTempAndConcurrency(unittest.TestCase):
    def test_extreme_temperature_overlapping_submissions_stay_exact(self) -> None:
        pipeline = PhosphoRoasterPipeline(":memory:")
        try:
            hot = [
                _pkt(
                    i,
                    bed=f"FB-HOT-{(i % 2) + 1:02d}",
                    bed_temp_c=1545.0 + (i % 5) * 10.0 if i % 9 else 1700.0,
                )
                for i in range(36)
            ]
            expected_active = len(
                GypsumFeedWindowService().ingest_packets(
                    hot, FeedWindowPolicy(CUTOFF, lookback_ms=LOOKBACK)
                ).active_packets
            )
            chunks = [tuple(hot[i : i + 10]) for i in range(0, 36, 6)]
            for i, chunk in enumerate(chunks):
                pipeline.submit_batch(f"hot-{i}", chunk, CUTOFF, lookback_ms=LOOKBACK)
            epoch = pipeline.get_active_epoch()
            self.assertEqual(epoch["active_packet_count"], expected_active)
            self.assertEqual(
                pipeline.get_dedup_registry_stats()["registered_points"], expected_active
            )
        finally:
            pipeline.close()

    def test_concurrent_overlapping_submissions_never_double_count(self) -> None:
        pipeline = PhosphoRoasterPipeline(":memory:")
        packets = _stream(30)
        chunks = [tuple(packets[i : i + 9]) for i in range(0, 30, 3)]
        errors: list[BaseException] = []

        def _worker(item: tuple[int, tuple[FluePacket, ...]]) -> None:
            idx, chunk = item
            try:
                pipeline.submit_batch(f"cc-{idx}", chunk, CUTOFF, lookback_ms=LOOKBACK)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=_worker, args=(item,)) for item in enumerate(chunks)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        try:
            self.assertEqual(errors, [])
            epoch = pipeline.get_active_epoch()
            self.assertEqual(epoch["active_packet_count"], 30)
            self.assertEqual(
                pipeline.get_dedup_registry_stats()["registered_points"], 30
            )
        finally:
            pipeline.close()

    def test_dedup_replay_probe_passes_all_scenarios(self) -> None:
        probe = RoastEquivProbeService()
        report = probe.run_dedup_replay(items=24, overlap=4, threads=3, stress_batches=6)
        self.assertTrue(report.idempotent_replay_ok)
        self.assertTrue(report.content_conflict_ok)
        self.assertTrue(report.overlap_not_double_counted)
        self.assertTrue(report.split_whole_alignment_ok)
        self.assertTrue(report.strategy_adjudication_ok)
        self.assertTrue(report.extreme_temp_stress_ok)
        self.assertTrue(report.concurrency_ok)
        self.assertTrue(report.all_passed)

    def test_cli_dedup_replay_returns_ok(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(
                ["dedup-replay", "--items", "24", "--overlap", "4", "--threads", "3",
                 "--stress-batches", "6"]
            )
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["mode"], "dedup-replay")
        self.assertTrue(data["overall_ok"])
        self.assertTrue(data["dedup_replay"]["audit_samples"])


if __name__ == "__main__":
    unittest.main()
