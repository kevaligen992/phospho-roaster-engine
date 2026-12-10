"""Unit tests for roast_wal_vault SQLite WAL ledger, locking, retraction, and rollback."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from phospho_roaster.flue_outlier_fence import (
    FlueOutlierFenceService,
    OutlierFencePolicy,
)
from phospho_roaster.fluidbed_reduce import FluidbedReduceService
from phospho_roaster.gypsum_feed_win import FluePacket
from phospho_roaster.kiln_weight_accum import KilnWeightAccumService
from phospho_roaster.roast_wal_vault import (
    RoastWalVaultService,
    VaultConflictError,
)


def _bed_packets(bed_id: str, seq_start: int, dust: float = 150.0, conv: float = 0.91) -> list[FluePacket]:
    return [
        FluePacket(bed_id, "S01", 10_000 + seq_start * 100, seq_start, 11.4, 6.1, 1084.0, 28.4, dust, conv),
        FluePacket(bed_id, "S02", 10_050 + seq_start * 100, seq_start + 1, 11.6, 6.0, 1088.0, 28.8, dust, conv + 0.005),
    ]


class TestRoastWalVault(unittest.TestCase):
    def setUp(self) -> None:
        self.vault = RoastWalVaultService(":memory:")
        self.reducer = FluidbedReduceService()
        self.optimizer = KilnWeightAccumService()

    def tearDown(self) -> None:
        self.vault.close()

    def test_optimistic_lock_idempotency_and_rollback_isolation(self) -> None:
        ep1 = self.vault.get_active_epoch()
        red1 = self.reducer.reduce_packets(_bed_packets("FB-01", 1))
        buf1 = self.optimizer.accumulate_from_reduction(self.optimizer.empty_buffer(ep1.params), ep1.params, red1)
        step1 = self.optimizer.apply_accumulated_step(ep1.params, buf1)

        c1 = self.vault.commit_batch("key-001", ep1.epoch_id, ep1.revision_token, red1, step1.updated_params)
        self.assertFalse(c1.duplicate)

        # Idempotent retry with same key must not double-count.
        c1_dup = self.vault.commit_batch("key-001", ep1.epoch_id, ep1.revision_token, red1, step1.updated_params)
        self.assertTrue(c1_dup.duplicate)
        self.assertEqual(self.vault.get_active_epoch().active_packet_count, 2)

        # Optimistic lock rejects stale epoch commit with a fresh key.
        red2 = self.reducer.reduce_packets(_bed_packets("FB-02", 10))
        with self.assertRaises(VaultConflictError):
            self.vault.commit_batch("key-stale", ep1.epoch_id, ep1.revision_token, red2, step1.updated_params)

        # Rollback to epoch 1 issues fresh revision token that fences old buffers and commits.
        rb = self.vault.rollback_to_epoch(ep1.epoch_id)
        self.assertEqual(rb.invalidated_batches, 1)
        self.assertEqual(rb.restored_accumulator.active_count, 0)
        fenced = self.optimizer.apply_accumulated_step(rb.restored_params, buf1)
        self.assertFalse(fenced.accepted)
        self.assertEqual(fenced.reason, "stale_revision_token_fenced")

    def test_wal_file_mode_and_persistence_across_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_file = str(Path(tmpdir) / "roaster.sqlite3")
            v1 = RoastWalVaultService(db_file)
            ep1 = v1.get_active_epoch()
            red = self.reducer.reduce_packets(_bed_packets("FB-01", 1))
            v1.commit_batch("persist-001", ep1.epoch_id, ep1.revision_token, red, ep1.params)
            v1.close()

            v2 = RoastWalVaultService(db_file)
            try:
                ep_reloaded = v2.get_active_epoch()
                self.assertEqual(ep_reloaded.committed_batches, 1)
                self.assertEqual(ep_reloaded.active_packet_count, 2)
                self.assertEqual(ep_reloaded.total_accumulator, red.total_accumulator)
            finally:
                v2.close()

    def test_late_bed_retraction_restores_exact_accumulator(self) -> None:
        ep1 = self.vault.get_active_epoch()
        red1 = self.reducer.reduce_packets(_bed_packets("FB-01", 1))
        c1 = self.vault.commit_batch("batch-keep", ep1.epoch_id, ep1.revision_token, red1, ep1.params)

        ep2 = self.vault.get_active_epoch()
        red2 = self.reducer.reduce_packets(_bed_packets("FB-02", 10))
        self.vault.commit_batch("batch-retract", ep2.epoch_id, ep2.revision_token, red2, ep2.params)

        ep3 = self.vault.get_active_epoch()
        self.assertEqual(ep3.active_packet_count, 4)

        retract = self.vault.retract_batch("batch-retract", ep3.epoch_id, ep3.revision_token)
        self.assertEqual(retract.retracted_bed_ids, ("FB-02",))
        self.assertEqual(retract.remaining_accumulator, red1.total_accumulator)
        self.assertEqual(retract.remaining_packet_count, 2)
        self.assertNotEqual(retract.new_revision_token, c1.revision_token)

    def test_quarantine_events_recorded_and_rolled_back(self) -> None:
        ep1 = self.vault.get_active_epoch()
        packets = _bed_packets("FB-01", 1, dust=150.0) + _bed_packets("FB-BAD", 10, dust=1300.0, conv=0.71)
        red = self.reducer.reduce_packets(packets)
        fence = FlueOutlierFenceService(ep1.epoch_id, ep1.revision_token)
        report = fence.evaluate_reduction(red, OutlierFencePolicy(ep1.epoch_id, ep1.revision_token))

        self.vault.commit_batch(
            "batch-with-quarantine",
            ep1.epoch_id,
            ep1.revision_token,
            red,
            ep1.params,
            fence_decisions=report.decisions.values(),
        )
        active_events = self.vault.list_quarantine_events(active_only=True)
        self.assertEqual(len(active_events), 1)
        self.assertEqual(active_events[0]["bed_id"], "FB-BAD")

        rb = self.vault.rollback_to_epoch(ep1.epoch_id)
        self.assertEqual(rb.invalidated_quarantine_events, 1)
        self.assertEqual(self.vault.list_quarantine_events(active_only=True), [])

    def test_double_retraction_raises_conflict(self) -> None:
        ep1 = self.vault.get_active_epoch()
        red1 = self.reducer.reduce_packets(_bed_packets("FB-01", 1))
        self.vault.commit_batch("b-once", ep1.epoch_id, ep1.revision_token, red1, ep1.params)
        ep2 = self.vault.get_active_epoch()
        self.vault.retract_batch("b-once", ep2.epoch_id, ep2.revision_token)
        ep3 = self.vault.get_active_epoch()
        with self.assertRaises(VaultConflictError):
            self.vault.retract_batch("b-once", ep3.epoch_id, ep3.revision_token)

    def test_rollback_unknown_epoch_raises_key_error(self) -> None:
        with self.assertRaises(KeyError):
            self.vault.rollback_to_epoch(999)


if __name__ == "__main__":
    unittest.main()
