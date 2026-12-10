"""SQLite WAL vault managing calcination epochs, idempotent batches, and rollbacks."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from typing import Iterable

from phospho_roaster.flue_outlier_fence.contracts import BedFenceDecision
from phospho_roaster.fluidbed_reduce.contracts import CanonicalRoastReduction, MicroUnitAccumulator
from phospho_roaster.kiln_weight_accum.contracts import KilnModelParams

from .contracts import (
    BatchCommitReceipt,
    EpochSnapshot,
    RetractionReceipt,
    RollbackReceipt,
    VaultConflictError,
)

SCHEMA_SQL = (
    "CREATE TABLE IF NOT EXISTS roast_rule_epochs ("
    "epoch_id INTEGER PRIMARY KEY, revision_token TEXT NOT NULL UNIQUE, is_active INTEGER NOT NULL, "
    "committed_batches INTEGER NOT NULL, active_packet_count INTEGER NOT NULL, "
    "canonical_digest TEXT NOT NULL, params_json TEXT NOT NULL, accumulator_json TEXT NOT NULL, "
    "created_ts_ms INTEGER NOT NULL);"
    "CREATE TABLE IF NOT EXISTS bed_batches ("
    "idempotency_key TEXT PRIMARY KEY, epoch_id INTEGER NOT NULL, revision_token TEXT NOT NULL, "
    "bed_ids_json TEXT NOT NULL, status TEXT NOT NULL, packet_count INTEGER NOT NULL, "
    "accumulator_json TEXT NOT NULL, canonical_digest TEXT NOT NULL, created_ts_ms INTEGER NOT NULL);"
    "CREATE TABLE IF NOT EXISTS quarantine_events ("
    "event_id INTEGER PRIMARY KEY AUTOINCREMENT, idempotency_key TEXT NOT NULL, epoch_id INTEGER NOT NULL, "
    "bed_id TEXT NOT NULL, severity TEXT NOT NULL, attenuation REAL NOT NULL, "
    "reason TEXT NOT NULL, status TEXT NOT NULL, created_ts_ms INTEGER NOT NULL);"
)


def _add_acc(left: MicroUnitAccumulator, right: MicroUnitAccumulator) -> MicroUnitAccumulator:
    return MicroUnitAccumulator(
        left.active_count + right.active_count,
        left.weight_micro + right.weight_micro,
        left.so2_weighted_micro + right.so2_weighted_micro,
        left.o2_weighted_micro + right.o2_weighted_micro,
        left.temp_weighted_micro + right.temp_weighted_micro,
        left.feed_weighted_micro + right.feed_weighted_micro,
        left.dust_weighted_micro + right.dust_weighted_micro,
        left.conversion_weighted_micro + right.conversion_weighted_micro,
        left.temp_sq_offset_micro + right.temp_sq_offset_micro,
        left.so2_sq_offset_micro + right.so2_sq_offset_micro,
    )


def _acc_digest(acc: MicroUnitAccumulator) -> str:
    raw = json.dumps(acc.to_dict(), sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:24]


class RoastWalVaultService:
    """Durable SQLite WAL ledger with BEGIN IMMEDIATE optimistic concurrency control."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._db_path = db_path
        self._conn = sqlite3.connect(db_path, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        for pragma in ("journal_mode=WAL", "synchronous=NORMAL", "busy_timeout=5000", "foreign_keys=ON"):
            self._conn.execute(f"PRAGMA {pragma};")
        self._conn.executescript(SCHEMA_SQL)
        self._ensure_genesis_epoch()

    def close(self) -> None:
        self._conn.close()

    def _ensure_genesis_epoch(self) -> None:
        row = self._conn.execute("SELECT COUNT(*) AS cnt FROM roast_rule_epochs").fetchone()
        if row is not None and int(row["cnt"]) == 0:
            init_acc = MicroUnitAccumulator()
            init_params = KilnModelParams(epoch_id=1, revision_token="rev-epoch-1", step_index=0)
            self._insert_epoch(1, init_params.revision_token, 0, _acc_digest(init_acc), init_params, init_acc, int(time.time() * 1000))

    def get_active_epoch(self) -> EpochSnapshot:
        row = self._conn.execute(
            "SELECT * FROM roast_rule_epochs WHERE is_active = 1 ORDER BY epoch_id DESC LIMIT 1"
        ).fetchone()
        if row is None:
            raise VaultConflictError("no active calcination rule epoch found")
        return self._row_to_epoch(row)

    def list_epochs(self) -> list[EpochSnapshot]:
        rows = self._conn.execute("SELECT * FROM roast_rule_epochs ORDER BY epoch_id ASC").fetchall()
        return [self._row_to_epoch(row) for row in rows]

    def list_quarantine_events(self, active_only: bool = True) -> list[dict[str, object]]:
        sql = "SELECT * FROM quarantine_events WHERE status = 'ACTIVE' ORDER BY event_id ASC" if active_only else "SELECT * FROM quarantine_events ORDER BY event_id ASC"
        return [dict(row) for row in self._conn.execute(sql).fetchall()]

    def commit_batch(
        self,
        idempotency_key: str,
        expected_epoch: int,
        expected_revision: str,
        reduction: CanonicalRoastReduction,
        updated_params: KilnModelParams,
        fence_decisions: Iterable[BedFenceDecision] = (),
    ) -> BatchCommitReceipt:
        key = str(idempotency_key).strip()
        if not key:
            raise ValueError("idempotency_key must be non-empty")
        now_ms = int(time.time() * 1000)
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            existing = self._conn.execute("SELECT * FROM bed_batches WHERE idempotency_key = ?", (key,)).fetchone()
            if existing is not None:
                self._conn.execute("COMMIT")
                return BatchCommitReceipt(
                    key, int(existing["epoch_id"]), str(existing["revision_token"]),
                    True, str(existing["status"]), str(existing["canonical_digest"]), int(existing["packet_count"]),
                )

            cur = self.get_active_epoch()
            if cur.epoch_id != int(expected_epoch) or cur.revision_token != str(expected_revision):
                raise VaultConflictError(
                    f"optimistic lock rejected: expected=({expected_epoch}, {expected_revision}) "
                    f"actual=({cur.epoch_id}, {cur.revision_token})"
                )

            next_id = self._next_epoch_id()
            next_rev = f"rev-epoch-{next_id}-{reduction.canonical_digest[:8]}"
            merged_acc = _add_acc(cur.total_accumulator, reduction.total_accumulator)
            merged_digest = _acc_digest(merged_acc)
            rebound = KilnModelParams(
                next_id, next_rev, updated_params.step_index,
                updated_params.w_so2, updated_params.w_o2, updated_params.w_temp, updated_params.w_feed, updated_params.bias,
            )

            self._conn.execute(
                "INSERT INTO bed_batches VALUES (?, ?, ?, ?, 'COMMITTED', ?, ?, ?, ?)",
                (
                    key, next_id, next_rev, json.dumps(sorted(reduction.per_bed_ledgers.keys())),
                    reduction.total_accumulator.active_count,
                    json.dumps(reduction.total_accumulator.to_dict(), sort_keys=True),
                    reduction.canonical_digest, now_ms,
                ),
            )
            for dec in fence_decisions:
                if dec.quarantined or dec.severity != "NOMINAL":
                    self._conn.execute(
                        "INSERT INTO quarantine_events (idempotency_key, epoch_id, bed_id, severity, attenuation, reason, status, created_ts_ms) VALUES (?, ?, ?, ?, ?, ?, 'ACTIVE', ?)",
                        (key, next_id, dec.bed_id, dec.severity, dec.attenuation, dec.reason, now_ms),
                    )

            self._conn.execute("UPDATE roast_rule_epochs SET is_active = 0 WHERE is_active = 1")
            self._insert_epoch(next_id, next_rev, cur.committed_batches + 1, merged_digest, rebound, merged_acc, now_ms)
            self._conn.execute("COMMIT")
            return BatchCommitReceipt(key, next_id, next_rev, False, "COMMITTED", merged_digest, merged_acc.active_count)
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def retract_batch(self, idempotency_key: str, expected_epoch: int, expected_revision: str) -> RetractionReceipt:
        key = str(idempotency_key).strip()
        now_ms = int(time.time() * 1000)
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            cur = self.get_active_epoch()
            if cur.epoch_id != int(expected_epoch) or cur.revision_token != str(expected_revision):
                raise VaultConflictError("stale epoch during late-bed retraction")
            target = self._conn.execute("SELECT * FROM bed_batches WHERE idempotency_key = ?", (key,)).fetchone()
            if target is None:
                raise KeyError(f"batch not found: {key}")
            if str(target["status"]) != "COMMITTED":
                raise VaultConflictError(f"batch {key} cannot be retracted from status {target['status']}")

            self._conn.execute("UPDATE bed_batches SET status = 'RETRACTED' WHERE idempotency_key = ?", (key,))
            self._conn.execute("UPDATE quarantine_events SET status = 'RETRACTED' WHERE idempotency_key = ?", (key,))

            rows = self._conn.execute(
                "SELECT accumulator_json FROM bed_batches WHERE status = 'COMMITTED' ORDER BY epoch_id ASC"
            ).fetchall()
            rebuilt = MicroUnitAccumulator()
            for row in rows:
                rebuilt = _add_acc(rebuilt, MicroUnitAccumulator.from_dict(json.loads(row["accumulator_json"])))

            digest = _acc_digest(rebuilt)
            next_id = self._next_epoch_id()
            next_rev = f"rev-retract-{next_id}-{digest[:8]}"
            rebound = KilnModelParams(
                next_id, next_rev, cur.params.step_index,
                cur.params.w_so2, cur.params.w_o2, cur.params.w_temp, cur.params.w_feed, cur.params.bias,
            )
            self._conn.execute("UPDATE roast_rule_epochs SET is_active = 0 WHERE is_active = 1")
            self._insert_epoch(next_id, next_rev, len(rows), digest, rebound, rebuilt, now_ms)
            self._conn.execute("COMMIT")
            return RetractionReceipt(key, tuple(json.loads(target["bed_ids_json"])), next_id, next_rev, rebuilt.active_count, rebuilt, digest)
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def rollback_to_epoch(self, target_epoch_id: int) -> RollbackReceipt:
        now_ms = int(time.time() * 1000)
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            target_row = self._conn.execute("SELECT * FROM roast_rule_epochs WHERE epoch_id = ?", (int(target_epoch_id),)).fetchone()
            if target_row is None:
                raise KeyError(f"target epoch does not exist: {target_epoch_id}")
            snap = self._row_to_epoch(target_row)
            b_cur = self._conn.execute(
                "UPDATE bed_batches SET status = 'ROLLED_BACK' WHERE epoch_id > ? AND status = 'COMMITTED'",
                (int(target_epoch_id),),
            )
            q_cur = self._conn.execute(
                "UPDATE quarantine_events SET status = 'ROLLED_BACK' WHERE epoch_id > ? AND status = 'ACTIVE'",
                (int(target_epoch_id),),
            )
            next_id = self._next_epoch_id()
            next_rev = f"rev-rollback-{next_id}-from-{target_epoch_id}"
            restored = KilnModelParams(
                next_id, next_rev, snap.params.step_index,
                snap.params.w_so2, snap.params.w_o2, snap.params.w_temp, snap.params.w_feed, snap.params.bias,
            )
            self._conn.execute("UPDATE roast_rule_epochs SET is_active = 0 WHERE is_active = 1")
            self._insert_epoch(next_id, next_rev, snap.committed_batches, snap.canonical_digest, restored, snap.total_accumulator, now_ms)
            self._conn.execute("COMMIT")
            return RollbackReceipt(int(target_epoch_id), next_id, next_rev, int(b_cur.rowcount), int(q_cur.rowcount), restored, snap.total_accumulator)
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def _insert_epoch(
        self, epoch_id: int, rev: str, batches: int, digest: str,
        params: KilnModelParams, acc: MicroUnitAccumulator, ts_ms: int,
    ) -> None:
        self._conn.execute(
            "INSERT INTO roast_rule_epochs VALUES (?, ?, 1, ?, ?, ?, ?, ?, ?)",
            (epoch_id, rev, batches, acc.active_count, digest, json.dumps(params.to_dict(), sort_keys=True), json.dumps(acc.to_dict(), sort_keys=True), ts_ms),
        )

    def _next_epoch_id(self) -> int:
        row = self._conn.execute("SELECT COALESCE(MAX(epoch_id), 0) AS max_id FROM roast_rule_epochs").fetchone()
        return int(row["max_id"]) + 1 if row is not None else 1

    def _row_to_epoch(self, row: sqlite3.Row) -> EpochSnapshot:
        return EpochSnapshot(
            epoch_id=int(row["epoch_id"]),
            revision_token=str(row["revision_token"]),
            is_active=bool(row["is_active"]),
            committed_batches=int(row["committed_batches"]),
            active_packet_count=int(row["active_packet_count"]),
            canonical_digest=str(row["canonical_digest"]),
            params=KilnModelParams.from_dict(json.loads(row["params_json"])),
            total_accumulator=MicroUnitAccumulator.from_dict(json.loads(row["accumulator_json"])),
            created_ts_ms=int(row["created_ts_ms"]),
        )
