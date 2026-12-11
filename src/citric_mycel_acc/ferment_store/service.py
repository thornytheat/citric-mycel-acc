"""SQLite WAL checkpoint store with idempotent batch receipts, optimistic locks, and shard rollbacks."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import threading
from typing import Sequence

from citric_mycel_acc.aerator_agg.contracts import TowerMomentShard
from citric_mycel_acc.biomass_step.contracts import BiomassModelState
from citric_mycel_acc.ferment_store.contracts import (
    BatchReceipt,
    CalibrationStatus,
    CheckpointSnapshot,
    OptimisticLockConflict,
    ShardLedgerEntry,
    StagedQualifiedSample,
    StoredScalerRecipe,
)
from citric_mycel_acc.spores_guard.contracts import GuardSummary
from citric_mycel_acc.sugar_rescale.contracts import ScalerRecipe


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


SCHEMA_SQL = (
    "CREATE TABLE IF NOT EXISTS formula_versions ("
    "formula_version TEXT PRIMARY KEY, description TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL);"
    "CREATE TABLE IF NOT EXISTS checkpoint_snapshots ("
    "optimistic_rev INTEGER PRIMARY KEY, checkpoint_id TEXT NOT NULL UNIQUE, formula_version TEXT NOT NULL, "
    "batch_id TEXT NOT NULL, model_state_json TEXT NOT NULL, active_shards_json TEXT NOT NULL, "
    "guard_rule_version TEXT NOT NULL, note TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL, "
    "calibration_phase TEXT NOT NULL DEFAULT 'PUBLISHED', calibration_rev INTEGER NOT NULL DEFAULT 0, "
    "FOREIGN KEY (formula_version) REFERENCES formula_versions(formula_version));"
    "CREATE TABLE IF NOT EXISTS batch_receipts ("
    "batch_fingerprint TEXT PRIMARY KEY, batch_id TEXT NOT NULL, formula_version TEXT NOT NULL, "
    "checkpoint_rev INTEGER NOT NULL, valid_count INTEGER NOT NULL, created_at TEXT NOT NULL, "
    "FOREIGN KEY (formula_version) REFERENCES formula_versions(formula_version), "
    "FOREIGN KEY (checkpoint_rev) REFERENCES checkpoint_snapshots(optimistic_rev));"
    "CREATE TABLE IF NOT EXISTS shard_ledger ("
    "shard_id TEXT PRIMARY KEY, batch_id TEXT NOT NULL, formula_version TEXT NOT NULL, "
    "status TEXT NOT NULL, valid_count INTEGER NOT NULL, total_weight TEXT NOT NULL, "
    "shard_payload_json TEXT NOT NULL, retract_reason TEXT, updated_at TEXT NOT NULL, "
    "FOREIGN KEY (formula_version) REFERENCES formula_versions(formula_version));"
    "CREATE TABLE IF NOT EXISTS scaler_recipes ("
    "formula_version TEXT NOT NULL, calibration_rev INTEGER NOT NULL, phase TEXT NOT NULL, "
    "recipe_json TEXT NOT NULL, created_at TEXT NOT NULL, "
    "PRIMARY KEY (formula_version, calibration_rev));"
    "CREATE TABLE IF NOT EXISTS calibration_lifecycle ("
    "formula_version TEXT PRIMARY KEY, phase TEXT NOT NULL, calibration_rev INTEGER NOT NULL, "
    "qualified_sample_count INTEGER NOT NULL, publish_threshold INTEGER NOT NULL, "
    "published_checkpoint_rev INTEGER, updated_at TEXT NOT NULL);"
    "CREATE TABLE IF NOT EXISTS staged_qualified_samples ("
    "formula_version TEXT NOT NULL, tank_id TEXT NOT NULL, harvest_ts INTEGER NOT NULL, sample_seq INTEGER NOT NULL, "
    "sample_payload_json TEXT NOT NULL, adjusted_weight REAL NOT NULL, created_at TEXT NOT NULL, "
    "PRIMARY KEY (formula_version, tank_id, harvest_ts, sample_seq));"
)

# Columns added after the first released schema; applied lazily so on-disk databases keep working.
_SCHEMA_MIGRATIONS = (
    ("checkpoint_snapshots", "calibration_phase", "ALTER TABLE checkpoint_snapshots ADD COLUMN calibration_phase TEXT NOT NULL DEFAULT 'PUBLISHED'"),
    ("checkpoint_snapshots", "calibration_rev", "ALTER TABLE checkpoint_snapshots ADD COLUMN calibration_rev INTEGER NOT NULL DEFAULT 0"),
)


class FermentStoreService:
    """Thread-safe SQLite WAL persistence engine for checkpoints and shard rollbacks."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._db_path = str(db_path)
        if self._db_path != ":memory:":
            Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys = ON;")
        self._conn.execute("PRAGMA busy_timeout = 5000;")
        if self._db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode = WAL;")
            self._conn.execute("PRAGMA synchronous = NORMAL;")
        with self._lock:
            self._conn.executescript(SCHEMA_SQL)
            self._apply_migrations()

    def _apply_migrations(self) -> None:
        for table, column, ddl in _SCHEMA_MIGRATIONS:
            existing = {row["name"] for row in self._conn.execute(f"PRAGMA table_info({table});").fetchall()}
            if column not in existing:
                self._conn.execute(ddl)

    def _safe_rollback(self) -> None:
        if self._conn.in_transaction:
            self._conn.execute("ROLLBACK;")

    def journal_mode(self) -> str:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]) if row else ""

    def register_formula_version(self, formula_version: str, description: str = "") -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO formula_versions (formula_version, description, created_at) VALUES (?, ?, ?)",
                (formula_version, description, _utc_now()),
            )

    def _row_to_checkpoint(self, row: sqlite3.Row) -> CheckpointSnapshot:
        keys = row.keys()
        return CheckpointSnapshot(
            str(row["checkpoint_id"]), str(row["formula_version"]), int(row["optimistic_rev"]),
            str(row["batch_id"]), BiomassModelState.from_dict(json.loads(row["model_state_json"])),
            tuple(json.loads(row["active_shards_json"])), str(row["guard_rule_version"]),
            str(row["created_at"]), str(row["note"]),
            str(row["calibration_phase"]) if "calibration_phase" in keys else "PUBLISHED",
            int(row["calibration_rev"]) if "calibration_rev" in keys else 0,
        )

    def _row_to_shard(self, row: sqlite3.Row) -> ShardLedgerEntry:
        return ShardLedgerEntry(
            str(row["shard_id"]), str(row["batch_id"]), str(row["formula_version"]),
            str(row["status"]), int(row["valid_count"]), str(row["total_weight"]),
            json.loads(row["shard_payload_json"]), row["retract_reason"], str(row["updated_at"]),
        )

    def _active_shard_ids_tx(self, formula_version: str) -> tuple[str, ...]:
        rows = self._conn.execute(
            "SELECT shard_id FROM shard_ledger WHERE status = 'ACTIVE' AND formula_version = ? ORDER BY shard_id ASC",
            (formula_version,),
        ).fetchall()
        return tuple(str(r["shard_id"]) for r in rows)

    def _insert_checkpoint_tx(
        self,
        new_rev: int,
        ckpt_id: str,
        batch_id: str,
        model_state: BiomassModelState,
        guard_rule_version: str,
        note: str,
        now: str,
        calibration_phase: str = "PUBLISHED",
        calibration_rev: int = 0,
    ) -> CheckpointSnapshot:
        active_ids = self._active_shard_ids_tx(model_state.formula_version)
        self._conn.execute(
            "INSERT INTO checkpoint_snapshots (optimistic_rev, checkpoint_id, formula_version, batch_id, "
            "model_state_json, active_shards_json, guard_rule_version, note, created_at, calibration_phase, calibration_rev) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (new_rev, ckpt_id, model_state.formula_version, batch_id, json.dumps(model_state.to_dict(), sort_keys=True),
             json.dumps(list(active_ids)), guard_rule_version, note, now, calibration_phase, calibration_rev),
        )
        return CheckpointSnapshot(
            ckpt_id, model_state.formula_version, new_rev, batch_id, model_state, active_ids,
            guard_rule_version, now, note, calibration_phase, calibration_rev,
        )

    def current_rev(self) -> int:
        with self._lock:
            row = self._conn.execute("SELECT COALESCE(MAX(optimistic_rev), 0) AS rev FROM checkpoint_snapshots").fetchone()
            return int(row["rev"]) if row else 0

    def find_receipt(self, batch_fingerprint: str) -> BatchReceipt | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM batch_receipts WHERE batch_fingerprint = ?", (batch_fingerprint,)).fetchone()
            if row is None:
                return None
            return BatchReceipt(
                str(row["batch_fingerprint"]), str(row["batch_id"]), str(row["formula_version"]),
                int(row["checkpoint_rev"]), int(row["valid_count"]), True, str(row["created_at"]),
            )

    def get_checkpoint_by_rev(self, optimistic_rev: int) -> CheckpointSnapshot | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM checkpoint_snapshots WHERE optimistic_rev = ?", (optimistic_rev,)).fetchone()
            return None if row is None else self._row_to_checkpoint(row)

    def latest_checkpoint(self, formula_version: str | None = None) -> CheckpointSnapshot | None:
        with self._lock:
            sql = "SELECT * FROM checkpoint_snapshots "
            params: tuple[object, ...] = ()
            if formula_version is not None:
                sql += "WHERE formula_version = ? "
                params = (formula_version,)
            row = self._conn.execute(sql + "ORDER BY optimistic_rev DESC LIMIT 1", params).fetchone()
            return None if row is None else self._row_to_checkpoint(row)

    def list_checkpoints(self, limit: int = 20) -> list[CheckpointSnapshot]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM checkpoint_snapshots ORDER BY optimistic_rev DESC LIMIT ?", (int(limit),)).fetchall()
            return [self._row_to_checkpoint(r) for r in rows]

    def list_active_shards(self, formula_version: str | None = None) -> list[ShardLedgerEntry]:
        with self._lock:
            sql = "SELECT * FROM shard_ledger WHERE status = 'ACTIVE' "
            params: tuple[object, ...] = ()
            if formula_version is not None:
                sql += "AND formula_version = ? "
                params = (formula_version,)
            rows = self._conn.execute(sql + "ORDER BY shard_id ASC", params).fetchall()
            return [self._row_to_shard(r) for r in rows]

    def get_shard(self, shard_id: str) -> ShardLedgerEntry | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM shard_ledger WHERE shard_id = ?", (shard_id,)).fetchone()
            return None if row is None else self._row_to_shard(row)

    def commit_batch_checkpoint(
        self,
        batch_id: str,
        batch_fingerprint: str,
        model_state: BiomassModelState,
        shards: Sequence[TowerMomentShard],
        guard_summary: GuardSummary,
        expected_rev: int | None = None,
        note: str = "",
        calibration_phase: str = "PUBLISHED",
        calibration_rev: int = 0,
    ) -> tuple[BatchReceipt, CheckpointSnapshot]:
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                existing = self._conn.execute("SELECT * FROM batch_receipts WHERE batch_fingerprint = ?", (batch_fingerprint,)).fetchone()
                if existing is not None:
                    ckpt_row = self._conn.execute(
                        "SELECT * FROM checkpoint_snapshots WHERE optimistic_rev = ?", (int(existing["checkpoint_rev"]),)
                    ).fetchone()
                    self._conn.execute("COMMIT;")
                    receipt = BatchReceipt(
                        str(existing["batch_fingerprint"]), str(existing["batch_id"]), str(existing["formula_version"]),
                        int(existing["checkpoint_rev"]), int(existing["valid_count"]), True, str(existing["created_at"]),
                    )
                    return receipt, self._row_to_checkpoint(ckpt_row)

                rev_row = self._conn.execute("SELECT COALESCE(MAX(optimistic_rev), 0) AS rev FROM checkpoint_snapshots").fetchone()
                actual_rev = int(rev_row["rev"]) if rev_row else 0
                if expected_rev is not None and expected_rev != actual_rev:
                    raise OptimisticLockConflict(expected_rev=expected_rev, actual_rev=actual_rev)

                self._conn.execute(
                    "INSERT OR IGNORE INTO formula_versions (formula_version, description, created_at) VALUES (?, ?, ?)",
                    (model_state.formula_version, f"auto-registered via {batch_id}", now),
                )
                for shard in shards:
                    if not shard.is_empty():
                        self._conn.execute(
                            "INSERT OR REPLACE INTO shard_ledger (shard_id, batch_id, formula_version, status, valid_count, "
                            "total_weight, shard_payload_json, retract_reason, updated_at) VALUES (?, ?, ?, 'ACTIVE', ?, ?, ?, NULL, ?)",
                            (shard.shard_id, batch_id, shard.formula_version, shard.valid_count, shard.total_weight, json.dumps(shard.to_dict(), sort_keys=True), now),
                        )

                new_rev = actual_rev + 1
                snapshot = self._insert_checkpoint_tx(
                    new_rev, f"ckpt-{model_state.formula_version}-r{new_rev:04d}", batch_id,
                    model_state, guard_summary.rule_version, note, now,
                    calibration_phase=calibration_phase, calibration_rev=calibration_rev,
                )
                valid_total = sum(s.valid_count for s in shards if not s.is_empty())
                self._conn.execute(
                    "INSERT INTO batch_receipts (batch_fingerprint, batch_id, formula_version, checkpoint_rev, valid_count, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (batch_fingerprint, batch_id, model_state.formula_version, new_rev, valid_total, now),
                )
                self._conn.execute("COMMIT;")
            except Exception:
                self._safe_rollback()
                raise
        return BatchReceipt(batch_fingerprint, batch_id, model_state.formula_version, new_rev, valid_total, False, now), snapshot

    def retract_shard(
        self,
        shard_id: str,
        reason: str,
        rebuilt_state: BiomassModelState | None = None,
        guard_rule_version: str = "guard-v1",
    ) -> tuple[ShardLedgerEntry, CheckpointSnapshot | None]:
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                if self._conn.execute("SELECT 1 FROM shard_ledger WHERE shard_id = ?", (shard_id,)).fetchone() is None:
                    raise KeyError(f"Shard not found in ledger: {shard_id}")
                self._conn.execute(
                    "UPDATE shard_ledger SET status = 'RETRACTED', retract_reason = ?, updated_at = ? WHERE shard_id = ?",
                    (reason, now, shard_id),
                )
                updated_entry = self._row_to_shard(
                    self._conn.execute("SELECT * FROM shard_ledger WHERE shard_id = ?", (shard_id,)).fetchone()
                )
                rollback_snapshot: CheckpointSnapshot | None = None
                if rebuilt_state is not None:
                    rev_row = self._conn.execute("SELECT COALESCE(MAX(optimistic_rev), 0) AS rev FROM checkpoint_snapshots").fetchone()
                    new_rev = (int(rev_row["rev"]) if rev_row else 0) + 1
                    rollback_snapshot = self._insert_checkpoint_tx(
                        new_rev, f"ckpt-{rebuilt_state.formula_version}-r{new_rev:04d}-rb", f"rollback:{shard_id}",
                        rebuilt_state, guard_rule_version, f"retracted {shard_id}: {reason}", now,
                    )
                self._conn.execute("COMMIT;")
                return updated_entry, rollback_snapshot
            except Exception:
                self._safe_rollback()
                raise

    # ------------------------------------------------------------------
    # Scaler recipe persistence (drives deterministic restart behaviour)
    # ------------------------------------------------------------------

    def save_scaler_recipe(self, recipe: ScalerRecipe, phase: str, calibration_rev: int) -> None:
        """Persist (or replace) the scaler recipe bound to a formula calibration revision."""
        now = _utc_now()
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO scaler_recipes (formula_version, calibration_rev, phase, recipe_json, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (recipe.formula_version, int(calibration_rev), phase,
                 json.dumps(recipe.to_dict(), sort_keys=True), now),
            )

    def load_scaler_recipe(self, formula_version: str) -> StoredScalerRecipe | None:
        """Load the most recently persisted scaler recipe for a formula, independent of phase."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM scaler_recipes WHERE formula_version = ? ORDER BY calibration_rev DESC LIMIT 1",
                (formula_version,),
            ).fetchone()
            if row is None:
                return None
            return StoredScalerRecipe(
                str(row["formula_version"]), int(row["calibration_rev"]), str(row["phase"]),
                ScalerRecipe.from_dict(json.loads(row["recipe_json"])), str(row["created_at"]),
            )

    def load_published_scaler_recipe(self, formula_version: str) -> StoredScalerRecipe | None:
        """Load the recipe bound to the currently published calibration revision, if any."""
        status = self.get_calibration_status(formula_version)
        if status is None or not status.is_published:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM scaler_recipes WHERE formula_version = ? AND calibration_rev = ?",
                (formula_version, status.calibration_rev),
            ).fetchone()
            if row is None:
                return None
            return StoredScalerRecipe(
                str(row["formula_version"]), int(row["calibration_rev"]), str(row["phase"]),
                ScalerRecipe.from_dict(json.loads(row["recipe_json"])), str(row["created_at"]),
            )

    # ------------------------------------------------------------------
    # Calibration lifecycle (warm-up gate before an official calibration)
    # ------------------------------------------------------------------

    def ensure_calibration_lifecycle(self, formula_version: str, publish_threshold: int) -> CalibrationStatus:
        """Return the lifecycle row for a formula, creating a WARMUP row on first contact."""
        now = _utc_now()
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM calibration_lifecycle WHERE formula_version = ?", (formula_version,)
            ).fetchone()
            if row is None:
                self._conn.execute(
                    "INSERT INTO calibration_lifecycle (formula_version, phase, calibration_rev, "
                    "qualified_sample_count, publish_threshold, published_checkpoint_rev, updated_at) "
                    "VALUES (?, 'WARMUP', 0, 0, ?, NULL, ?)",
                    (formula_version, int(publish_threshold), now),
                )
                row = self._conn.execute(
                    "SELECT * FROM calibration_lifecycle WHERE formula_version = ?", (formula_version,)
                ).fetchone()
            return self._row_to_calibration(row)

    def get_calibration_status(self, formula_version: str) -> CalibrationStatus | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM calibration_lifecycle WHERE formula_version = ?", (formula_version,)
            ).fetchone()
            return None if row is None else self._row_to_calibration(row)

    def list_calibration_statuses(self) -> list[CalibrationStatus]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM calibration_lifecycle ORDER BY formula_version ASC"
            ).fetchall()
            return [self._row_to_calibration(row) for row in rows]

    @staticmethod
    def _row_to_calibration(row: sqlite3.Row) -> CalibrationStatus:
        published_rev = row["published_checkpoint_rev"]
        return CalibrationStatus(
            str(row["formula_version"]), str(row["phase"]), int(row["calibration_rev"]),
            int(row["qualified_sample_count"]), int(row["publish_threshold"]),
            None if published_rev is None else int(published_rev), str(row["updated_at"]),
        )

    def increment_qualified_count(self, formula_version: str, added: int) -> CalibrationStatus:
        with self._lock:
            self._conn.execute(
                "UPDATE calibration_lifecycle SET qualified_sample_count = qualified_sample_count + ?, updated_at = ? "
                "WHERE formula_version = ?",
                (int(added), _utc_now(), formula_version),
            )
            row = self._conn.execute(
                "SELECT * FROM calibration_lifecycle WHERE formula_version = ?", (formula_version,)
            ).fetchone()
            if row is None:
                raise KeyError(f"Calibration lifecycle missing for formula: {formula_version}")
            return self._row_to_calibration(row)

    def tag_checkpoint_calibration(self, optimistic_rev: int, phase: str, calibration_rev: int) -> None:
        """Relabel an existing checkpoint with the current formula calibration phase/revision."""
        with self._lock:
            self._conn.execute(
                "UPDATE checkpoint_snapshots SET calibration_phase = ?, calibration_rev = ? WHERE optimistic_rev = ?",
                (phase, int(calibration_rev), int(optimistic_rev)),
            )

    def mark_calibration_published(
        self, formula_version: str, calibration_rev: int, published_checkpoint_rev: int
    ) -> CalibrationStatus:
        with self._lock:
            self._conn.execute(
                "UPDATE calibration_lifecycle SET phase = 'PUBLISHED', calibration_rev = ?, "
                "published_checkpoint_rev = ?, updated_at = ? WHERE formula_version = ?",
                (int(calibration_rev), int(published_checkpoint_rev), _utc_now(), formula_version),
            )
            row = self._conn.execute(
                "SELECT * FROM calibration_lifecycle WHERE formula_version = ?", (formula_version,)
            ).fetchone()
            if row is None:
                raise KeyError(f"Calibration lifecycle missing for formula: {formula_version}")
            return self._row_to_calibration(row)

    # ------------------------------------------------------------------
    # Qualified sample staging (survives restarts; only guard-accepted rows)
    # ------------------------------------------------------------------

    def stage_qualified_samples(
        self, formula_version: str, entries: Sequence[tuple[tuple[str, int, int], dict[str, Any], float]]
    ) -> int:
        """Insert guard-accepted raw samples, skipping any canonical key already staged. Returns rows inserted."""
        if not entries:
            return 0
        now = _utc_now()
        inserted = 0
        with self._lock:
            for (tank_id, harvest_ts, sample_seq), payload, adjusted_weight in entries:
                cur = self._conn.execute(
                    "INSERT OR IGNORE INTO staged_qualified_samples (formula_version, tank_id, harvest_ts, sample_seq, "
                    "sample_payload_json, adjusted_weight, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (formula_version, str(tank_id), int(harvest_ts), int(sample_seq),
                     json.dumps(payload, sort_keys=True), float(adjusted_weight), now),
                )
                inserted += cur.rowcount
        return inserted

    def load_staged_qualified_samples(self, formula_version: str) -> list[StagedQualifiedSample]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM staged_qualified_samples WHERE formula_version = ? "
                "ORDER BY tank_id ASC, harvest_ts ASC, sample_seq ASC",
                (formula_version,),
            ).fetchall()
            return [
                StagedQualifiedSample(
                    str(row["formula_version"]),
                    (str(row["tank_id"]), int(row["harvest_ts"]), int(row["sample_seq"])),
                    json.loads(row["sample_payload_json"]), float(row["adjusted_weight"]), str(row["created_at"]),
                )
                for row in rows
            ]

    def clear_staged_qualified_samples(self, formula_version: str) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM staged_qualified_samples WHERE formula_version = ?", (formula_version,))

    def count_staged_qualified_samples(self, formula_version: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM staged_qualified_samples WHERE formula_version = ?", (formula_version,)
            ).fetchone()
            return int(row["cnt"]) if row else 0

    def close(self) -> None:
        with self._lock:
            self._conn.close()
