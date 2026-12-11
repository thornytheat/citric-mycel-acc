"""Top-level orchestration pipeline wiring all seven citric acid fermentation subpackages."""

from __future__ import annotations

import json
from pathlib import Path
import random
import threading
from typing import Any, Mapping, Sequence

from citric_mycel_acc.aerator_agg import AeratorAggService, TowerMomentShard
from citric_mycel_acc.biomass_step import BiomassModelState, BiomassStepService, OptimizerConfig
from citric_mycel_acc.broth_capture import BrothCaptureService, BrothSample, GrowthWindow
from citric_mycel_acc.broth_capture.contracts import FEATURE_NAMES
from citric_mycel_acc.ferment_store import (
    CalibrationStatus,
    FermentStoreService,
    OptimisticLockConflict,
)
from citric_mycel_acc.ferment_store.service import _utc_now
from citric_mycel_acc.spores_guard import GuardPolicy, SporesGuardService
from citric_mycel_acc.sugar_rescale import ScalerRecipe, SugarRescaleService
from citric_mycel_acc.yield_reconcile import YieldReconcileService


def _default_config_dir() -> Path:
    return Path(__file__).resolve().parents[2] / "config"


def generate_synthetic_broth(
    num_samples: int = 48,
    seed: int = 202611,
    formula_version: str = "citric-f2026.1",
    base_ts: int = 10_000,
    include_anomalies: bool = False,
) -> list[dict[str, Any]]:
    """Generate deterministic citric acid fed-batch fermentation telemetry records."""
    rng = random.Random(seed)
    tanks = ("TANK-A01", "TANK-A02", "TANK-B01", "TANK-B02")
    records: list[dict[str, Any]] = []
    for idx in range(num_samples):
        sugar = rng.uniform(55.0, 175.0)
        aeration = rng.uniform(0.55, 1.45)
        agitation = rng.uniform(1.2, 4.2)
        o2 = rng.uniform(22.0, 62.0)
        ph = rng.uniform(2.4, 4.1)
        biomass = max(4.0, min(68.0, 6.5 + 0.085 * sugar + 4.2 * aeration + 1.65 * agitation + 0.12 * o2 - 1.15 * ph + rng.uniform(-0.35, 0.35)))
        records.append({
            "tank_id": tanks[idx % len(tanks)], "harvest_ts": base_ts + idx * 900, "sample_seq": idx + 1,
            "formula_version": formula_version, "residual_sugar_g_l": round(sugar, 4),
            "aeration_vvm": round(aeration, 4), "agitation_kw_m3": round(agitation, 4),
            "dissolved_o2_pct": round(o2, 4), "broth_ph": round(ph, 4),
            "dry_biomass_g_l": round(biomass, 4), "sample_weight": round(rng.uniform(0.8, 1.4), 4), "is_padding": False,
        })

    if include_anomalies and num_samples >= 8:
        records.extend([
            {"tank_id": "TANK-A01", "harvest_ts": base_ts + 3600, "sample_seq": 9001, "formula_version": formula_version,
             "residual_sugar_g_l": 265.0, "aeration_vvm": 1.65, "agitation_kw_m3": 3.4, "dissolved_o2_pct": 34.0,
             "broth_ph": 2.9, "dry_biomass_g_l": 41.5, "sample_weight": 1.1, "is_padding": False},
            {"tank_id": "TANK-B02", "harvest_ts": base_ts + 4500, "sample_seq": 9002, "formula_version": formula_version,
             "residual_sugar_g_l": 240.0, "aeration_vvm": 0.65, "agitation_kw_m3": 1.1, "dissolved_o2_pct": 3.2,
             "broth_ph": 1.75, "dry_biomass_g_l": 5.1, "sample_weight": 1.0, "is_padding": False},
            {"tank_id": "__PAD__", "harvest_ts": base_ts + 5000, "sample_seq": 9003, "formula_version": formula_version,
             "residual_sugar_g_l": 0.0, "aeration_vvm": 0.0, "agitation_kw_m3": 0.0, "dissolved_o2_pct": 0.0,
             "broth_ph": 0.0, "dry_biomass_g_l": 0.0, "sample_weight": 0.0, "is_padding": True},
        ])
    return records


class CitricAlignmentPipeline:
    """End-to-end orchestrator for citric acid mycelial dry-weight alignment and checkpointing.

    Calibration lifecycle per formula version:

    * ``WARMUP`` — every submitted batch still gets a provisional checkpoint for workshop
      reconciliation, but the official calibration is not published yet. Guard-accepted raw
      samples are staged in SQLite and the scaler recipe is fitted only from those qualified
      slots, so rejected contamination / out-of-bounds readings can never shape the scaling.
    * ``PUBLISHED`` — once the qualified sample count reaches ``publish_threshold`` the service
      deterministically rebuilds one official calibration from the full staged qualified set,
      publishes an immutable checkpoint, and subsequent batches continue from it.

    All state required to continue (scaler recipes, lifecycle rows, staged qualified samples,
    checkpoints) lives in the SQLite WAL store, which makes a restarted continuation bit-for-bit
    identical to an uninterrupted run.
    """

    def __init__(self, db_path: str | Path = ":memory:", config_dir: str | Path | None = None) -> None:
        cfg_root = Path(config_dir) if config_dir is not None else _default_config_dir()
        broth_cfg = self._load_json_if_exists(cfg_root / "broth_spec.json")
        guard_cfg = self._load_json_if_exists(cfg_root / "aeration_limits.json")

        self._default_formula = str(broth_cfg.get("formula_version", "citric-f2026.1"))
        self._precision = int(broth_cfg.get("precision_digits", 50))
        self._publish_threshold = int(broth_cfg.get("calibration_publish_threshold", 32))
        if self._publish_threshold <= 0:
            raise ValueError("calibration_publish_threshold must be a positive integer")
        self._opt_config = OptimizerConfig(
            float(broth_cfg.get("learning_rate", 0.08)), float(broth_cfg.get("ridge_lambda", 0.01)),
            float(broth_cfg.get("momentum_beta", 0.65)), float(broth_cfg.get("grad_clip_norm", 12.0)), self._precision,
        )
        sentinels = tuple(float(s) for s in broth_cfg.get("missing_sentinels", (-999.0, -9999.0, -1e9)))
        self._capture = BrothCaptureService(default_formula=self._default_formula)
        self._rescale = SugarRescaleService(sentinels=sentinels, precision_digits=self._precision)
        self._agg = AeratorAggService(precision_digits=self._precision)
        self._guard = SporesGuardService(GuardPolicy.from_dict(guard_cfg) if guard_cfg else GuardPolicy.default_policy(), sentinels)
        self._store = FermentStoreService(db_path=db_path)
        self._reconcile = YieldReconcileService(precision_digits=self._precision)
        self._lock = threading.RLock()

        # One stepper per formula version; restored from the latest persisted checkpoint so the
        # in-memory weights/momentum always match what a continuously running process would hold.
        self._dim = len(FEATURE_NAMES)
        self._steppers: dict[str, BiomassStepService] = {}
        self._restore_steppers_from_store()

    @staticmethod
    def _load_json_if_exists(path: Path) -> dict[str, Any]:
        return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}

    def _restore_steppers_from_store(self) -> None:
        latest_by_formula: dict[str, Any] = {}
        for checkpoint in self._store.list_checkpoints(limit=10_000):
            formula = checkpoint.model_state.formula_version
            incumbent = latest_by_formula.get(formula)
            if incumbent is None or checkpoint.optimistic_rev > incumbent.optimistic_rev:
                latest_by_formula[formula] = checkpoint
        for formula, checkpoint in latest_by_formula.items():
            self._steppers[formula] = BiomassStepService(
                formula, len(checkpoint.model_state.weights), self._opt_config, checkpoint.model_state
            )

    def _stepper_for(self, formula: str) -> BiomassStepService:
        stepper = self._steppers.get(formula)
        if stepper is None:
            latest = self._store.latest_checkpoint(formula_version=formula)
            state = latest.model_state if latest is not None else BiomassModelState.initial(formula, self._dim)
            stepper = BiomassStepService(formula, len(state.weights), self._opt_config, state)
            self._steppers[formula] = stepper
        return stepper

    @property
    def store(self) -> FermentStoreService:
        return self._store

    @property
    def guard(self) -> SporesGuardService:
        return self._guard

    @property
    def stepper(self) -> BiomassStepService:
        # Backwards-compatible handle for callers that used the single-formula stepper.
        return self._stepper_for(self._default_formula)

    @property
    def publish_threshold(self) -> int:
        return self._publish_threshold

    def health_status(self) -> dict[str, Any]:
        with self._lock:
            latest = self._store.latest_checkpoint()
            calibrations = {row.formula_version: row.to_dict() for row in self._store.list_calibration_statuses()}
            return {
                "status": "ok", "formula_version": self.stepper.state.formula_version,
                "checkpoint_rev": self._store.current_rev(), "active_shards": len(self._store.list_active_shards()),
                "guard_rule_version": self._guard.policy.rule_version, "journal_mode": self._store.journal_mode(),
                "latest_checkpoint_id": latest.checkpoint_id if latest else None,
                "calibrations": calibrations,
            }

    # ------------------------------------------------------------------
    # Calibration helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _qualified_slots(capture, guard_summary):
        """Capture slots that survived the guard with a strictly positive effective weight."""
        return [
            slot for slot, adjusted_weight in zip(capture.slots, guard_summary.adjusted_weights)
            if slot.is_valid and adjusted_weight > 0.0
        ]

    @staticmethod
    def _reject_mixed_formula(capture, active_formula: str) -> None:
        """Fail loudly if a batch tagged for one formula carries records of another formula."""
        offenders = sorted({
            slot.sample.formula_version
            for slot in capture.slots
            if slot.sample.formula_version != active_formula
        })
        if offenders:
            raise ValueError(
                f"Mixed formula versions in batch: expected {active_formula}, found {offenders}"
            )

    def _fit_qualified_recipe(self, qualified_slots: Sequence[Any], formula: str) -> ScalerRecipe:
        # The scaler only sees guard-accepted slots: rejected / contaminated readings can never
        # shift the means and standard deviations that define the official calibration.
        return self._rescale.fit_recipe(list(qualified_slots), formula, f"scaler-{formula}")

    def _rebuild_published_calibration(
        self, formula: str, status: CalibrationStatus, guard_rule_version: str
    ) -> tuple[BiomassModelState, ScalerRecipe, int]:
        """Deterministically fit one official calibration from every staged qualified sample."""
        staged = self._store.load_staged_qualified_samples(formula)
        records = [entry.sample_payload for entry in staged]
        capture = self._capture.ingest_raw(records, default_formula=formula)
        recipe = self._rescale.fit_recipe(capture.slots, formula, f"scaler-{formula}:published")
        weight_overrides = tuple(entry.adjusted_weight for entry in staged)
        scaled = self._rescale.transform_slots(capture.slots, recipe=recipe, weight_overrides=weight_overrides)

        by_tower: dict[str, list[Any]] = {}
        for item in scaled:
            if item.is_valid and item.effective_weight > 0.0:
                by_tower.setdefault(item.tank_id, []).append(item)
        official_shards = [
            self._agg.reduce_samples(by_tower[tid], f"published:{formula}:{tid}", formula)
            for tid in sorted(by_tower)
        ]

        dim = self._dim
        rebuilder = BiomassStepService(formula, dim, self._opt_config, BiomassModelState.initial(formula, dim))
        if official_shards:
            merged = self._agg.merge_shards(official_shards, f"published-merged:{formula}")
            rebuilder.accumulate_shard(merged)
        published_state = rebuilder.commit_step(expected_formula_version=formula).new_state

        calibration_rev = status.calibration_rev + 1
        self._store.save_scaler_recipe(recipe, phase="PUBLISHED", calibration_rev=calibration_rev)
        now_rev = self._store.current_rev() + 1
        checkpoint = self._store._insert_checkpoint_tx(
            now_rev, f"ckpt-{formula}-r{now_rev:04d}-pub", f"publish:{formula}",
            published_state, guard_rule_version,
            f"official calibration from {len(staged)} qualified samples",
            _utc_now(),
            calibration_phase="PUBLISHED", calibration_rev=calibration_rev,
        )
        self._store.mark_calibration_published(formula, calibration_rev, checkpoint.optimistic_rev)
        self._steppers[formula] = BiomassStepService(
            formula, dim, self._opt_config, published_state
        )
        return published_state, recipe, checkpoint.optimistic_rev

    # ------------------------------------------------------------------
    # Main batch alignment
    # ------------------------------------------------------------------

    def align_batch(
        self,
        records: Sequence[Mapping[str, Any] | BrothSample],
        batch_id: str,
        formula_version: str | None = None,
        window: GrowthWindow | None = None,
        microbatch_size: int = 8,
        expected_rev: int | None = None,
        verify_invariance: bool = False,
    ) -> dict[str, Any]:
        with self._lock:
            active_formula = formula_version or self._default_formula
            capture = self._capture.ingest_raw(records, window=window, default_formula=active_formula)
            self._reject_mixed_formula(capture, active_formula)
            fingerprint = self._capture.compute_batch_fingerprint(capture.slots, active_formula)

            existing = self._store.find_receipt(fingerprint)
            if existing is not None:
                ckpt = self._store.get_checkpoint_by_rev(existing.checkpoint_rev)
                status = self._store.get_calibration_status(active_formula)
                return {
                    "receipt": existing.to_dict(), "checkpoint": ckpt.to_dict() if ckpt else None, "replayed": True,
                    "calibration": status.to_dict() if status is not None else None,
                    "capture": {"total_received": capture.total_received, "valid_count": capture.valid_count,
                                "trimmed_out_count": capture.trimmed_out_count, "masked_count": capture.masked_count},
                }

            if expected_rev is not None and expected_rev != self._store.current_rev():
                raise OptimisticLockConflict(expected_rev=expected_rev, actual_rev=self._store.current_rev())

            status = self._store.ensure_calibration_lifecycle(active_formula, self._publish_threshold)
            guard_summary = self._guard.evaluate_batch(capture.slots)
            qualified = self._qualified_slots(capture, guard_summary)

            publication_event: dict[str, Any] | None = None

            if status.is_published:
                # Continue from the immutable published calibration; the recipe is fixed.
                stored_recipe = self._store.load_published_scaler_recipe(active_formula)
                if stored_recipe is None:
                    raise RuntimeError(f"Formula {active_formula} is PUBLISHED but no scaler recipe was persisted")
                recipe = stored_recipe.recipe
                calibration_rev = status.calibration_rev
            else:
                # Warm-up: persist every guard-accepted raw sample so the official calibration can
                # be rebuilt deterministically after any restart.
                stage_entries = [
                    (
                        slot.canonical_key,
                        slot.sample.to_dict(),
                        float(guard_summary.adjusted_weights[idx]),
                    )
                    for idx, slot in enumerate(capture.slots)
                    if slot.is_valid and guard_summary.adjusted_weights[idx] > 0.0
                ]
                self._store.stage_qualified_samples(active_formula, stage_entries)
                status = self._store.increment_qualified_count(active_formula, len(qualified))

                stored_recipe = self._store.load_scaler_recipe(active_formula)
                if stored_recipe is None:
                    recipe = self._fit_qualified_recipe(qualified, active_formula)
                    self._store.save_scaler_recipe(recipe, phase="WARMUP", calibration_rev=0)
                else:
                    recipe = stored_recipe.recipe
                calibration_rev = 0

            scaled = self._rescale.transform_slots(
                capture.slots, recipe=recipe, weight_overrides=guard_summary.adjusted_weights
            )
            by_tower: dict[str, list[Any]] = {}
            for item in scaled:
                if item.is_valid and item.effective_weight > 0.0:
                    by_tower.setdefault(item.tank_id, []).append(item)
            tower_shards = [
                self._agg.reduce_samples(by_tower[tid], f"{batch_id}:{tid}", active_formula)
                for tid in sorted(by_tower)
            ]

            # Each formula version owns an isolated stepper restored from its own latest
            # checkpoint, so weights and momentum never leak across formulas. A version switch is
            # reported once, when this formula's stepper first appears alongside another formula.
            already_tracked = active_formula in self._steppers
            other_formulas = {name for name in self._steppers if name != active_formula}
            stepper = self._stepper_for(active_formula)
            pre_state = stepper.state
            reset_triggered = (not already_tracked) and bool(other_formulas)
            if reset_triggered and stepper.state.version_switches == 0 and stepper.state.step_count == 0:
                stepper.note_version_switch()

            step_chunk = max(1, int(microbatch_size))
            for idx in range(0, len(scaled), step_chunk):
                stepper.accumulate_samples(scaled[idx : idx + step_chunk], formula_version=active_formula)
            step_res = stepper.commit_step(expected_formula_version=active_formula)

            phase = "PUBLISHED" if status.is_published else "WARMUP"
            receipt, checkpoint = self._store.commit_batch_checkpoint(
                batch_id, fingerprint, step_res.new_state, tower_shards, guard_summary,
                expected_rev=expected_rev, note=f"aligned {len(tower_shards)} tower shards",
                calibration_phase=phase, calibration_rev=calibration_rev,
            )
            reconcile = self._reconcile.reconcile_step(scaled, pre_state, step_res.new_state, checkpoint)

            # The service itself decides when an official calibration is publishable. Reaching the
            # threshold freezes one immutable calibration rebuilt from the whole qualified set.
            # The batch's own provisional checkpoint stays bound to its receipt; the official
            # calibration checkpoint is exposed separately through the publication event.
            if not status.is_published and status.qualified_sample_count >= status.publish_threshold:
                _, published_recipe, published_rev = self._rebuild_published_calibration(
                    active_formula, status, guard_summary.rule_version
                )
                status = self._store.get_calibration_status(active_formula) or status
                self._store.clear_staged_qualified_samples(active_formula)
                publication_event = {
                    "published": True,
                    "calibration_rev": status.calibration_rev,
                    "checkpoint_rev": published_rev,
                    "qualified_sample_count": status.qualified_sample_count,
                    "recipe_version": published_recipe.recipe_version,
                }

            result: dict[str, Any] = {
                "receipt": receipt.to_dict(), "checkpoint": checkpoint.to_dict(), "replayed": receipt.replayed,
                "version_reset_triggered": reset_triggered or step_res.version_reset_triggered,
                "calibration": (self._store.get_calibration_status(active_formula) or status).to_dict(),
                "publication": publication_event,
                "capture": {
                    "total_received": capture.total_received, "in_window_count": capture.in_window_count,
                    "trimmed_out_count": capture.trimmed_out_count, "valid_count": capture.valid_count,
                    "masked_count": capture.masked_count, "dropped_reasons": dict(capture.dropped_reasons),
                },
                "guard_summary": {
                    "rule_version": guard_summary.rule_version, "passed_count": guard_summary.passed_count,
                    "tail_preserved_count": guard_summary.tail_preserved_count,
                    "downweighted_count": guard_summary.downweighted_count, "rejected_count": guard_summary.rejected_count,
                },
                "step": {
                    "valid_sample_count": step_res.valid_sample_count,
                    "total_effective_weight": round(step_res.total_effective_weight, 6),
                    "grad_norm_before_clip": round(step_res.grad_norm_before_clip, 6), "was_clipped": step_res.was_clipped,
                },
                "reconciliation": reconcile.to_dict(),
            }
            if verify_invariance:
                inv = self._reconcile.verify_five_way_invariance(scaled, pre_state, self._opt_config, max(2, microbatch_size // 2))
                result["five_way_invariance"] = inv.to_dict()
            return result

    def retract_shard(self, shard_id: str, reason: str) -> dict[str, Any]:
        with self._lock:
            target = self._store.get_shard(shard_id)
            if target is None:
                raise KeyError(f"Unknown shard_id: {shard_id}")
            formula = target.formula_version
            remaining = [
                TowerMomentShard.from_dict(entry.shard_payload)
                for entry in self._store.list_active_shards(formula_version=formula)
                if entry.shard_id != shard_id
            ]
            dim = len(self._stepper_for(formula).state.weights)
            rebuilder = BiomassStepService(formula, dim, self._opt_config, BiomassModelState.initial(formula, dim))
            if remaining:
                rebuilder.accumulate_shard(self._agg.merge_shards(remaining, f"rebuild:{formula}"))
                rebuilt_state = rebuilder.commit_step(expected_formula_version=formula).new_state
            else:
                rebuilt_state = rebuilder.state

            entry, snapshot = self._store.retract_shard(shard_id, reason, rebuilt_state, self._guard.policy.rule_version)
            self._stepper_for(formula).load_state(rebuilt_state)
            if snapshot is not None:
                status = self._store.get_calibration_status(formula)
                if status is not None:
                    # Keep the rollback checkpoint's calibration label consistent with the formula.
                    self._store.tag_checkpoint_calibration(
                        snapshot.optimistic_rev,
                        phase=status.phase,
                        calibration_rev=status.calibration_rev,
                    )
                    snapshot = self._store.get_checkpoint_by_rev(snapshot.optimistic_rev) or snapshot
            return {
                "retracted_shard_id": entry.shard_id, "status": entry.status, "reason": entry.retract_reason,
                "remaining_active_shards": len(remaining), "checkpoint": snapshot.to_dict() if snapshot else None,
            }

    def update_guard_rules(self, patch: Mapping[str, Any]) -> dict[str, Any]:
        with self._lock:
            updated = self._guard.update_policy(patch)
            return {"updated": True, "rule_version": updated.rule_version, "policy": updated.to_dict()}

    def run_benchmark(self, samples_count: int = 600, batch_size: int = 12) -> dict[str, Any]:
        raw = generate_synthetic_broth(num_samples=samples_count, seed=202611, formula_version=self._default_formula)
        capture = self._capture.ingest_raw(raw, default_formula=self._default_formula)
        recipe = self._rescale.fit_recipe(capture.slots, formula_version=self._default_formula)
        scaled = self._rescale.transform_slots(capture.slots, recipe=recipe)
        return self._reconcile.run_benchmark(scaled, batch_size=batch_size, formula_version=self._default_formula).to_dict()

    def run_fault_replay(self) -> dict[str, Any]:
        """Replay contamination downweighting, formula reset, idempotency, lock conflict, and rollback."""
        batch1_raw = generate_synthetic_broth(24, seed=141401, formula_version="citric-f2026.1", base_ts=10_000, include_anomalies=True)
        window = GrowthWindow(start_ts=10_000, end_ts=40_000)
        res1 = self.align_batch(batch1_raw, "fault-b1", "citric-f2026.1", window, 6, expected_rev=0, verify_invariance=True)
        replay_dup = self.align_batch(batch1_raw, "fault-b1-dup", "citric-f2026.1", window, 6)

        conflict_caught = False
        try:
            batch_extra = generate_synthetic_broth(8, seed=141402, formula_version="citric-f2026.1", base_ts=15_000)
            self.align_batch(batch_extra, "fault-conflict", "citric-f2026.1", expected_rev=0)
        except OptimisticLockConflict:
            conflict_caught = True

        shards = self._store.list_active_shards(formula_version="citric-f2026.1")
        retract_res = self.retract_shard(shards[-1].shard_id, "late QA contamination audit") if shards else None
        batch2_raw = generate_synthetic_broth(16, seed=141403, formula_version="citric-f2026.2", base_ts=20_000)
        res2 = self.align_batch(batch2_raw, "fault-b2", "citric-f2026.2", microbatch_size=4, verify_invariance=True)

        return {
            "batch1_guard": res1["guard_summary"],
            "batch1_five_way_invariant": res1["five_way_invariance"]["is_invariant"],
            "idempotent_replay_detected": bool(replay_dup["replayed"]),
            "optimistic_lock_conflict_caught": conflict_caught,
            "late_shard_retracted": retract_res["retracted_shard_id"] if retract_res else None,
            "formula_switch_reset_triggered": bool(res2["version_reset_triggered"]),
            "final_checkpoint_rev": self._store.current_rev(),
        }

    def close(self) -> None:
        self._store.close()
