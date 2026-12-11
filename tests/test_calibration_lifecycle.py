"""Unit tests for calibration lifecycle: restart parity, bad-reading quarantine, publish gate, and version binding."""

from __future__ import annotations

from pathlib import Path
import tempfile
import threading
import unittest
from urllib.request import Request, urlopen
import json

from citric_mycel_acc.http_api import create_http_server
from citric_mycel_acc.pipeline import CitricAlignmentPipeline, generate_synthetic_broth


def _state_vector(checkpoint_dict: dict) -> list:
    state = checkpoint_dict["model_state"]
    return [
        checkpoint_dict["optimistic_rev"],
        list(state["weights"]),
        state["bias"],
        list(state["momentum_w"]),
        state["momentum_b"],
        state["step_count"],
    ]


class TestCalibrationLifecycle(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db = Path(self._tmp.name) / "calib.sqlite3"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _batches(self) -> list[list[dict]]:
        return [
            generate_synthetic_broth(10, seed=1001, base_ts=10_000),
            generate_synthetic_broth(10, seed=1002, base_ts=20_000),
            generate_synthetic_broth(10, seed=1003, base_ts=30_000),
            generate_synthetic_broth(10, seed=1004, base_ts=40_000),
        ]

    def test_restarted_continuation_matches_continuous_run(self) -> None:
        formula = "citric-f2026.1"
        cont_db = Path(self._tmp.name) / "cont.sqlite3"
        restart_db = Path(self._tmp.name) / "restart.sqlite3"

        cont = CitricAlignmentPipeline(cont_db)
        cont._publish_threshold = 999
        for idx, batch in enumerate(self._batches()):
            cont.align_batch(batch, f"cont-{idx}", formula, microbatch_size=4)
        cont_sigs = [_state_vector(c.to_dict()) for c in cont.store.list_checkpoints(50)]
        cont.close()

        for idx, batch in enumerate(self._batches()):
            runner = CitricAlignmentPipeline(restart_db)
            runner._publish_threshold = 999
            runner.align_batch(batch, f"restart-{idx}", formula, microbatch_size=4)
            runner.close()
        revived = CitricAlignmentPipeline(restart_db)
        revived_sigs = [_state_vector(c.to_dict()) for c in revived.store.list_checkpoints(50)]
        revived.close()

        self.assertEqual(cont_sigs, revived_sigs)

    def test_restart_including_publication_event_is_deterministic(self) -> None:
        formula = "citric-f2026.1"

        def drive(db: Path, restart_every_batch: bool) -> list[tuple]:
            pipe: CitricAlignmentPipeline | None = None
            rows: list[tuple] = []
            for idx, batch in enumerate(self._batches()):
                if restart_every_batch:
                    if pipe is not None:
                        pipe.close()
                    pipe = CitricAlignmentPipeline(db)
                else:
                    pipe = pipe or CitricAlignmentPipeline(db)
                pipe._publish_threshold = 25
                res = pipe.align_batch(batch, f"b-{idx}", formula, microbatch_size=4)
                rows.append((
                    res["checkpoint"]["optimistic_rev"],
                    res["checkpoint"]["calibration_phase"],
                    res["checkpoint"]["calibration_rev"],
                ))
            assert pipe is not None
            pipe.close()
            return rows

        continuous = drive(Path(self._tmp.name) / "a.db", False)
        restarted = drive(Path(self._tmp.name) / "b.db", True)
        self.assertEqual(continuous, restarted)
        self.assertIn("PUBLISHED", [row[1] for row in continuous])

    def test_dirty_first_batch_cannot_shape_published_calibration(self) -> None:
        pipe = CitricAlignmentPipeline(self.db)
        pipe._publish_threshold = 25
        dirty = generate_synthetic_broth(16, seed=2001, include_anomalies=True)
        first = pipe.align_batch(dirty, "dirty", "citric-f2026.1", microbatch_size=4)

        self.assertEqual(first["calibration"]["phase"], "WARMUP")
        self.assertGreaterEqual(
            first["guard_summary"]["rejected_count"] + first["guard_summary"]["downweighted_count"], 1
        )
        self.assertIsNone(first["publication"])
        # A provisional checkpoint still exists for workshop reconciliation.
        self.assertEqual(first["checkpoint"]["calibration_phase"], "WARMUP")
        staged = pipe.store.count_staged_qualified_samples("citric-f2026.1")
        self.assertEqual(staged, first["calibration"]["qualified_sample_count"])
        # The guard rejected at least one in-bounds reading (contamination / out-of-bounds),
        # and that reading is absent from the persisted qualified staging set.
        self.assertGreaterEqual(first["guard_summary"]["rejected_count"], 1)
        raw_keys = {
            (s["tank_id"], s["harvest_ts"], s["sample_seq"])
            for s in generate_synthetic_broth(16, seed=2001, include_anomalies=True)
            if not s["is_padding"]
        }
        staged_keys = {entry.canonical_key for entry in pipe.store.load_staged_qualified_samples("citric-f2026.1")}
        self.assertTrue(staged_keys.issubset(raw_keys))
        self.assertEqual(len(staged_keys), staged)

        clean = generate_synthetic_broth(12, seed=2002, base_ts=80_000)
        second = pipe.align_batch(clean, "clean", "citric-f2026.1", microbatch_size=4)
        self.assertTrue(second["publication"]["published"])
        pub_rev = second["publication"]["checkpoint_rev"]
        published = pipe.store.get_checkpoint_by_rev(pub_rev)
        self.assertIsNotNone(published)
        assert published is not None
        self.assertEqual(published.calibration_phase, "PUBLISHED")
        # Staging area is released once the official calibration has been frozen.
        self.assertEqual(pipe.store.count_staged_qualified_samples("citric-f2026.1"), 0)

        # Restart: published recipe and weights survive and continue unchanged.
        pipe.close()
        revived = CitricAlignmentPipeline(self.db)
        recipe = revived.store.load_published_scaler_recipe("citric-f2026.1")
        self.assertIsNotNone(recipe)
        assert recipe is not None
        self.assertEqual(recipe.phase, "PUBLISHED")
        revived_latest = revived.store.latest_checkpoint("citric-f2026.1")
        assert revived_latest is not None
        self.assertEqual(revived_latest.model_state.weights, published.model_state.weights)
        revived.close()

    def test_post_publication_batches_bind_same_calibration_rev(self) -> None:
        pipe = CitricAlignmentPipeline(self.db)
        pipe._publish_threshold = 20
        results = []
        for idx in range(5):
            batch = generate_synthetic_broth(8, seed=3000 + idx, base_ts=50_000 + idx * 10_000)
            results.append(pipe.align_batch(batch, f"g-{idx}", "citric-f2026.1", microbatch_size=4))

        publish_idx = next(i for i, r in enumerate(results) if r["publication"])
        cal_rev = results[publish_idx]["publication"]["calibration_rev"]
        for later in results[publish_idx + 1:]:
            self.assertEqual(later["checkpoint"]["calibration_phase"], "PUBLISHED")
            self.assertEqual(later["checkpoint"]["calibration_rev"], cal_rev)
        pipe.close()

    def test_concurrent_batches_share_consistent_calibration_version(self) -> None:
        server = create_http_server(host="127.0.0.1", port=0, db_path=self.db)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        try:
            outcomes: dict[str, dict] = {}

            def post(batch_id: str, seed: int) -> None:
                body = json.dumps({
                    "batch_id": batch_id,
                    "formula_version": "citric-f2026.1",
                    "microbatch_size": 4,
                    "samples": generate_synthetic_broth(8, seed=seed, base_ts=60_000 + seed),
                }).encode("utf-8")
                req = Request(
                    f"http://127.0.0.1:{port}/citric/broth/align",
                    data=body, headers={"Content-Type": "application/json"}, method="POST",
                )
                with urlopen(req, timeout=10) as resp:
                    outcomes[batch_id] = json.loads(resp.read().decode("utf-8"))

            t1 = threading.Thread(target=post, args=("par-1", 4001))
            t2 = threading.Thread(target=post, args=("par-2", 4002))
            t1.start(); t2.start(); t1.join(); t2.join()

            revs = sorted(v["checkpoint"]["optimistic_rev"] for v in outcomes.values())
            self.assertEqual(revs, [1, 2])
            self.assertTrue(all(v["checkpoint"]["calibration_rev"] == 0 for v in outcomes.values()))
            self.assertTrue(all(v["checkpoint"]["calibration_phase"] == "WARMUP" for v in outcomes.values()))

            status, payload = self._get(f"http://127.0.0.1:{port}/citric/calibrations")
            self.assertEqual(status, 200)
            self.assertEqual(payload["calibrations"][0]["phase"], "WARMUP")
        finally:
            server.shutdown()
            server.server_close()
            server.pipeline.close()
            thread.join(timeout=2)

    @staticmethod
    def _get(url: str) -> tuple[int, dict]:
        with urlopen(url, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def test_idempotent_replay_returns_same_checkpoint_after_restart(self) -> None:
        formula = "citric-f2026.1"
        batch = generate_synthetic_broth(10, seed=5001, base_ts=70_000)
        first = CitricAlignmentPipeline(self.db)
        first._publish_threshold = 999
        r1 = first.align_batch(batch, "idem", formula, microbatch_size=4)
        first.close()

        revived = CitricAlignmentPipeline(self.db)
        revived._publish_threshold = 999
        r2 = revived.align_batch(batch, "idem-retry", formula, microbatch_size=4)
        self.assertTrue(r2["replayed"])
        self.assertEqual(
            _state_vector(r1["checkpoint"]), _state_vector(r2["checkpoint"])
        )
        revived.close()


if __name__ == "__main__":
    unittest.main()
