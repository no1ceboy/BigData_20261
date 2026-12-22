"""Task S03 tests: watermark lateness, dedup, pending conflicts, output modes, eviction, restart & immutable features."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import unittest

from freewaypulse.storage.schema import normalize as p01_normalize
from freewaypulse.streaming.portal_streaming import (
    BoundedPortalStreamProcessor,
    run_streaming_verification_job,
    to_p01_traffic_window,
)
from freewaypulse.streaming.portal_validation import validate_portal_batch_records

FIXTURES = Path(__file__).parent / "fixtures" / "portal_v1"


def _make_silver(det_id: int, start_iso: str, speed: float | None, rec_id: int, metadata: dict) -> dict:
    item = {
        "case": f"synthetic_{rec_id}",
        "raw": {
            "id": rec_id,
            "detector_id": det_id,
            "starttime": start_iso,
            "resolution": "00:05:00",
            "speed": speed,
            "occupancy": 5,
            "volume": 10,
            "countreadings": 15,
        },
    }
    return validate_portal_batch_records([item], metadata, input_mode="raw")["silver_rows"][0]


class S03StreamingStateTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.metadata = json.loads((FIXTURES / "metadata.json").read_text(encoding="utf-8"))
        cls.ml_v2 = json.loads((FIXTURES / "ml_weather_v2.json").read_text(encoding="utf-8"))
        cls.exp_stations = {"portal:freeway:42": 2, "portal:ramp:42": 1}

    def test_ordered_out_of_order_late_boundary_duplicate_and_conflict(self) -> None:
        proc = BoundedPortalStreamProcessor(
            dataset_id="s03-test",
            query_id="q-append",
            output_mode="append",
            watermark_seconds=600,  # 10 min
            expected_detectors_by_station=self.exp_stations,
        )
        # Batch 0: 00:00-08:00 (08:00Z) and 00:20-08:00 (08:20Z) -> watermark advances to 08:10Z
        # Window [08:00Z, 08:05Z) ends at 08:05Z <= 08:10Z -> finalized and emitted!
        r_0800_a = _make_silver(9001, "2026-11-02T00:00:00-08:00", 60.0, 1, self.metadata)
        r_0800_b = _make_silver(9002, "2026-11-02T00:00:00-08:00", 30.0, 2, self.metadata)
        r_0820_a = _make_silver(9001, "2026-11-02T00:20:00-08:00", 50.0, 3, self.metadata)
        b0 = proc.process_microbatch([r_0800_a, r_0800_b, r_0820_a], batch_id=0, batch_end_offset=2)
        self.assertEqual(b0["watermark_utc"], "2026-11-02T08:10:00Z")
        self.assertEqual(len(b0["emitted_windows"]), 1)
        self.assertEqual(b0["emitted_windows"][0]["window_start_utc"], "2026-11-02T08:00:00Z")
        self.assertEqual(b0["emitted_windows"][0]["mean_speed_mph"], 45.0)
        # Verify emitted provisional window normalizes cleanly under P01 storage schema
        p01_doc = to_p01_traffic_window(b0["emitted_windows"][0], run_id="s03-test-run", revision=1)
        p01_normalize("traffic_windows", p01_doc, "s03-test")

        # Batch 1:
        # - Exact duplicate of r_0820_a -> dropped as duplicate
        # - Out-of-order ON boundary (08:10Z == watermark 08:10Z) -> INCLUDED
        # - Late BEYOND watermark (08:05Z < watermark 08:10Z) -> DROPPED from state, ARCHIVED & pending_correction
        # - Conflicting revision for 08:20Z (different speed/id) -> pending_correction
        r_0810_boundary = _make_silver(9001, "2026-11-02T00:10:00-08:00", 40.0, 4, self.metadata)
        r_0805_late = _make_silver(9001, "2026-11-02T00:05:00-08:00", 55.0, 5, self.metadata)
        r_0820_conflict = _make_silver(9001, "2026-11-02T00:20:00-08:00", 15.0, 6, self.metadata)
        b1 = proc.process_microbatch(
            [r_0820_a, r_0810_boundary, r_0805_late, r_0820_conflict],
            batch_id=1,
            batch_end_offset=6,
        )
        self.assertEqual(b1["batch_duplicates"], 1)
        self.assertEqual(b1["batch_dropped_late"], 1)
        self.assertEqual(b1["batch_conflicts"], 1)
        # All 7 input rows preserved in archive BEFORE stateful drop!
        self.assertEqual(proc.get_state_metrics()["archived_rows"], 7)
        self.assertEqual(proc.pending_corrections[r_0805_late["event_id"]]["reason"], "late_beyond_watermark")
        self.assertEqual(proc.pending_corrections[r_0820_conflict["event_id"]]["reason"], "conflicting_revision")

    def test_append_update_and_bounded_complete_modes_separately(self) -> None:
        r1 = _make_silver(9001, "2026-11-02T00:00:00-08:00", 60.0, 1, self.metadata)
        r2 = _make_silver(9002, "2026-11-02T00:00:00-08:00", 30.0, 2, self.metadata)
        r3 = _make_silver(9003, "2026-11-02T00:00:00-08:00", 20.0, 3, self.metadata)  # ramp:42

        # Update mode emits provisional update on every microbatch
        p_upd = BoundedPortalStreamProcessor(
            dataset_id="s03-test", query_id="q-upd", output_mode="update", expected_detectors_by_station=self.exp_stations
        )
        u0 = p_upd.process_microbatch([r1], batch_id=0)
        u1 = p_upd.process_microbatch([r2], batch_id=1)
        self.assertEqual(u0["emitted_windows"][0]["mean_speed_mph"], 60.0)
        self.assertEqual(u1["emitted_windows"][0]["mean_speed_mph"], 45.0)

        # Complete mode constrains domain explicitly (only 9001 & 9002 allowed; 9003 bounded-dropped)
        p_cmp = BoundedPortalStreamProcessor(
            dataset_id="s03-test",
            query_id="q-cmp",
            output_mode="complete",
            expected_detectors_by_station=self.exp_stations,
            allowed_complete_detectors={"portal:detector:9001", "portal:detector:9002"},
        )
        c0 = p_cmp.process_microbatch([r1, r3], batch_id=0)
        self.assertEqual(len(c0["emitted_windows"]), 1)
        self.assertEqual(c0["emitted_windows"][0]["entity_key"], "portal:freeway:42")
        self.assertEqual(p_cmp.get_state_metrics()["complete_mode_bounded_drops"], 1)

    def test_checkpoint_restart_matches_uninterrupted_and_skips_replayed_offsets(self) -> None:
        mbs = [
            [_make_silver(9001, "2026-11-02T00:00:00-08:00", 60.0, 1, self.metadata)],
            [_make_silver(9002, "2026-11-02T00:00:00-08:00", 30.0, 2, self.metadata)],
            [_make_silver(9001, "2026-11-02T00:20:00-08:00", 50.0, 3, self.metadata)],
        ]
        truth = BoundedPortalStreamProcessor(
            dataset_id="s03-test", query_id="q-restart", output_mode="append", expected_detectors_by_station=self.exp_stations
        )
        for i, mb in enumerate(mbs):
            truth.process_microbatch(mb, batch_id=i, batch_end_offset=i)

        with tempfile.TemporaryDirectory() as tmp:
            ckpt = Path(tmp) / "q-restart.json"
            part1 = BoundedPortalStreamProcessor(
                dataset_id="s03-test", query_id="q-restart", output_mode="append", expected_detectors_by_station=self.exp_stations
            )
            part1.process_microbatch(mbs[0], batch_id=0, batch_end_offset=0)
            part1.process_microbatch(mbs[1], batch_id=1, batch_end_offset=1)
            part1.save_checkpoint(ckpt)

            resumed = BoundedPortalStreamProcessor.load_checkpoint(ckpt)
            # Replaying already-committed offset 1 is an idempotent no-op
            dup_batch = resumed.process_microbatch(mbs[1], batch_id=1, batch_end_offset=1)
            self.assertTrue(dup_batch["skipped_committed_offset"])
            resumed.process_microbatch(mbs[2], batch_id=2, batch_end_offset=2)

            self.assertEqual(resumed.emitted_history, truth.emitted_history)
            self.assertEqual(resumed.last_committed_offset, truth.last_committed_offset)
            self.assertEqual(resumed.get_state_metrics(), truth.get_state_metrics())

    def test_state_evicts_dormant_detectors_across_long_clock_advance(self) -> None:
        proc = BoundedPortalStreamProcessor(
            dataset_id="s03-test", query_id="q-evict", output_mode="append", watermark_seconds=600, feature_context_seconds=3600
        )
        proc.process_microbatch(
            [
                _make_silver(9001, "2026-11-02T00:00:00-08:00", 60.0, 1, self.metadata),
                _make_silver(9002, "2026-11-02T00:00:00-08:00", 50.0, 2, self.metadata),
            ],
            batch_id=0,
        )
        self.assertEqual(proc.get_state_metrics()["active_detectors"], 2)
        # Advance clock by +3 hours on detector 9001 only -> 9002 and old 9001 revisions evicted
        proc.process_microbatch(
            [_make_silver(9001, "2026-11-02T03:00:00-08:00", 55.0, 3, self.metadata)],
            batch_id=1,
        )
        m = proc.get_state_metrics()
        self.assertEqual(m["active_detectors"], 1)
        self.assertEqual(m["active_revisions"], 1)
        self.assertEqual(m["evicted_detectors_total"], 1)
        self.assertEqual(m["evicted_revisions_total"], 2)

    def test_immutable_issued_feature_snapshot_and_inference_hook(self) -> None:
        proc = BoundedPortalStreamProcessor(dataset_id="s03-test", query_id="q-feat", output_mode="update")
        r_a = _make_silver(9001, "2026-11-02T00:10:00-08:00", 60.0, 1, self.metadata)  # 08:10Z (anchor for 08:20Z)
        r_b = _make_silver(9001, "2026-11-02T00:00:00-08:00", 40.0, 2, self.metadata)  # 08:00Z (lag10)
        proc.process_microbatch([r_b, r_a], batch_id=0)

        iss = datetime(2026, 11, 2, 8, 20, 0, tzinfo=timezone.utc)
        snap1 = proc.issue_features_at(
            "portal:detector:9001",
            iss,
            inference_fn=lambda f: {"prediction_mph": f["speed_now"]},
        )
        self.assertEqual(snap1["speed_now"], 60.0)
        self.assertEqual(snap1["speed_lag10"], 40.0)
        self.assertEqual(snap1["prediction"]["prediction_mph"], 60.0)

        # Late arrival for 08:05Z arrives AFTER issuance 08:20Z -> must NOT mutate issued snapshot!
        r_late = _make_silver(9001, "2026-11-02T00:05:00-08:00", 20.0, 3, self.metadata)
        proc.process_microbatch([r_late], batch_id=1)
        snap2 = proc.issue_features_at("portal:detector:9001", iss)
        self.assertEqual(snap2, snap1)
        self.assertIsNone(snap2["speed_lag5"])

    def test_cli_runner_generates_s03_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            cfg = {
                "dataset_version": "portal-v1-fixture",
                "run_id": "s03-unit-run",
                "watermark_seconds": 600,
                "feature_context_seconds": 3600,
                "input_path": str(FIXTURES / "cases.json"),
                "metadata_path": str(FIXTURES / "metadata.json"),
                "reports_dir": str(tmp_path / "reports" / "S03"),
                "checkpoint_root": str(tmp_path / "ckpt"),
            }
            summary = run_streaming_verification_job(cfg, repo_root=Path(__file__).resolve().parents[1])
            self.assertEqual(summary["status"], "passed")
            self.assertTrue(summary["restart_matches"])
            self.assertTrue(summary["eviction_bounded"])
            self.assertTrue(Path(summary["manifest_path"]).is_file())
            self.assertTrue(Path(summary["results_path"]).is_file())


if __name__ == "__main__":
    unittest.main()
