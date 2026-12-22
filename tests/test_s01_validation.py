"""Task S01 tests: shared canonical PORTAL v1 validation, enrichment, quarantine and conflict resolution."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import unittest

import pyarrow.parquet as pq

from freewaypulse.analytics.portal_conditions import station_window
from freewaypulse.data.quality import evaluate_grid_and_recover
from freewaypulse.producer.portal import build_canonical_transport_event
from freewaypulse.streaming.portal_validation import (
    PortalValidationError,
    canonicalize_portal_json,
    normalize_metadata_rows,
    run_validation_job,
    validate_canonical_transport_row,
    validate_portal_batch_records,
    validate_raw_portal_row,
)

FIXTURES = Path(__file__).parent / "fixtures" / "portal_v1"


class S01CanonicalValidationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.f01 = json.loads((FIXTURES / "f01_identity.json").read_text(encoding="utf-8"))
        cls.cases = json.loads((FIXTURES / "cases.json").read_text(encoding="utf-8"))
        cls.expected = json.loads((FIXTURES / "expected.json").read_text(encoding="utf-8"))
        cls.metadata = json.loads((FIXTURES / "metadata.json").read_text(encoding="utf-8"))

    def test_f01_exact_decimal_vectors_and_rejects(self) -> None:
        for vec in self.f01["vectors"]:
            with self.subTest(vector=vec["name"]):
                canonical_bytes, sha, _ = canonicalize_portal_json(vec["raw"])
                self.assertEqual(canonical_bytes, vec["canonical_utf8"].encode("utf-8"))
                self.assertEqual(sha, vec["sha256"])

        for bad_raw in self.f01["reject"]:
            with self.subTest(bad_raw=bad_raw):
                with self.assertRaises(PortalValidationError):
                    canonicalize_portal_json(bad_raw)

    def test_i01_transport_parity_and_full_fixture_acceptance(self) -> None:
        # Build I01 canonical transport events from cases.json, then run S01 on them
        transport_events = []
        for idx, item in enumerate(self.cases):
            raw_json = json.dumps(item["raw"], ensure_ascii=False, allow_nan=False)
            ev = build_canonical_transport_event(raw_json, raw_ref=f"fixture://cases.json#row={idx}")
            ev["raw_payload"] = raw_json
            transport_events.append(ev)

        res = validate_portal_batch_records(
            records=transport_events,
            metadata_input=self.metadata,
            input_mode="canonical",
        )
        stats = res["stats"]
        self.assertEqual(stats["total_input_rows"], self.expected["raw_rows"])
        self.assertEqual(stats["quarantined_rows"], 0)
        self.assertEqual(stats["exact_duplicate_rows"], self.expected["exact_duplicate_rows"])
        self.assertEqual(stats["unique_revisions"], self.expected["unique_revisions"])
        self.assertEqual(stats["unique_logical_events"], self.expected["unique_logical_events"])
        self.assertEqual(stats["unresolved_conflict_events"], self.expected["unresolved_conflict_events"])

        # Index silver rows by source_record_id (unique per non-duplicate case in cases.json)
        by_src_id = {r["source_record_id"]: r for r in res["silver_rows"]}
        case_to_src_id = {c["case"]: str(c["raw"]["id"]) for c in self.cases}

        # Check all_cases invariants
        for row in res["silver_rows"]:
            self.assertEqual(row["volume_unit"], self.expected["all_cases"]["volume_unit"])
            for flag in self.expected["all_cases"]["flags_include"]:
                self.assertIn(flag, row["quality_flags"])
            self.assertEqual(row["quality_flags"], sorted(set(row["quality_flags"])))
            self.assertEqual(row["policy_version"], "quality-v1")

        # Check every case expectation from expected.json
        for case_name, exp in self.expected["case_expectations"].items():
            row = by_src_id[case_to_src_id[case_name]]
            with self.subTest(case=case_name):
                if "usable_speed_mph" in exp:
                    self.assertEqual(row["usable_speed_mph"], exp["usable_speed_mph"])
                if "usable_occupancy_pct" in exp:
                    self.assertEqual(row["usable_occupancy_pct"], exp["usable_occupancy_pct"])
                if "station_key" in exp:
                    self.assertEqual(row["station_key"], exp["station_key"])
                if "trusted_analytics_eligible" in exp:
                    self.assertEqual(row["trusted_analytics_eligible"], exp["trusted_analytics_eligible"])
                for flag in exp.get("flags_include", []):
                    self.assertIn(flag, row["quality_flags"])

        # Raw invalid values remain preserved untouched
        self.assertEqual(by_src_id[case_to_src_id["invalid_occupancy"]]["occupancy_pct"], 6553.0)
        self.assertEqual(by_src_id[case_to_src_id["suspicious_speed"]]["speed_mph"], 150.0)
        self.assertEqual(by_src_id[case_to_src_id["negative_speed"]]["speed_mph"], -1.0)
        self.assertEqual(by_src_id[case_to_src_id["negative_volume"]]["volume_raw"], -1.0)
        self.assertEqual(by_src_id[case_to_src_id["invalid_count"]]["countreadings"], -1)

        # Unknown metadata still allows detector-only analysis
        unknown_row = by_src_id[case_to_src_id["unknown_metadata"]]
        self.assertIsNone(unknown_row["station_key"])
        self.assertEqual(unknown_row["usable_speed_mph"], 60.0)
        self.assertTrue(unknown_row["trusted_analytics_eligible"])

        # DST distinct instants & offsets
        dst1 = by_src_id[case_to_src_id["dst_first_hour"]]
        dst2 = by_src_id[case_to_src_id["dst_second_hour"]]
        self.assertEqual(dst1["original_offset_minutes"], -420)
        self.assertEqual(dst2["original_offset_minutes"], -480)
        self.assertNotEqual(dst1["event_id"], dst2["event_id"])
        self.assertEqual(
            [
                dst1["event_time_utc"].strftime("%Y-%m-%dT%H:%M:%SZ"),
                dst2["event_time_utc"].strftime("%Y-%m-%dT%H:%M:%SZ"),
            ],
            self.expected["dst_utc"],
        )

    def test_conflict_resolution_and_decision_cutoff(self) -> None:
        raw_res = validate_portal_batch_records(
            records=self.cases,
            metadata_input=self.metadata,
            input_mode="raw",
        )
        by_src_id = {r["source_record_id"]: r for r in raw_res["silver_rows"]}
        correction_row = by_src_id["17"]  # conflict_correction
        original_row = by_src_id["16"]  # conflict_original

        decision = [
            {
                "event_id": correction_row["event_id"],
                "selected_revision_id": correction_row["revision_id"],
                "decision_id": "dec-synthetic-001",
                "decided_at_utc": "2026-11-02T09:00:00Z",
                "reason": self.expected["correction_resolution"]["reason"],
            }
        ]

        # Cutoff BEFORE decision timestamp -> conflict remains unresolved
        early = validate_portal_batch_records(
            records=self.cases,
            metadata_input=self.metadata,
            input_mode="raw",
            decisions=decision,
            decision_cutoff_utc=datetime(2026, 11, 2, 8, 59, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(early["stats"]["unresolved_conflict_events"], 1)
        self.assertEqual(early["stats"]["resolved_conflict_events"], 0)

        # Cutoff AT/AFTER decision timestamp -> conflict resolved to speed 10
        resolved = validate_portal_batch_records(
            records=self.cases,
            metadata_input=self.metadata,
            input_mode="raw",
            decisions=decision,
            decision_cutoff_utc=datetime(2026, 11, 2, 9, 0, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(resolved["stats"]["unresolved_conflict_events"], 0)
        self.assertEqual(resolved["stats"]["resolved_conflict_events"], 1)
        res_by_src = {r["source_record_id"]: r for r in resolved["silver_rows"]}
        self.assertTrue(res_by_src["17"]["trusted_analytics_eligible"])
        self.assertEqual(res_by_src["17"]["usable_speed_mph"], self.expected["correction_resolution"]["resolved_speed_mph"])
        self.assertNotIn("conflicting_revision", res_by_src["17"]["quality_flags"])
        self.assertEqual(res_by_src["17"]["resolution_decision_id"], "dec-synthetic-001")
        # Non-selected revision retained for auditability but excluded from trusted analytics
        self.assertFalse(res_by_src["16"]["trusted_analytics_eligible"])
        self.assertIn("conflicting_revision", res_by_src["16"]["quality_flags"])
        self.assertEqual(res_by_src["16"]["resolution_decision_id"], "dec-synthetic-001")
        self.assertEqual(original_row["speed_mph"], 60.0)

    def test_false_producer_enrichment_cannot_override_s01_validation(self) -> None:
        raw_row = json.dumps(
            {
                "id": 99,
                "detector_id": 9002,
                "starttime": "2026-11-02T00:05:00-08:00",
                "resolution": "00:05:00",
                "speed": 150,
                "occupancy": 6553,
                "volume": -5,
                "countreadings": 15,
            }
        )
        ev = build_canonical_transport_event(raw_row, raw_ref="fixture://tampered#row=0")
        # Producer attempts to spoof silver enrichment fields
        ev["station_key"] = "portal:freeway:999"
        ev["usable_speed_mph"] = 55.0
        ev["usable_occupancy_pct"] = 10.0
        ev["expected_readings"] = 999
        ev["metadata_version"] = "fake-v99"
        ev["quality_flags"] = []
        ev["policy_version"] = "fake-policy"

        res = validate_portal_batch_records([ev], self.metadata, input_mode="canonical")
        self.assertEqual(res["stats"]["quarantined_rows"], 0)
        row = res["silver_rows"][0]
        self.assertEqual(row["station_key"], "portal:freeway:42")
        self.assertEqual(row["expected_readings"], 15)
        self.assertEqual(row["metadata_version"], "synthetic-v1")
        self.assertEqual(row["policy_version"], "quality-v1")
        self.assertIsNone(row["usable_speed_mph"])
        self.assertIsNone(row["usable_occupancy_pct"])
        self.assertEqual(row["speed_mph"], 150.0)
        self.assertEqual(row["occupancy_pct"], 6553.0)
        self.assertIn("suspicious_speed_high", row["quality_flags"])
        self.assertIn("invalid_occupancy", row["quality_flags"])
        self.assertIn("negative_volume", row["quality_flags"])

    def test_quarantine_for_malformed_identity_time_resolution_and_hash_mismatch(self) -> None:
        bad_raw_cases = [
            ("missing_offset", '{"id":1,"detector_id":9001,"starttime":"2026-11-02T00:00:00","resolution":"00:05:00","speed":60}'),
            ("bad_resolution", '{"id":2,"detector_id":9001,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:15:00","speed":60}'),
            ("nonfinite_speed", '{"id":3,"detector_id":9001,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":NaN}'),
            ("dup_key", '{"id":4,"id":5,"detector_id":9001,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":60}'),
            ("pub_before_end", '{"id":6,"detector_id":9001,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":60,"source_published_at_utc":"2026-11-02T08:02:00Z"}'),
            ("bad_detector", '{"id":7,"detector_id":0,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":60}'),
        ]
        for name, payload in bad_raw_cases:
            with self.subTest(bad_raw=name):
                ev, q = validate_raw_portal_row(payload, raw_ref=f"fixture://bad#{name}")
                self.assertIsNone(ev)
                self.assertIsNotNone(q)
                self.assertEqual(q["raw_ref"], f"fixture://bad#{name}")
                self.assertTrue(q["reason"])

        # Tampered transport hash mismatch
        good_raw = '{"id":1,"detector_id":9001,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":60}'
        ev_t = build_canonical_transport_event(good_raw, raw_ref="fixture://tamper#0")
        ev_t["raw_payload"] = good_raw
        ev_t["payload_sha256"] = "0" * 64
        ev_t["revision_id"] = f"{ev_t['event_id']}|{'0' * 64}"
        validated, q = validate_canonical_transport_row(ev_t)
        self.assertIsNone(validated)
        self.assertIsNotNone(q)
        self.assertEqual(q["reason"], "payload_sha256_mismatch")

    def test_downstream_handoff_to_a01_and_d02(self) -> None:
        res = validate_portal_batch_records(self.cases, self.metadata, input_mode="raw")
        trusted = [r for r in res["silver_rows"] if r["trusted_analytics_eligible"]]
        meta_rows, _ = normalize_metadata_rows(self.metadata)

        # 1. Verify A01 station_window matches all 4 expected station_windows
        expected_detectors_by_station = {
            "portal:freeway:42": {"portal:detector:9001", "portal:detector:9002"},
            "portal:ramp:42": {"portal:detector:9003"},
        }
        for exp_win in self.expected["station_windows"]:
            st_key = exp_win["station_key"]
            win_ts = datetime.fromisoformat(exp_win["window_start_utc"].replace("Z", "+00:00"))
            slice_rows = [r for r in trusted if r["station_key"] == st_key and r["event_time_utc"] == win_ts]
            actual = station_window(slice_rows, expected_detectors_by_station[st_key])
            with self.subTest(station=st_key, window=exp_win["window_start_utc"]):
                self.assertEqual(actual["mean_speed_mph"], exp_win["mean_speed_mph"])
                self.assertEqual(actual["usable_speed_count"], exp_win["usable_speed_count"])
                self.assertEqual(actual["expected_detector_count"], exp_win["expected_detector_count"])
                self.assertEqual(actual["coverage"], exp_win["coverage"])
                self.assertEqual(actual["traffic_state"].lower(), exp_win["traffic_state"])

        # 2. Verify D02 grid check on detector 9002 matches expected missing_grid
        grid_exp = self.expected["missing_grid"]
        det_key = grid_exp["detector_key"]
        d02_res = evaluate_grid_and_recover(
            silver_rows=[r for r in trusted if r["detector_key"] == det_key],
            membership_rows=[m for m in meta_rows if m["detector_key"] == det_key],
            window_start_utc=datetime.fromisoformat(grid_exp["start_utc"].replace("Z", "+00:00")),
            window_end_utc=datetime.fromisoformat(grid_exp["end_exclusive_utc"].replace("Z", "+00:00")),
        )
        self.assertEqual(d02_res["grid_slots_per_detector"], grid_exp["expected_slots"])
        missing_ts = [
            ts.strftime("%Y-%m-%dT%H:%M:%SZ")
            for (dk, ts), st in d02_res["slot_status_map"].items()
            if dk == det_key and st == "missing"
        ]
        self.assertEqual(missing_ts, grid_exp["missing_instants"])

    def test_run_validation_job_writes_parquet_and_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            cfg = {
                "root_dir": str(tmp_path / "root"),
                "dataset_version": "portal-v1-fixture",
                "run_id": "s01-test-run",
                "input_mode": "raw",
                "input_path": str(FIXTURES / "cases.json"),
                "metadata_path": str(FIXTURES / "metadata.json"),
                "reports_dir": str(tmp_path / "reports" / "S01"),
            }
            summary = run_validation_job(cfg, repo_root=Path(__file__).resolve().parents[1])
            self.assertEqual(summary["status"], "passed")
            self.assertTrue(Path(summary["manifest_path"]).is_file())
            self.assertTrue(Path(summary["results_path"]).is_file())
            results_doc = json.loads(Path(summary["results_path"]).read_text(encoding="utf-8"))
            self.assertIn("silver_schema", results_doc)
            self.assertIn("quarantine_schema", results_doc)
            self.assertIn("decision_manifest_ref", results_doc)
            self.assertIn("effective_config", results_doc)
            self.assertGreaterEqual(len(results_doc["rejected_transport_examples"]), 5)
            self.assertGreaterEqual(len(summary["silver_refs"]), 1)
            total_silver = sum(pq.read_table(p).num_rows for p in summary["silver_refs"])
            self.assertEqual(total_silver, self.expected["unique_revisions"])
            q_table = pq.read_table(summary["quarantine_refs"][0])
            self.assertEqual(q_table.num_rows, 0)


if __name__ == "__main__":
    unittest.main()
