"""Unit tests for Task D02 (active time-grid missingness and causal carry-forward recovery)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import unittest

import pyarrow.parquet as pq

from freewaypulse.data.quality import (
    evaluate_grid_and_recover,
    inject_defects_and_evaluate,
    main as quality_main,
)


class D02QualityTest(unittest.TestCase):
    def _make_clean_fixture(self) -> tuple[list[dict], list[dict], datetime, datetime]:
        start = datetime(2026, 11, 1, 8, 0, tzinfo=timezone.utc)
        end = datetime(2026, 11, 1, 10, 0, tzinfo=timezone.utc)  # 24 slots of 5 min
        # det:1 active full window; det:2 active ONLY in second hour (09:00..10:00)
        membership = [
            {
                "detector_key": "portal:detector:1",
                "effective_from_utc": start.isoformat().replace("+00:00", "Z"),
                "effective_to_utc": end.isoformat().replace("+00:00", "Z"),
            },
            {
                "detector_key": "portal:detector:2",
                "effective_from_utc": (start + timedelta(hours=1)).isoformat().replace("+00:00", "Z"),
                "effective_to_utc": end.isoformat().replace("+00:00", "Z"),
            },
        ]
        silver = []
        for i in range(24):
            ts = start + timedelta(minutes=5 * i)
            iso = ts.isoformat().replace("+00:00", "Z")
            silver.append(
                {
                    "detector_key": "portal:detector:1",
                    "event_time_utc": iso,
                    "usable_speed_mph": 60.0 - (i % 4),
                    "usable_occupancy_pct": 8.0,
                    "countreadings": 15,
                    "expected_readings": None,
                    "quality_flags": [],
                    "revision_id": f"portal:detector:1|{iso}|300|rev1",
                }
            )
            if i >= 12:
                silver.append(
                    {
                        "detector_key": "portal:detector:2",
                        "event_time_utc": iso,
                        "usable_speed_mph": 55.0 + (i % 3),
                        "usable_occupancy_pct": 10.0,
                        "countreadings": 15,
                        "expected_readings": None,
                        "quality_flags": [],
                        "revision_id": f"portal:detector:2|{iso}|300|rev2",
                    }
                )
        return silver, membership, start, end

    def test_inactive_not_missing_and_causal_carry_forward_rules(self) -> None:
        silver, membership, start, end = self._make_clean_fixture()
        # Remove 1 isolated slot (08:15) and a 2-slot gap (08:30, 08:35) from det:1
        drop_times = {
            (start + timedelta(minutes=15)).isoformat().replace("+00:00", "Z"),
            (start + timedelta(minutes=30)).isoformat().replace("+00:00", "Z"),
            (start + timedelta(minutes=35)).isoformat().replace("+00:00", "Z"),
        }
        filtered = [
            r for r in silver if not (r["detector_key"] == "portal:detector:1" and r["event_time_utc"] in drop_times)
        ]

        res = evaluate_grid_and_recover(
            silver_rows=filtered,
            membership_rows=membership,
            window_start_utc=start,
            window_end_utc=end,
            max_carry_forward_age_seconds=300,
        )
        # det:2's first 12 slots are inactive, NEVER missing
        self.assertEqual(res["inactive_slot_total"], 12)
        self.assertEqual(res["overall_counts"]["missing"], 3)
        self.assertEqual(res["gap_length_distribution"], {"1": 1, "2": 1})

        # Slot 08:15 (isolated) and 08:30 (1st slot of 2-slot gap, causal age=300s) recovered;
        # Slot 08:35 (2nd slot of 2-slot gap, age=600s > 300s) MUST remain null/unrecovered!
        est_times = {e["event_time_utc"] for e in res["estimates"]}
        self.assertIn(start + timedelta(minutes=15), est_times)
        self.assertIn(start + timedelta(minutes=30), est_times)
        self.assertNotIn(start + timedelta(minutes=35), est_times)
        for e in res["estimates"]:
            self.assertEqual(e["age_seconds"], 300)
            self.assertGreater(e["estimated_speed_mph"], 0.0)

    def test_synthetic_injection_seed_2026_and_cli_parquet_output(self) -> None:
        silver, membership, start, end = self._make_clean_fixture()
        inj = inject_defects_and_evaluate(
            clean_silver_rows=silver,
            membership_rows=membership,
            window_start_utc=start,
            window_end_utc=end,
            seed=2026,
            sparse_gap_count=2,
            block_gap_count=1,
            block_gap_length=3,
            invalid_value_count=1,
        )
        self.assertEqual(inj["natural_defect_count"], 0)
        self.assertEqual(inj["detection_metrics"]["precision"], 1.0)
        self.assertEqual(inj["detection_metrics"]["recall"], 1.0)
        self.assertIsNotNone(inj["recovery_metrics"]["mae_mph"])
        # Block gap of length 3 leaves slots 2 & 3 unrecovered (>= 2 unrecovered missing slots)
        self.assertGreaterEqual(inj["recovery_metrics"]["unrecovered_injected_missing_count"], 2)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            silver_p = root / "silver.json"
            mem_p = root / "membership.json"
            silver_p.write_text(json.dumps(silver), encoding="utf-8")
            mem_p.write_text(json.dumps(membership), encoding="utf-8")

            cfg_p = root / "quality.json"
            cfg_p.write_text(
                json.dumps(
                    {
                        "root_dir": str(root / "storage"),
                        "dataset_version": "synthetic-d02",
                        "run_id": "test-run-1",
                        "silver_input": str(silver_p),
                        "membership_input": str(mem_p),
                        "window_start_utc": start.isoformat().replace("+00:00", "Z"),
                        "window_end_utc": end.isoformat().replace("+00:00", "Z"),
                        "reports_dir": str(root / "reports"),
                        "seed": 2026,
                        "sparse_gap_count": 2,
                        "block_gap_count": 1,
                        "block_gap_length": 3,
                        "invalid_value_count": 1,
                    }
                ),
                encoding="utf-8",
            )
            self.assertEqual(quality_main(["--config", str(cfg_p)]), 0)
            est_parquet = (
                root / "storage" / "synthetic-d02" / "gold" / "estimates" / "event_date=2026-11-01" / "run_id=test-run-1" / "estimates.parquet"
            )
            self.assertTrue(est_parquet.exists())
            tbl = pq.ParquetFile(est_parquet).read()
            self.assertEqual(
                tbl.schema.names,
                [
                    "detector_key",
                    "event_time_utc",
                    "estimated_speed_mph",
                    "method",
                    "age_seconds",
                    "source_revision_id",
                    "policy_version",
                ],
            )
            results = json.loads((root / "reports" / "results.json").read_text(encoding="utf-8"))
            self.assertTrue(all(c["passed"] for c in results["checks"]))


if __name__ == "__main__":
    unittest.main()
