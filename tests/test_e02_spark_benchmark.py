"""Task E02 tests: Spark optimization benchmark helpers and generated evidence schema checks."""

from __future__ import annotations

import json
from pathlib import Path
import unittest

from freewaypulse.experiments.spark import (
    _canonical_rows_hash,
    completeness_weighted_mean,
    pivot_unpivot_quality_counts,
    run_spark_experiment,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


class E02SparkBenchmarkTest(unittest.TestCase):
    def test_completeness_weighted_mean_and_pivot_helpers(self) -> None:
        rows = [
            {
                "detector_key": "portal:detector:9001",
                "event_time_utc": "2026-11-02T08:10:00Z",
                "usable_speed_mph": 50.0,
                "countreadings": 15,
                "expected_readings": 15,
                "quality_flags": [],
            },
            {
                "detector_key": "portal:detector:9002",
                "event_time_utc": "2026-11-02T08:10:00Z",
                "usable_speed_mph": 30.0,
                "countreadings": 7,
                "expected_readings": 15,
                "quality_flags": ["incomplete_readings"],
            },
            {
                "detector_key": "portal:detector:9004",
                "event_time_utc": "2026-11-02T08:10:00Z",
                "usable_speed_mph": 60.0,
                "countreadings": 7,
                "expected_readings": None,
                "quality_flags": ["unknown_expected_readings"],
            },
        ]
        expected = (1.0 * 50.0 + (7.0 / 15.0) * 30.0) / (1.0 + 7.0 / 15.0)
        self.assertAlmostEqual(completeness_weighted_mean(rows), expected, places=9)

        piv = pivot_unpivot_quality_counts(rows)
        self.assertEqual(piv["portal:detector:9001|2026-11-02"]["usable"], 1)
        self.assertEqual(piv["portal:detector:9001|2026-11-02"]["missing"], 0)
        res = run_spark_experiment(rows)
        self.assertEqual(res["task_id"], "E02")
        self.assertEqual(res["sample_count"], 3)

    def test_canonical_rows_hash_is_order_independent(self) -> None:
        a = [{"k": "2", "v": 1.0000000001}, {"k": "1", "v": 2.0}]
        b = [{"v": 2.0, "k": "1"}, {"v": 1.0000000001, "k": "2"}]
        self.assertEqual(_canonical_rows_hash(a, ("k",)), _canonical_rows_hash(b, ("k",)))

    def test_reports_e02_manifest_and_results_complete(self) -> None:
        manifest_path = REPO_ROOT / "reports" / "E02" / "manifest.json"
        results_path = REPO_ROOT / "reports" / "E02" / "results.json"
        if not manifest_path.is_file() or not results_path.is_file():
            self.skipTest("Run python -m freewaypulse.experiments.spark --config configs/e02_spark_benchmark.json first")

        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        results = json.loads(results_path.read_text(encoding="utf-8"))
        self.assertEqual(manifest["task_id"], "E02")
        self.assertEqual(manifest["status"], "passed")
        self.assertTrue(all(c["passed"] for c in results["checks"]))
        self.assertTrue(results["E06_joins"]["output_hash_equal"])
        self.assertTrue(results["E08_optimizations"]["cache"]["output_hash_equal"])
        self.assertTrue(results["E08_optimizations"]["classification"]["output_hash_equal"])
        self.assertTrue(results["E08_optimizations"]["completeness_diagnostic"]["output_hash_equal"])
        self.assertTrue(results["E08_optimizations"]["pivot_unpivot"]["roundtrip_equal"])
        self.assertEqual(len(results["E04e_feature_prep_scaling"]), 3)
        self.assertIn("append", results["E09_streaming_modes"])
        self.assertIn("update", results["E09_streaming_modes"])
        self.assertIn("complete", results["E09_streaming_modes"])


if __name__ == "__main__":
    unittest.main()
