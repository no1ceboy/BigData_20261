"""Production storage identity against the frozen independent F01 vectors."""
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import unittest
from unittest.mock import patch
from freewaypulse.storage.identity import canonical, digest, loads, StorageError, utc_text
from freewaypulse.storage.schema import normalize, semantic_hash
from freewaypulse.storage.settings import StorageSettings

FIXTURES = Path(__file__).parent / "fixtures/portal_v1"


def prediction():
    row = json.loads((FIXTURES / "ml_weather_v2.json").read_text(encoding="utf-8"))["prediction"]
    row["emission_delay_seconds"] = 0.0  # Declared synthetic timing, not a measured latency.
    return row


def traffic(dataset="synthetic-test", entity="synthetic:detector:1", speed=50.0, stamp="2026-11-01T08:00:00Z"):
    from datetime import timedelta
    from freewaypulse.storage.identity import utc
    return {"dataset_id": dataset, "entity_key": entity, "window_start_utc": stamp,
            "window_end_utc": utc_text(utc(stamp) + timedelta(minutes=5)), "mean_speed_mph": speed,
            "mean_occupancy_pct": 10.0, "expected_detector_count": 1, "received_detector_count": 1,
            "usable_speed_count": 1, "coverage": 1.0,
            "traffic_state": "SEVERE" if speed < 20 else "CONGESTED" if speed < 40 else "MODERATE" if speed < 55 else "FREE",
            "persistent_congestion": False,
            "policy_version": "quality-v1"}


class StorageIdentityTest(unittest.TestCase):
    def test_all_f01_vectors_use_production_serializer(self):
        fixture = json.loads((FIXTURES / "f01_identity.json").read_text(encoding="utf-8"))
        for case in fixture["vectors"]:
            self.assertEqual(canonical(loads(case["raw"])), case["canonical_utf8"].encode())
            self.assertEqual(digest(loads(case["raw"])), case["sha256"])
        for raw in fixture["reject"]:
            with self.assertRaises((StorageError, UnicodeError)):
                canonical(loads(raw))

    def test_exact_decimal_precision_and_zero(self):
        self.assertEqual(canonical(loads('{"x":9007199254740993,"z":-0.00}')), b'{"x":9007199254740993,"z":0}')
        self.assertEqual(canonical(loads('[1,1.0,1e0]')), b'[1,1,1]')

    def test_dst_and_timezone_identifiers(self):
        self.assertNotEqual(utc_text("2026-11-01T01:00:00-07:00"), utc_text("2026-11-01T01:00:00-08:00"))
        with self.assertRaises(StorageError):
            utc_text("2026-11-01T01:00:00")

    def test_prediction_v2_audit_retry_and_change_conflict_digest(self):
        row = prediction()
        normalized, first = semantic_hash("predictions", row, row["dataset_version"], {})
        retry = dict(row, run_id="another-attempt", generated_at_utc="2026-12-05T00:00:00Z", emission_delay_seconds=5)
        self.assertEqual(first, semantic_hash("predictions", retry, row["dataset_version"], {})[1])
        self.assertNotEqual(first, semantic_hash("predictions", dict(row, onset_probability=0.8), row["dataset_version"], {})[1])
        self.assertTrue(normalized["_id"].endswith("|issued"))
        evaluation = dict(row, prediction_scope="evaluation:run1", evaluation_run_id="run1")
        self.assertNotEqual(normalized["_id"], normalize("predictions", evaluation, row["dataset_version"])[0]["_id"])

    def test_prediction_payload_and_time_validation(self):
        row = prediction()
        for changes in [{"prediction_mph": 20}, {"onset_probability": 2}, {"warning": False},
                        {"model_id": "speed-wrong"}, {"target_interval_end_utc": "2026-11-01T08:30:00Z"},
                        {"prediction_schema_version": True}, {"horizon_seconds": 900.0}]:
            with self.subTest(changes=changes), self.assertRaises(StorageError):
                normalize("predictions", dict(row, **changes), row["dataset_version"])

    def test_aggregate_roundtrip_timestamp_hash_and_lineage(self):
        row = traffic()
        normalized, first = semantic_hash("traffic_windows", row, "synthetic-test", {"ref": "a"})
        self.assertEqual(first, semantic_hash("traffic_windows", normalized, "synthetic-test", {"ref": "a"})[1])
        self.assertNotEqual(first, semantic_hash("traffic_windows", row, "synthetic-test", {"ref": "b"})[1])
        self.assertEqual(first, semantic_hash("traffic_windows", dict(row, run_id="retry", revision=99,
                         layer="stream", updated_at_utc="2026-12-05T00:00:00Z"), "synthetic-test", {"ref": "a"})[1])

    def test_aggregate_rejects_missing_invalid_or_unknown_fields(self):
        row = traffic()
        for changes in [{"coverage": 1.1}, {"received_detector_count": True}, {"mean_speed_mph": float("nan")},
                        {"entity_key": "bad|key"}, {"unrecognized": 7}, {"tombstone": True}]:
            with self.subTest(changes=changes), self.assertRaises(StorageError):
                normalize("traffic_windows", dict(row, **changes), "synthetic-test")

    def test_missing_config_fails_without_connecting(self):
        with patch.dict("os.environ", {}, clear=True), self.assertRaises(StorageError):
            StorageSettings.read()


if __name__ == "__main__":
    unittest.main()
