"""Task S01 PySpark tests: verify Spark batch/streaming transforms match the portal_v1 oracle."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import unittest

from pyspark.sql import SparkSession

from freewaypulse.producer.portal import build_canonical_transport_event
from freewaypulse.streaming.portal_validation import (
    apply_streaming_dedup_spark,
    enrich_portal_silver_spark,
    normalize_metadata_rows,
    parse_and_validate_portal_spark,
    resolve_portal_revisions_spark,
    validate_portal_batch_records,
)
from freewaypulse.streaming.schema import (
    PORTAL_DECISION_SCHEMA,
    PORTAL_DETECTOR_METADATA_SCHEMA,
    PORTAL_SILVER_EVENT_SCHEMA,
)

FIXTURES = Path(__file__).parent / "fixtures" / "portal_v1"


class S01SparkValidationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (
            SparkSession.builder.appName("test-freewaypulse-s01")
            .master("local[2]")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.cases = json.loads((FIXTURES / "cases.json").read_text(encoding="utf-8"))
        cls.expected = json.loads((FIXTURES / "expected.json").read_text(encoding="utf-8"))
        cls.metadata = json.loads((FIXTURES / "metadata.json").read_text(encoding="utf-8"))

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_spark_batch_matches_pure_python_and_oracle(self) -> None:
        # Build canonical transport strings + 1 malformed transport row
        rows = []
        for idx, item in enumerate(self.cases):
            raw_json = json.dumps(item["raw"], ensure_ascii=False, allow_nan=False)
            ev = build_canonical_transport_event(raw_json, raw_ref=f"fixture://cases.json#row={idx}")
            ev["raw_payload"] = raw_json
            # Inject bogus producer enrichment on one row to verify Spark ignores it
            if item["case"] == "suspicious_speed":
                ev["station_key"] = "portal:freeway:999"
                ev["usable_speed_mph"] = 50.0
                ev["quality_flags"] = []
            rows.append((json.dumps(ev, ensure_ascii=False, allow_nan=False), ev["raw_ref"]))

        # Add 1 malformed row (missing UTC offset)
        rows.append(('{"schema_version":1,"source":"portal","raw_ref":"fixture://bad#0","original_starttime":"2026-11-02T00:00:00"}', "fixture://bad#0"))

        input_df = self.spark.createDataFrame(rows, ["value", "raw_ref"])
        validated_df, quarantine_df = parse_and_validate_portal_spark(
            input_df, input_mode="canonical", payload_col="value", raw_ref_col="raw_ref"
        )

        self.assertEqual(validated_df.count(), self.expected["raw_rows"])
        self.assertEqual(quarantine_df.count(), 1)

        meta_rows, default_meta_ver = normalize_metadata_rows(self.metadata)
        meta_df = self.spark.createDataFrame(meta_rows, schema=PORTAL_DETECTOR_METADATA_SCHEMA)

        enriched_df = enrich_portal_silver_spark(
            validated_df, meta_df, default_metadata_version=default_meta_ver
        )
        resolved_df = resolve_portal_revisions_spark(enriched_df)

        # Schema parity check
        self.assertEqual(
            [f.name for f in resolved_df.schema.fields],
            [f.name for f in PORTAL_SILVER_EVENT_SCHEMA.fields],
        )

        spark_rows = {r["source_record_id"]: r.asDict() for r in resolved_df.collect()}
        self.assertEqual(len(spark_rows), self.expected["unique_revisions"])

        # Compare against pure-Python batch reference row-for-row
        py_res = validate_portal_batch_records(self.cases, self.metadata, input_mode="raw")
        py_rows = {r["source_record_id"]: r for r in py_res["silver_rows"]}

        for src_id, py_row in py_rows.items():
            sp_row = spark_rows[src_id]
            with self.subTest(source_record_id=src_id):
                self.assertEqual(sp_row["event_id"], py_row["event_id"])
                self.assertEqual(sp_row["revision_id"], py_row["revision_id"])
                self.assertEqual(sp_row["station_key"], py_row["station_key"])
                self.assertEqual(sp_row["expected_readings"], py_row["expected_readings"])
                self.assertEqual(sp_row["usable_speed_mph"], py_row["usable_speed_mph"])
                self.assertEqual(sp_row["usable_occupancy_pct"], py_row["usable_occupancy_pct"])
                self.assertEqual(sp_row["quality_flags"], py_row["quality_flags"])
                self.assertEqual(sp_row["trusted_analytics_eligible"], py_row["trusted_analytics_eligible"])

        # Now test approved decision resolution in Spark
        corr_row = spark_rows["17"]
        dec_df = self.spark.createDataFrame(
            [
                (
                    corr_row["event_id"],
                    corr_row["revision_id"],
                    "dec-spark-001",
                    datetime(2026, 11, 2, 9, 0, 0, tzinfo=timezone.utc),
                    self.expected["correction_resolution"]["reason"],
                )
            ],
            schema=PORTAL_DECISION_SCHEMA,
        )
        resolved_with_dec = resolve_portal_revisions_spark(
            enriched_df,
            decisions_df=dec_df,
            decision_cutoff_utc=datetime(2026, 11, 2, 9, 0, 0, tzinfo=timezone.utc),
        )
        dec_rows = {r["source_record_id"]: r.asDict() for r in resolved_with_dec.collect()}
        self.assertTrue(dec_rows["17"]["trusted_analytics_eligible"])
        self.assertEqual(dec_rows["17"]["usable_speed_mph"], 10.0)
        self.assertNotIn("conflicting_revision", dec_rows["17"]["quality_flags"])
        self.assertFalse(dec_rows["16"]["trusted_analytics_eligible"])
        self.assertIn("conflicting_revision", dec_rows["16"]["quality_flags"])

        # Test streaming-compatible dedup helper runs cleanly on static/streaming frame
        deduped = apply_streaming_dedup_spark(enriched_df, watermark="10 minutes")
        self.assertEqual(deduped.count(), self.expected["unique_revisions"])

    def test_overlapping_metadata_only_marks_overlapping_interval_ambiguous(self) -> None:
        # Detector 9001 has overlapping metadata in Nov 1..10, and clean non-overlapping metadata in Nov 10..20
        meta_rows = [
            {
                "detector_key": "portal:detector:9001",
                "station_key": "portal:freeway:42",
                "highway": "I-205",
                "direction": "NB",
                "lane": 1,
                "effective_from_utc": datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc),
                "effective_to_utc": datetime(2026, 11, 10, 0, 0, tzinfo=timezone.utc),
                "classification_status": "verified",
                "evidence_ref": "ev1",
                "expected_readings": 15,
                "metadata_version": "m-v1",
            },
            {
                "detector_key": "portal:detector:9001",
                "station_key": "portal:freeway:99",
                "highway": "I-205",
                "direction": "NB",
                "lane": 1,
                "effective_from_utc": datetime(2026, 11, 5, 0, 0, tzinfo=timezone.utc),
                "effective_to_utc": datetime(2026, 11, 10, 0, 0, tzinfo=timezone.utc),
                "classification_status": "verified",
                "evidence_ref": "ev2",
                "expected_readings": 15,
                "metadata_version": "m-v1",
            },
            {
                "detector_key": "portal:detector:9001",
                "station_key": "portal:freeway:42",
                "highway": "I-205",
                "direction": "NB",
                "lane": 1,
                "effective_from_utc": datetime(2026, 11, 10, 0, 0, tzinfo=timezone.utc),
                "effective_to_utc": datetime(2026, 11, 20, 0, 0, tzinfo=timezone.utc),
                "classification_status": "verified",
                "evidence_ref": "ev3",
                "expected_readings": 15,
                "metadata_version": "m-v1",
            },
        ]
        raw_events = [
            (
                '{"id":101,"detector_id":9001,"starttime":"2026-11-06T00:00:00-08:00","resolution":"00:05:00","speed":55,"occupancy":5,"volume":10,"countreadings":15}',
                "fixture://ov#0",
            ),
            (
                '{"id":102,"detector_id":9001,"starttime":"2026-11-12T00:00:00-08:00","resolution":"00:05:00","speed":55,"occupancy":5,"volume":10,"countreadings":15}',
                "fixture://ov#1",
            ),
        ]
        in_df = self.spark.createDataFrame(raw_events, ["value", "raw_ref"])
        val_df, _ = parse_and_validate_portal_spark(in_df, input_mode="raw", payload_col="value", raw_ref_col="raw_ref")
        meta_df = self.spark.createDataFrame(meta_rows, schema=PORTAL_DETECTOR_METADATA_SCHEMA)
        out = {r["source_record_id"]: r.asDict() for r in enrich_portal_silver_spark(val_df, meta_df).collect()}

        # Nov 6 falls in overlapping interval -> ambiguous_metadata, station_key=None
        self.assertIsNone(out["101"]["station_key"])
        self.assertIn("ambiguous_metadata", out["101"]["quality_flags"])
        # Nov 12 falls in clean non-overlapping interval -> resolved to portal:freeway:42
        self.assertEqual(out["102"]["station_key"], "portal:freeway:42")
        self.assertNotIn("ambiguous_metadata", out["102"]["quality_flags"])


if __name__ == "__main__":
    unittest.main()
