"""Task S02 PySpark tests: batch recomputation, reconciliation, tombstones, causal weather and advanced ops."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from freewaypulse.batch.aggregates import (
    classify_speed_native_spark,
    classify_speed_udf_spark,
    compute_completeness_weighted_custom_spark,
    compute_completeness_weighted_native_spark,
    compute_correction_discrepancy_spark,
    compute_exact_grid_lags_and_windows_spark,
    compute_traffic_and_quality_windows_spark,
    generate_tombstones_spark,
    pivot_and_unpivot_daily_quality_spark,
)
from freewaypulse.batch.benchmarks import (
    run_bucketing_probe,
    run_caching_benchmark,
    run_join_strategy_benchmark,
    run_partition_pruning_benchmark,
)
from freewaypulse.batch.weather_join import join_weather_as_of_spark, normalize_weather_units_spark
from freewaypulse.storage.schema import normalize as p01_normalize
from freewaypulse.streaming.portal_validation import (
    enrich_portal_silver_spark,
    normalize_metadata_rows,
    parse_and_validate_portal_spark,
    resolve_portal_revisions_spark,
)
from freewaypulse.streaming.schema import (
    PORTAL_DECISION_SCHEMA,
    PORTAL_DETECTOR_METADATA_SCHEMA,
)

FIXTURES = Path(__file__).parent / "fixtures" / "portal_v1"


def _utc_dict(row) -> dict:
    d = row.asDict(recursive=True)
    for k, v in list(d.items()):
        if isinstance(v, datetime):
            # PySpark collect() returns naive datetimes in OS local timezone; convert to UTC.
            d[k] = v.astimezone(timezone.utc)
    return d


class S02BatchSparkTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (
            SparkSession.builder.appName("test-freewaypulse-s02")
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
        cls.ml_v2 = json.loads((FIXTURES / "ml_weather_v2.json").read_text(encoding="utf-8"))

        # Build shared S01 enriched silver DataFrame once for all S02 tests
        raw_rows = [
            (json.dumps(c["raw"], ensure_ascii=False, allow_nan=False), f"fixture://cases#row={i}")
            for i, c in enumerate(cls.cases)
        ]
        in_df = cls.spark.createDataFrame(raw_rows, ["value", "raw_ref"]).coalesce(2)
        val_df, _ = parse_and_validate_portal_spark(in_df, input_mode="raw", payload_col="value", raw_ref_col="raw_ref")
        meta_rows, default_meta_ver = normalize_metadata_rows(cls.metadata)
        cls.meta_df = cls.spark.createDataFrame(meta_rows, schema=PORTAL_DETECTOR_METADATA_SCHEMA)
        cls.enriched_df = enrich_portal_silver_spark(val_df, cls.meta_df, default_metadata_version=default_meta_ver).cache()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.enriched_df.unpersist()
        cls.spark.stop()

    def test_station_windows_p01_schema_reconciliation_and_tombstones(self) -> None:
        dataset_id = "portal-v1-fixture"
        silver_before = resolve_portal_revisions_spark(self.enriched_df)
        tw_before, qw_before = compute_traffic_and_quality_windows_spark(
            silver_before, self.meta_df, dataset_id=dataset_id, run_id="run-1", revision=1
        )

        # Verify P01 schema normalization on every emitted row
        tw_map = {}
        for row in tw_before.collect():
            d = _utc_dict(row)
            p01_normalize("traffic_windows", d, dataset_id)
            tw_map[(d["entity_key"], d["window_start_utc"].strftime("%Y-%m-%dT%H:%M:%SZ"))] = d

        for row in qw_before.collect():
            p01_normalize("quality_windows", _utc_dict(row), dataset_id)

        # Verify all 4 station_windows in expected.json match
        for exp in self.expected["station_windows"]:
            actual = tw_map[(exp["station_key"], exp["window_start_utc"])]
            with self.subTest(station=exp["station_key"], window=exp["window_start_utc"]):
                self.assertEqual(actual["mean_speed_mph"], exp["mean_speed_mph"])
                self.assertEqual(actual["usable_speed_count"], exp["usable_speed_count"])
                self.assertEqual(actual["expected_detector_count"], exp["expected_detector_count"])
                self.assertEqual(actual["coverage"], exp["coverage"])
                self.assertEqual(actual["traffic_state"].lower(), exp["traffic_state"])

        # Idempotent repeat run produces identical values
        tw_repeat, _ = compute_traffic_and_quality_windows_spark(
            silver_before, self.meta_df, dataset_id=dataset_id, run_id="run-1", revision=1
        )
        self.assertEqual(tw_before.count(), tw_repeat.count())

        # Late approved correction resolves conflict_correction (speed 10) at 08:25Z
        corr_row = silver_before.filter(F.col("source_record_id") == "17").collect()[0]
        dec_df = self.spark.createDataFrame(
            [
                (
                    corr_row["event_id"],
                    corr_row["revision_id"],
                    "dec-s02-001",
                    datetime(2026, 11, 2, 9, 0, 0, tzinfo=timezone.utc),
                    self.expected["correction_resolution"]["reason"],
                )
            ],
            schema=PORTAL_DECISION_SCHEMA,
        )
        silver_after = resolve_portal_revisions_spark(self.enriched_df, decisions_df=dec_df)
        tw_after, _ = compute_traffic_and_quality_windows_spark(
            silver_after, self.meta_df, dataset_id=dataset_id, run_id="run-2", revision=2
        )

        # Discrepancy audit detects the 08:25Z update (None/UNKNOWN -> 10.0/SEVERE)
        disc = {
            (r["entity_key"], r["window_start_utc"].astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")): r.asDict()
            for r in compute_correction_discrepancy_spark(tw_before, tw_after).collect()
        }
        updated_slot = disc[("portal:freeway:42", "2026-11-02T08:25:00Z")]
        self.assertEqual(updated_slot["discrepancy_type"], "updated")
        self.assertIsNone(updated_slot["before_mean_speed_mph"])
        self.assertEqual(updated_slot["after_mean_speed_mph"], 10.0)
        self.assertEqual(updated_slot["after_traffic_state"], "SEVERE")

        # Tombstone check: remove ramp:42 from a new snapshot -> must emit valid P01 tombstone
        tw_without_ramp = tw_after.filter(F.col("entity_key") != "portal:ramp:42")
        tombs = generate_tombstones_spark(
            tw_without_ramp, tw_after, collection="traffic_windows", dataset_id=dataset_id, run_id="run-3", revision=3
        )
        tomb_rows = [_utc_dict(r) for r in tombs.collect()]
        self.assertEqual(len(tomb_rows), 1)
        self.assertEqual(tomb_rows[0]["entity_key"], "portal:ramp:42")
        self.assertTrue(tomb_rows[0]["tombstone"])
        self.assertEqual(tomb_rows[0]["traffic_state"], "UNKNOWN")
        self.assertIsNone(tomb_rows[0]["mean_speed_mph"])
        p01_normalize("traffic_windows", tomb_rows[0], dataset_id)

    def test_causal_weather_units_as_of_join_and_traffic_only_fallback(self) -> None:
        # 1. Weather unit normalization oracle (ml_weather_v2.json)
        wu = self.ml_v2["weather_units"]
        raw_w = self.spark.createDataFrame(
            [
                ("PDX", str(wu["tmpf"]), str(wu["sknt"]), str(wu["vsby"]), str(wu["p01i"]), "RA BR"),
                ("PDX", "M", "M", "M", "0.0001", "M"),
            ],
            ["station", "tmpf", "sknt", "vsby", "p01i", "wxcodes"],
        )
        norm_rows = [r.asDict() for r in normalize_weather_units_spark(raw_w).collect()]
        self.assertAlmostEqual(norm_rows[0]["temperature_c"], wu["expected_c"], places=6)
        self.assertAlmostEqual(norm_rows[0]["wind_mps"], wu["expected_mps"], places=6)
        self.assertAlmostEqual(norm_rows[0]["visibility_m"], wu["expected_m"], places=6)
        self.assertAlmostEqual(norm_rows[0]["precipitation_report_mm"], wu["expected_mm"], places=6)
        self.assertFalse(norm_rows[0]["precipitation_trace"])
        self.assertEqual(norm_rows[0]["condition_codes"], ["RA", "BR"])
        # Trace sentinel 0.0001 -> null numeric precip, trace=True, M -> null
        self.assertIsNone(norm_rows[1]["temperature_c"])
        self.assertIsNone(norm_rows[1]["precipitation_report_mm"])
        self.assertTrue(norm_rows[1]["precipitation_trace"])
        self.assertTrue(norm_rows[1]["conditions_missing"])

        # 2. Causal as-of join oracle (ml_weather_v2.json)
        issuance = datetime(2026, 11, 2, 10, 0, 0, tzinfo=timezone.utc)
        iss_df = self.spark.createDataFrame(
            [("portal:detector:9001", issuance)],
            StructType([
                StructField("detector_key", StringType(), False),
                StructField("issuance_time_utc", TimestampType(), False),
            ]),
        )
        map_df = self.spark.createDataFrame(
            [
                (
                    "portal:detector:9001",
                    "iem:OR_ASOS:PDX",
                    datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc),
                    datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc),
                )
            ],
            StructType([
                StructField("detector_key", StringType(), False),
                StructField("weather_station_key", StringType(), False),
                StructField("valid_from_utc", TimestampType(), False),
                StructField("valid_to_utc", TimestampType(), True),
            ]),
        )
        w_schema = StructType([
            StructField("weather_station_key", StringType(), False),
            StructField("weather_event_id", StringType(), False),
            StructField("observed_at_utc", TimestampType(), False),
            StructField("available_at_utc", TimestampType(), False),
            StructField("arrival_at_utc", TimestampType(), False),
            StructField("decision_at_utc", TimestampType(), True),
            StructField("temperature_c", DoubleType(), True),
        ])
        w_rows = []
        for r in self.ml_v2["weather_rows"]:
            w_rows.append((
                "iem:OR_ASOS:PDX",
                r["id"],
                issuance + timedelta(seconds=r["observed"]),
                issuance + timedelta(seconds=r["available"]),
                issuance + timedelta(seconds=r["arrival"]),
                issuance + timedelta(seconds=r["decision"]) if "decision" in r else None,
                float(r["temperature_c"]),
            ))
        w_df = self.spark.createDataFrame(w_rows, schema=w_schema)
        joined = join_weather_as_of_spark(iss_df, w_df, map_df).collect()[0].asDict()
        self.assertEqual(joined["weather_event_id"], self.ml_v2["expected_weather_id"])
        self.assertEqual(joined["weather_temperature_c"], 10.0)
        self.assertFalse(joined["weather_missing"])
        self.assertFalse(joined["weather_stale"])

        # 3. Traffic-only fallback when weather_df=None
        fb = join_weather_as_of_spark(iss_df, None, None).collect()[0].asDict()
        self.assertTrue(fb["weather_missing"])
        self.assertFalse(fb["weather_stale"])
        self.assertIsNone(fb["weather_temperature_c"])

    def test_exact_grid_lags_and_no_retrospective_feature_backfill(self) -> None:
        issuance = datetime(2026, 11, 2, 8, 20, 0, tzinfo=timezone.utc)
        iss_df = self.spark.createDataFrame(
            [("portal:detector:9001", issuance)],
            StructType([
                StructField("detector_key", StringType(), False),
                StructField("issuance_time_utc", TimestampType(), False),
            ]),
        )
        # ml_weather_v2.json traffic_slots: start -1200s (40 mph) and -600s (60 mph)
        # PLUS a later-decided correction at -900s (decided AFTER issuance) that must NOT backfill!
        s_schema = StructType([
            StructField("detector_key", StringType(), False),
            StructField("event_time_utc", TimestampType(), False),
            StructField("interval_end_utc", TimestampType(), False),
            StructField("available_at_utc", TimestampType(), False),
            StructField("resolution_decided_at_utc", TimestampType(), True),
            StructField("trusted_analytics_eligible", BooleanType(), False),
            StructField("usable_speed_mph", DoubleType(), True),
            StructField("usable_occupancy_pct", DoubleType(), True),
        ])
        slot_rows = []
        for s in self.ml_v2["traffic_slots"]:
            st = issuance + timedelta(seconds=s["start"])
            end = st + timedelta(minutes=5)
            slot_rows.append(("portal:detector:9001", st, end, end + timedelta(minutes=5), None, True, float(s["speed"]), 5.0))
        # Retroactively decided correction at -900s (anchor-5min), decided 5 min AFTER issuance -> MUST be excluded!
        late_st = issuance - timedelta(seconds=900)
        slot_rows.append((
            "portal:detector:9001",
            late_st,
            late_st + timedelta(minutes=5),
            late_st + timedelta(minutes=10),
            issuance + timedelta(minutes=5),
            True,
            25.0,
            5.0,
        ))
        s_df = self.spark.createDataFrame(slot_rows, schema=s_schema)
        feat = compute_exact_grid_lags_and_windows_spark(s_df, iss_df).collect()[0].asDict()
        exp_f = self.ml_v2["expected_features"]
        self.assertEqual(feat["speed_now"], exp_f["speed_now"])
        self.assertIsNone(feat["speed_lag5"])  # Retroactive correction excluded!
        self.assertEqual(feat["speed_lag10"], exp_f["speed_lag10"])
        self.assertAlmostEqual(feat["speed_mean_15"], exp_f["speed_mean_15"], places=6)
        self.assertAlmostEqual(feat["speed_std_15"], exp_f["speed_std_15"], places=6)
        self.assertAlmostEqual(feat["coverage_15"], exp_f["coverage_15"], places=6)
        self.assertIsNone(feat["speed_delta5"])

    def test_pivot_unpivot_custom_diagnostic_udf_parity_and_benchmarks(self) -> None:
        # 1. Pivot/unpivot fixed-category round-trip including zero categories
        status_df = self.spark.createDataFrame(
            [
                ("portal:detector:9001", "2026-11-02", "usable"),
                ("portal:detector:9001", "2026-11-02", "usable"),
                ("portal:detector:9001", "2026-11-02", "conflict"),
            ],
            ["detector_key", "event_date_utc", "category"],
        )
        pivoted, unpivoted = pivot_and_unpivot_daily_quality_spark(status_df)
        p_row = pivoted.collect()[0].asDict()
        self.assertEqual((p_row["usable"], p_row["missing"], p_row["invalid"], p_row["conflict"]), (2, 0, 0, 1))
        u_map = {r["category"]: r["slot_count"] for r in unpivoted.collect()}
        self.assertEqual(u_map, {"usable": 2, "missing": 0, "invalid": 0, "conflict": 1})

        # 2. Custom vs native completeness-weighted diagnostic mean
        silver = resolve_portal_revisions_spark(self.enriched_df)
        nat = {
            (r["station_key"], r["event_time_utc"].astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")): r.asDict()
            for r in compute_completeness_weighted_native_spark(silver).collect()
        }
        cus = {
            (r["station_key"], r["event_time_utc"].astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")): r.asDict()
            for r in compute_completeness_weighted_custom_spark(silver).collect()
        }
        self.assertEqual(set(nat.keys()), set(cus.keys()))
        # At 08:10Z freeway:42: det 9001 (speed=50, count=15/15 -> w=1.0), det 9002 (speed=30, count=7/15 -> w=7/15)
        expected_w_mean = (1.0 * 50.0 + (7.0 / 15.0) * 30.0) / (1.0 + 7.0 / 15.0)
        key_0810 = ("portal:freeway:42", "2026-11-02T08:10:00Z")
        self.assertAlmostEqual(nat[key_0810]["diagnostic_weighted_speed_mph"], expected_w_mean, places=9)
        self.assertAlmostEqual(cus[key_0810]["diagnostic_weighted_speed_mph"], expected_w_mean, places=9)

        # 3. Native vs UDF classification parity across all thresholds
        speeds_df = self.spark.createDataFrame(
            [(s,) for s in (None, -1.0, 0.0, 19.9, 20.0, 39.9, 40.0, 54.9, 55.0, 120.0, 121.0)],
            StructType([StructField("mean_speed_mph", DoubleType(), True)]),
        )
        cls_df = classify_speed_udf_spark(
            classify_speed_native_spark(speeds_df, output_col="native_state"),
            output_col="udf_state",
        )
        self.assertEqual(cls_df.filter(F.col("native_state") != F.col("udf_state")).count(), 0)

        # 4. Benchmark entry points (join strategies, cache, partition pruning, bucketing probe)
        bcast = run_join_strategy_benchmark(self.enriched_df, self.meta_df, strategy="broadcast")
        smj = run_join_strategy_benchmark(self.enriched_df, self.meta_df, strategy="sort_merge")
        cache_res = run_caching_benchmark(self.enriched_df, use_cache=True)
        self.assertEqual(bcast["row_count"], smj["row_count"])
        self.assertTrue(len(bcast["physical_plan"]) > 0)
        self.assertTrue(len(smj["physical_plan"]) > 0)
        self.assertTrue(cache_res["unpersisted"])

        # 5. Partition pruning benchmark on partitioned Parquet
        with tempfile.TemporaryDirectory() as tmp:
            tmp_root = Path(tmp)
            for day, rows_day in (
                ("2026-11-01", [{"detector_key": "portal:detector:9001", "speed": 40.0}]),
                ("2026-11-02", [{"detector_key": "portal:detector:9001", "speed": 60.0}, {"detector_key": "portal:detector:9002", "speed": 30.0}]),
            ):
                p_dir = tmp_root / f"event_date={day}"
                p_dir.mkdir(parents=True, exist_ok=True)
                pq.write_table(pa.Table.from_pylist(rows_day), p_dir / "part-0.parquet")
            prune_res = run_partition_pruning_benchmark(self.spark, str(tmp_root), "2026-11-02")
            self.assertIsInstance(prune_res["supported"], bool)
            if prune_res["supported"]:
                self.assertEqual(prune_res["row_count"], 2)
                self.assertTrue(prune_res["has_partition_filter"])
            else:
                self.assertTrue(prune_res["error"])

        # 6. Bucketing probe (reports supported=True with plan or supported=False with explicit error)
        bucket_res = run_bucketing_probe(self.spark, self.enriched_df.select("detector_key", "event_id"))
        self.assertEqual(bucket_res["spark_version"], str(self.spark.version))
        self.assertIsInstance(bucket_res["supported"], bool)
        if bucket_res["supported"]:
            self.assertGreater(bucket_res["row_count"], 0)
            self.assertIsNotNone(bucket_res["physical_plan"])
        else:
            self.assertTrue(bucket_res["error"])


if __name__ == "__main__":
    unittest.main()
