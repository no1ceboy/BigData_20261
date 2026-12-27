"""Task S03 PySpark tests: batch/stream feature parity (<= 1e-9) and Spark streaming operator verification."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import unittest

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from freewaypulse.batch.aggregates import compute_exact_grid_lags_and_windows_spark
from freewaypulse.batch.weather_join import join_weather_as_of_spark
from freewaypulse.streaming.portal_streaming import (
    BoundedPortalStreamProcessor,
    build_portal_window_agg_stream_df,
)
from freewaypulse.streaming.portal_validation import (
    enrich_portal_silver_spark,
    normalize_metadata_rows,
    parse_and_validate_portal_spark,
    validate_portal_batch_records,
)
from freewaypulse.streaming.schema import PORTAL_DETECTOR_METADATA_SCHEMA

FIXTURES = Path(__file__).parent / "fixtures" / "portal_v1"


class S03StreamingSparkParityTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (
            SparkSession.builder.appName("test-freewaypulse-s03-parity")
            .master("local[2]")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.metadata = json.loads((FIXTURES / "metadata.json").read_text(encoding="utf-8"))
        cls.ml_v2 = json.loads((FIXTURES / "ml_weather_v2.json").read_text(encoding="utf-8"))

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_batch_and_stream_features_match_within_1e_9_on_same_as_of_snapshot(self) -> None:
        issuance = datetime(2026, 11, 2, 8, 20, 0, tzinfo=timezone.utc)
        det_key = "portal:detector:9001"
        weather_station = "iem:OR_ASOS:PDX"

        # 1. Build streaming snapshot via BoundedPortalStreamProcessor
        proc = BoundedPortalStreamProcessor(dataset_id="s03-parity", query_id="q-parity", output_mode="update")
        silver_rows_py = []
        for idx, slot in enumerate(self.ml_v2["traffic_slots"]):
            st = issuance + timedelta(seconds=slot["start"])
            item = {
                "case": f"slot_{idx}",
                "raw": {
                    "id": idx + 1,
                    "detector_id": 9001,
                    "starttime": st.strftime("%Y-%m-%dT%H:%M:%S+00:00"),
                    "resolution": "00:05:00",
                    "speed": slot["speed"],
                    "occupancy": 5,
                    "volume": 10,
                    "countreadings": 15,
                },
            }
            silver_rows_py.extend(validate_portal_batch_records([item], self.metadata, input_mode="raw")["silver_rows"])
        proc.process_microbatch(silver_rows_py, batch_id=0)

        w_rows_py = [
            {
                "weather_station_key": weather_station,
                "weather_event_id": r["id"],
                "observed_at_utc": issuance + timedelta(seconds=r["observed"]),
                "available_at_utc": issuance + timedelta(seconds=r["available"]),
                "arrival_at_utc": issuance + timedelta(seconds=r["arrival"]),
                "decision_at_utc": (issuance + timedelta(seconds=r["decision"])) if "decision" in r else None,
                "temperature_c": float(r["temperature_c"]),
            }
            for r in self.ml_v2["weather_rows"]
        ]
        stream_feat = proc.issue_features_at(
            det_key, issuance, weather_rows=w_rows_py, weather_station_key=weather_station
        )

        # 2. Build batch snapshot via S02 Spark transforms on identical inputs
        iss_df = self.spark.createDataFrame(
            [(det_key, issuance)],
            StructType([
                StructField("detector_key", StringType(), False),
                StructField("issuance_time_utc", TimestampType(), False),
            ]),
        )
        s_schema = StructType([
            StructField("detector_key", StringType(), False),
            StructField("event_time_utc", TimestampType(), False),
            StructField("interval_end_utc", TimestampType(), False),
            StructField("available_at_utc", TimestampType(), False),
            StructField("trusted_analytics_eligible", BooleanType(), False),
            StructField("usable_speed_mph", DoubleType(), True),
            StructField("usable_occupancy_pct", DoubleType(), True),
        ])
        s_df = self.spark.createDataFrame(
            [
                (
                    r["detector_key"],
                    r["event_time_utc"],
                    r["interval_end_utc"],
                    r["available_at_utc"],
                    r["trusted_analytics_eligible"],
                    r["usable_speed_mph"],
                    r["usable_occupancy_pct"],
                )
                for r in silver_rows_py
            ],
            schema=s_schema,
        )
        batch_traffic_df = compute_exact_grid_lags_and_windows_spark(s_df, iss_df)

        map_df = self.spark.createDataFrame(
            [(det_key, weather_station, datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc), datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc))],
            StructType([
                StructField("detector_key", StringType(), False),
                StructField("weather_station_key", StringType(), False),
                StructField("valid_from_utc", TimestampType(), False),
                StructField("valid_to_utc", TimestampType(), True),
            ]),
        )
        w_df = self.spark.createDataFrame(
            [
                (
                    w["weather_station_key"],
                    w["weather_event_id"],
                    w["observed_at_utc"],
                    w["available_at_utc"],
                    w["arrival_at_utc"],
                    w["decision_at_utc"],
                    w["temperature_c"],
                )
                for w in w_rows_py
            ],
            StructType([
                StructField("weather_station_key", StringType(), False),
                StructField("weather_event_id", StringType(), False),
                StructField("observed_at_utc", TimestampType(), False),
                StructField("available_at_utc", TimestampType(), False),
                StructField("arrival_at_utc", TimestampType(), False),
                StructField("decision_at_utc", TimestampType(), True),
                StructField("temperature_c", DoubleType(), True),
            ]),
        )
        batch_full = join_weather_as_of_spark(batch_traffic_df, w_df, map_df).collect()[0].asDict()

        # 3. Verify numeric parity <= 1e-9 and exact equality on IDs/flags
        numeric_cols = (
            "speed_now",
            "speed_lag5",
            "speed_lag10",
            "speed_lag15",
            "speed_mean_15",
            "speed_mean_30",
            "speed_mean_60",
            "speed_std_15",
            "speed_std_30",
            "coverage_15",
            "coverage_30",
            "coverage_60",
            "speed_delta5",
            "speed_delta15",
            "weather_temperature_c",
        )
        for col_name in numeric_cols:
            with self.subTest(feature=col_name):
                sv, bv = stream_feat[col_name], batch_full[col_name]
                if sv is None or bv is None:
                    self.assertIsNone(sv)
                    self.assertIsNone(bv)
                else:
                    self.assertLessEqual(abs(sv - bv), 1e-9)

        self.assertEqual(stream_feat["weather_event_id"], batch_full["weather_event_id"])
        self.assertEqual(stream_feat["weather_missing"], batch_full["weather_missing"])
        self.assertEqual(stream_feat["weather_stale"], batch_full["weather_stale"])

    def test_spark_watermarked_window_operator_executes_cleanly(self) -> None:
        raw_df = self.spark.createDataFrame(
            [
                ('{"id":1,"detector_id":9001,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":60,"occupancy":5,"volume":10,"countreadings":15}', "f#0"),
                ('{"id":1,"detector_id":9001,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":60,"occupancy":5,"volume":10,"countreadings":15}', "f#1"),
                ('{"id":2,"detector_id":9002,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":30,"occupancy":5,"volume":10,"countreadings":15}', "f#2"),
            ],
            ["value", "raw_ref"],
        ).coalesce(2)
        val_df, _ = parse_and_validate_portal_spark(raw_df, input_mode="raw", payload_col="value", raw_ref_col="raw_ref")
        meta_rows, def_ver = normalize_metadata_rows(self.metadata)
        meta_df = self.spark.createDataFrame(meta_rows, schema=PORTAL_DETECTOR_METADATA_SCHEMA)
        silver_df = enrich_portal_silver_spark(val_df, meta_df, default_metadata_version=def_ver)
        agg = build_portal_window_agg_stream_df(silver_df, watermark="10 minutes").collect()
        self.assertEqual(len(agg), 1)
        self.assertEqual(agg[0]["entity_key"], "portal:freeway:42")
        self.assertEqual(agg[0]["mean_speed_mph"], 45.0)
        self.assertEqual(agg[0]["usable_speed_count"], 2)

    def test_spark_structured_streaming_modes_and_checkpoint_restart(self) -> None:
        """Exercise real Spark readStream/writeStream across append, update, and complete modes
        with event-time watermarking and checkpoint persistence across microbatch restarts."""
        import tempfile
        from pyspark.sql import functions as F

        stream_schema = StructType([
            StructField("detector_key", StringType(), False),
            StructField("event_time_utc", TimestampType(), False),
            StructField("usable_speed_mph", DoubleType(), True),
        ])

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            mode_counts = {}
            for mode in ("append", "complete", "update"):
                src_dir = root / f"in_{mode}"
                src_dir.mkdir(parents=True, exist_ok=True)
                (src_dir / "batch_01.json").write_text(
                    "\n".join([
                        json.dumps({"detector_key": "portal:detector:9001", "event_time_utc": "2026-11-02T08:00:00Z", "usable_speed_mph": 60.0}),
                        json.dumps({"detector_key": "portal:detector:9001", "event_time_utc": "2026-11-02T08:02:00Z", "usable_speed_mph": 50.0}),
                    ]) + "\n",
                    encoding="utf-8",
                )
                ckpt = root / f"ckpt_{mode}"
                collected: list[dict] = []

                def _sink(batch_df, _batch_id, _acc=collected):
                    _acc.extend([r.asDict() for r in batch_df.collect()])

                stream_df = (
                    self.spark.readStream.schema(stream_schema)
                    .json(str(src_dir))
                    .withWatermark("event_time_utc", "10 minutes")
                    .groupBy(
                        F.col("detector_key"),
                        F.window(F.col("event_time_utc"), "5 minutes").alias("win"),
                    )
                    .agg(
                        F.avg("usable_speed_mph").alias("mean_speed_mph"),
                        F.count("usable_speed_mph").alias("obs_count"),
                    )
                )
                q = (
                    stream_df.writeStream.outputMode(mode)
                    .option("checkpointLocation", str(ckpt))
                    .foreachBatch(_sink)
                    .trigger(availableNow=True)
                    .start()
                )
                q.awaitTermination()
                mode_counts[mode] = len(collected)

                # Restart from the same checkpoint after adding a second batch (including one late event).
                # Complete mode retains all historical windows by Spark design; append/update drop past watermark.
                if mode in ("update", "append"):
                    (src_dir / "batch_02.json").write_text(
                        "\n".join([
                            json.dumps({"detector_key": "portal:detector:9001", "event_time_utc": "2026-11-02T08:20:00Z", "usable_speed_mph": 42.0}),
                            json.dumps({"detector_key": "portal:detector:9001", "event_time_utc": "2026-11-02T07:40:00Z", "usable_speed_mph": 15.0}),
                        ]) + "\n",
                        encoding="utf-8",
                    )
                    q2 = (
                        stream_df.writeStream.outputMode(mode)
                        .option("checkpointLocation", str(ckpt))
                        .foreachBatch(_sink)
                        .trigger(availableNow=True)
                        .start()
                    )
                    q2.awaitTermination()
                    if mode == "update":
                        self.assertGreaterEqual(len(collected), 2)
                    else:
                        # Advance one more trigger so append flushes the finalized 08:00 window past watermark.
                        (src_dir / "batch_03.json").write_text(
                            json.dumps({"detector_key": "portal:detector:9001", "event_time_utc": "2026-11-02T08:25:00Z", "usable_speed_mph": 44.0}) + "\n",
                            encoding="utf-8",
                        )
                        q3 = (
                            stream_df.writeStream.outputMode("append")
                            .option("checkpointLocation", str(ckpt))
                            .foreachBatch(_sink)
                            .trigger(availableNow=True)
                            .start()
                        )
                        q3.awaitTermination()
                        self.assertTrue(
                            any(r["mean_speed_mph"] == 55.0 and r["obs_count"] == 2 for r in collected),
                            f"Expected finalized 08:00 window (55.0 mph, n=2) in {collected}",
                        )
                    self.assertFalse(
                        any(r["mean_speed_mph"] == 15.0 for r in collected),
                        f"Late 07:40 event should be dropped by 10m watermark: {collected}",
                    )

            # update and complete emit the open window immediately; append holds until watermark passes
            self.assertGreaterEqual(mode_counts["update"], 1)
            self.assertGreaterEqual(mode_counts["complete"], 1)
            self.assertEqual(mode_counts["append"], 0)


if __name__ == "__main__":
    unittest.main()
