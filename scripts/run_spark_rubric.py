"""Runnable Spark entrypoint for E02 (Spark plans/pruning/multi-join/bucketing/UDF/pivot/custom-agg/CBO),
A03 (Chronological Exact-Grid MLlib), and A04 (GraphFrames).

Fixes & rubric coverage:
- Strict chronological Train / Validation / Test split (zero look-ahead data leakage).
- Exact 5-minute UTC grid lags/leads (no silent jumps across time gaps) and contract-compliant
  congestion onset labeling (non-congested at issuance -> <40 mph within +5/+10/+15 min).
- Broadcast vs Sort-Merge join + 3-way Multi-Join (traffic + detectors + weather).
- Partition pruning (PartitionFilters), Parquet Snappy compression, StorageLevel cache comparison.
- Pivot/Unpivot round-trip, Custom RDD combineByKey aggregation vs Native SQL, Custom UDF vs Native SQL.
- Catalog Bucketing (bucketBy + saveAsTable) + Cost-Based Optimization (ANALYZE TABLE COMPUTE STATISTICS).
- Real Spark MLlib (Persistence vs LinearRegression vs GBTRegressor; Logistic vs GBTClassifier).
- GraphFrames JVM (connectedComponents, pageRank, shortestPaths) on Linux/Docker.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import gzip
import json
import math
from pathlib import Path
import time

from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator, RegressionEvaluator
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from freewaypulse.batch.aggregates import (
    classify_speed_native_spark,
    classify_speed_udf_spark,
    compute_completeness_weighted_custom_spark,
    compute_completeness_weighted_native_spark,
    pivot_and_unpivot_daily_quality_spark,
)
from freewaypulse.batch.benchmarks import capture_physical_plan, run_bucketing_probe
from freewaypulse.producer.portal import iter_portal_raw_rows


def stage_portal_ndjson(portal_json: Path, ndjson_out: Path, max_rows: int) -> int:
    """Stream single-line PORTAL JSON array into splittable NDJSON for parallel Spark reads."""
    ndjson_out.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with ndjson_out.open("w", encoding="utf-8") as out:
        for _, raw_slice in iter_portal_raw_rows(portal_json):
            if max_rows and count >= max_rows:
                break
            out.write(raw_slice + "\n")
            count += 1
    return count


def stage_portal_dir_ndjson(portal_dir: Path, ndjson_out: Path, max_rows: int) -> tuple[int, float]:
    """Stream a directory of daily PORTAL .json.gz files into splittable NDJSON."""
    ndjson_out.parent.mkdir(parents=True, exist_ok=True)
    files = sorted(portal_dir.glob("*.json.gz"))
    count = 0
    raw_bytes = 0
    with ndjson_out.open("w", encoding="utf-8") as out:
        for path in files:
            raw_bytes += path.stat().st_size
            with gzip.open(path, "rt", encoding="utf-8") as fh:
                rows = json.load(fh)
            if not isinstance(rows, list):
                continue
            for row in rows:
                if max_rows and count >= max_rows:
                    return count, round(raw_bytes / (1024 * 1024), 2)
                out.write(json.dumps(row, separators=(",", ":")) + "\n")
                count += 1
    return count, round(raw_bytes / (1024 * 1024), 2)


def _dir_size_mb(path: Path) -> float:
    if not path.exists():
        return 0.0
    total = sum(p.stat().st_size for p in path.rglob("*") if p.is_file())
    return round(total / (1024 * 1024), 2)


def run_e02_spark(
    spark: SparkSession,
    ndjson_path: str,
    detectors_parquet: str,
    weather_glob: str,
    raw_json_size_mb: float,
    out_dir: Path,
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    df = (
        spark.read.json(ndjson_path)
        .withColumn("detector_key", F.concat(F.lit("portal:detector:"), F.col("detector_id").cast("string")))
        .withColumn("event_date", F.substring(F.col("starttime"), 1, 10))
    )
    meta_path = Path(detectors_parquet)
    if meta_path.exists():
        meta = spark.read.parquet(detectors_parquet).select("detector_key", "station_key", "expected_readings")
    else:
        meta = (
            df.select("detector_key")
            .distinct()
            .withColumn("station_key", F.lit(None).cast("string"))
            .withColumn("expected_readings", F.lit(15).cast("long"))
        )

    # 1. Broadcast vs Sort-Merge Join
    t0 = time.perf_counter()
    b_join = df.join(F.broadcast(meta), "detector_key", "left")
    b_count = b_join.count()
    b_sec = round(time.perf_counter() - t0, 4)
    b_plan = capture_physical_plan(b_join)

    t0 = time.perf_counter()
    sm_join = df.hint("merge").join(meta.hint("merge"), "detector_key", "left")
    sm_count = sm_join.count()
    sm_sec = round(time.perf_counter() - t0, 4)
    sm_plan = capture_physical_plan(sm_join)

    # 2. Multi-Join (3 tables: traffic + detectors + weather daily summary)
    multi_join_info: dict = {"supported": False}
    try:
        w_df = spark.read.option("header", True).csv(weather_glob)
        if "valid" in w_df.columns:
            w_daily = (
                w_df.withColumn("event_date", F.substring(F.col("valid"), 1, 10))
                .groupBy("event_date")
                .agg(F.count("*").alias("weather_obs_count"))
            )
            t0 = time.perf_counter()
            mj = b_join.join(F.broadcast(w_daily), "event_date", "left")
            mj_rows = mj.count()
            mj_sec = round(time.perf_counter() - t0, 4)
            (out_dir / "multi_join_plan.txt").write_text(capture_physical_plan(mj), encoding="utf-8")
            multi_join_info = {"supported": True, "rows": mj_rows, "seconds": mj_sec}
    except Exception as exc:
        multi_join_info = {"supported": False, "reason": str(exc)}

    # 3. Window + Cache cold/warm & StorageLevel persistence comparison
    w = Window.partitionBy("detector_id").orderBy("starttime")
    feat_df = b_join.withColumn("speed_lag1", F.lag("speed", 1).over(w)).persist(StorageLevel.MEMORY_AND_DISK)
    t0 = time.perf_counter()
    _ = feat_df.count()
    cold_sec = round(time.perf_counter() - t0, 4)
    t0 = time.perf_counter()
    _ = feat_df.count()
    warm_sec = round(time.perf_counter() - t0, 4)
    feat_df.unpersist(blocking=True)

    mem_df = b_join.withColumn("speed_lag1", F.lag("speed", 1).over(w)).persist(StorageLevel.MEMORY_ONLY)
    t0 = time.perf_counter()
    _ = mem_df.count()
    mem_cold_sec = round(time.perf_counter() - t0, 4)
    t0 = time.perf_counter()
    _ = mem_df.count()
    mem_warm_sec = round(time.perf_counter() - t0, 4)
    mem_df.unpersist(blocking=True)

    # 4. Partition Pruning + Parquet Snappy compression benchmark
    pruning_info: dict = {"supported": False}
    parquet_dir = Path("data/runs/portal_partitioned_parquet")
    try:
        sample_date = df.select("event_date").orderBy("event_date").limit(1).collect()[0]["event_date"]
        df.select("detector_id", "starttime", "speed", "occupancy", "volume", "countreadings", "event_date") \
            .write.mode("overwrite").partitionBy("event_date").parquet(str(parquet_dir))
        pruned_df = spark.read.parquet(str(parquet_dir)).filter(F.col("event_date") == F.lit(sample_date))
        t0 = time.perf_counter()
        pruned_rows = pruned_df.count()
        pruned_sec = round(time.perf_counter() - t0, 4)
        pruning_plan = capture_physical_plan(pruned_df)
        (out_dir / "pruning_plan.txt").write_text(pruning_plan, encoding="utf-8")
        pq_mb = _dir_size_mb(parquet_dir)
        pruning_info = {
            "supported": True,
            "target_date": sample_date,
            "pruned_rows": pruned_rows,
            "seconds": pruned_sec,
            "raw_json_mb": raw_json_size_mb,
            "parquet_snappy_mb": pq_mb,
            "compression_ratio": round(raw_json_size_mb / pq_mb, 2) if pq_mb > 0 and raw_json_size_mb > 0 else None,
            "has_partition_filters": "PartitionFilters" in pruning_plan,
        }
    except Exception as exc:
        pruning_info = {
            "supported": False,
            "reason": f"Parquet write requires Hadoop native IO (run via scripts/run_spark_docker.ps1 on Linux): {exc}",
        }

    # 5. Pivot & Unpivot daily quality round-trip (Complex Aggregations rubric)
    grid_status_df = df.select(
        "detector_key",
        F.col("event_date").alias("event_date_utc"),
        F.when(F.col("speed").isNull(), F.lit("missing"))
        .when((F.col("speed") < 0) | (F.col("speed") > 120), F.lit("invalid"))
        .otherwise(F.lit("usable"))
        .alias("category"),
    )
    t0 = time.perf_counter()
    pivoted_df, unpivoted_df = pivot_and_unpivot_daily_quality_spark(grid_status_df)
    pivot_total = int(pivoted_df.selectExpr("sum(usable + missing + invalid + conflict) as s").collect()[0]["s"] or 0)
    unpivot_total = int(unpivoted_df.selectExpr("sum(slot_count) as s").collect()[0]["s"] or 0)
    pivot_sec = round(time.perf_counter() - t0, 4)
    (out_dir / "pivot_plan.txt").write_text(capture_physical_plan(pivoted_df), encoding="utf-8")
    pivot_info = {
        "pivot_total": pivot_total,
        "unpivot_total": unpivot_total,
        "roundtrip_equal": pivot_total == unpivot_total,
        "seconds": pivot_sec,
    }

    # 6. Custom UDF vs Native Spark SQL classification benchmark (on up to 200k slice for bounded Python UDF cost)
    udf_sample = df.select(F.col("speed").cast("double").alias("usable_speed_mph")).limit(200_000).cache()
    sample_n = udf_sample.count()
    t0 = time.perf_counter()
    native_cls = classify_speed_native_spark(udf_sample, speed_col="usable_speed_mph", output_col="state")
    native_counts = {r["state"]: r["count"] for r in native_cls.groupBy("state").count().collect()}
    native_sec = round(time.perf_counter() - t0, 4)
    (out_dir / "native_cls_plan.txt").write_text(capture_physical_plan(native_cls), encoding="utf-8")

    t0 = time.perf_counter()
    udf_cls = classify_speed_udf_spark(udf_sample, speed_col="usable_speed_mph", output_col="state")
    udf_counts = {r["state"]: r["count"] for r in udf_cls.groupBy("state").count().collect()}
    udf_sec = round(time.perf_counter() - t0, 4)
    (out_dir / "udf_cls_plan.txt").write_text(capture_physical_plan(udf_cls), encoding="utf-8")
    udf_sample.unpersist(blocking=True)
    udf_info = {
        "sample_rows": sample_n,
        "native_seconds": native_sec,
        "udf_seconds": udf_sec,
        "speedup_native_over_udf": round(udf_sec / native_sec, 2) if native_sec > 0 else None,
        "parity_exact": native_counts == udf_counts,
    }

    # 7. Custom Aggregation (RDD combineByKey) vs Native SQL completeness-weighted mean (bounded 200k slice)
    agg_sample = (
        df.select(
            "detector_key",
            F.col("event_date").alias("event_date_utc"),
            F.lit(True).alias("trusted_analytics_eligible"),
            F.when((F.col("speed") >= 0) & (F.col("speed") <= 120), F.col("speed").cast("double")).alias("usable_speed_mph"),
            F.col("countreadings").cast("long").alias("countreadings"),
            F.lit(15).cast("long").alias("expected_readings"),
        )
        .limit(200_000)
        .cache()
    )
    agg_n = agg_sample.count()
    t0 = time.perf_counter()
    nat_agg = compute_completeness_weighted_native_spark(agg_sample, group_cols=("detector_key", "event_date_utc"))
    nat_rows = {
        (r["detector_key"], r["event_date_utc"]): r["diagnostic_weighted_speed_mph"]
        for r in nat_agg.collect()
    }
    nat_agg_sec = round(time.perf_counter() - t0, 4)

    t0 = time.perf_counter()
    cust_agg = compute_completeness_weighted_custom_spark(agg_sample, group_cols=("detector_key", "event_date_utc"))
    cust_rows = {
        (r["detector_key"], r["event_date_utc"]): r["diagnostic_weighted_speed_mph"]
        for r in cust_agg.collect()
    }
    cust_agg_sec = round(time.perf_counter() - t0, 4)
    agg_sample.unpersist(blocking=True)

    max_abs_diff = 0.0
    for k, nv in nat_rows.items():
        cv = cust_rows.get(k)
        if nv is not None and cv is not None:
            max_abs_diff = max(max_abs_diff, abs(float(nv) - float(cv)))
    custom_agg_info = {
        "sample_rows": agg_n,
        "groups": len(nat_rows),
        "native_seconds": nat_agg_sec,
        "custom_combineByKey_seconds": cust_agg_sec,
        "max_abs_diff": round(max_abs_diff, 12),
        "parity_within_1e_9": (set(nat_rows.keys()) == set(cust_rows.keys())) and max_abs_diff <= 1e-9,
    }

    # 8. Catalog Bucketing (bucketBy + saveAsTable) + Cost-Based Optimization (ANALYZE TABLE COMPUTE STATISTICS)
    bucket_sample = df.select("detector_key", "event_date", "speed").limit(200_000)
    bucket_probe = run_bucketing_probe(spark, bucket_sample, table_name="e02_bucket_probe", num_buckets=8)
    if bucket_probe.get("physical_plan"):
        (out_dir / "bucketing_plan.txt").write_text(bucket_probe["physical_plan"], encoding="utf-8")

    cbo_info: dict = {"supported": False, "cbo_enabled": spark.conf.get("spark.sql.cbo.enabled", "false")}
    try:
        bucket_sample.write.mode("overwrite").bucketBy(8, "detector_key").sortBy("detector_key").saveAsTable("e02_cbo_traffic")
        spark.sql("ANALYZE TABLE e02_cbo_traffic COMPUTE STATISTICS FOR COLUMNS detector_key, speed")
        stats_rows = [r.asDict() for r in spark.sql("DESCRIBE EXTENDED e02_cbo_traffic").filter(F.col("col_name") == "Statistics").collect()]
        t_cbo = spark.table("e02_cbo_traffic")
        cbo_plan = capture_physical_plan(t_cbo.groupBy("detector_key").agg(F.avg("speed").alias("mean_speed")))
        (out_dir / "cbo_plan.txt").write_text(cbo_plan, encoding="utf-8")
        spark.sql("DROP TABLE IF EXISTS e02_cbo_traffic")
        cbo_info = {
            "supported": True,
            "cbo_enabled": spark.conf.get("spark.sql.cbo.enabled", "false"),
            "statistics": stats_rows[0]["data_type"] if stats_rows else None,
            "bucketed_plan_has_no_exchange": "Exchange hashpartitioning" not in cbo_plan,
        }
    except Exception as exc:
        cbo_info = {
            "supported": False,
            "cbo_enabled": spark.conf.get("spark.sql.cbo.enabled", "false"),
            "error": f"{type(exc).__name__}: {exc}",
        }

    result = {
        "task_id": "E02",
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "broadcast_join": {"rows": b_count, "seconds": b_sec},
        "sort_merge_join": {"rows": sm_count, "seconds": sm_sec},
        "multi_join_3way": multi_join_info,
        "cache_benchmark": {
            "storage_level": "MEMORY_AND_DISK",
            "cold_seconds": cold_sec,
            "warm_seconds": warm_sec,
            "memory_only_cold_seconds": mem_cold_sec,
            "memory_only_warm_seconds": mem_warm_sec,
        },
        "partition_pruning_and_compression": pruning_info,
        "pivot_unpivot_roundtrip": pivot_info,
        "udf_vs_native_classification": udf_info,
        "custom_agg_vs_native": custom_agg_info,
        "bucketing_probe": {k: v for k, v in bucket_probe.items() if k != "physical_plan"},
        "cbo_statistics": cbo_info,
    }
    (out_dir / "spark_results.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    (out_dir / "broadcast_plan.txt").write_text(b_plan, encoding="utf-8")
    (out_dir / "sort_merge_plan.txt").write_text(sm_plan, encoding="utf-8")


def run_a03_mllib(spark: SparkSession, ndjson_path: str, out_dir: Path) -> None:
    raw_df = spark.read.json(ndjson_path)
    vol_expr = (
        F.col("volume").cast("double")
        if "volume" in raw_df.columns
        else F.lit(None).cast("double")
    )
    df = (
        raw_df.select(
            "detector_id",
            "starttime",
            F.col("speed").cast("double").alias("speed"),
            F.col("occupancy").cast("double").alias("occupancy"),
            F.when(vol_expr >= 0, vol_expr).alias("volume"),
        )
        .filter((F.col("speed") >= 0) & (F.col("speed") <= 120) & (F.col("occupancy") >= 0) & (F.col("occupancy") <= 100))
        .withColumn("event_ts", F.to_timestamp(F.col("starttime")))
        .filter(F.col("event_ts").isNotNull())
        .withColumn("epoch_s", F.unix_timestamp(F.col("event_ts")))
        .withColumn("event_date", F.date_format(F.col("event_ts"), "yyyy-MM-dd"))
        .dropDuplicates(["detector_id", "epoch_s"])
        .withColumn("local_ts", F.from_utc_timestamp(F.col("event_ts"), "America/Los_Angeles"))
        .withColumn("hour_of_day", F.hour(F.col("local_ts")).cast("double"))
        .withColumn("day_of_week", F.dayofweek(F.col("local_ts")).cast("double"))
        .withColumn("is_weekend", F.when(F.dayofweek(F.col("local_ts")).isin(1, 7), 1.0).otherwise(0.0))
        .withColumn("hour_sin", F.sin(F.lit(2.0 * math.pi) * F.col("hour_of_day") / F.lit(24.0)))
        .withColumn("hour_cos", F.cos(F.lit(2.0 * math.pi) * F.col("hour_of_day") / F.lit(24.0)))
    )

    # Exact-grid 5-minute (300s) lags and leads — never jump silently across missing intervals
    w = Window.partitionBy("detector_id").orderBy("epoch_s")
    labeled = (
        df.withColumn("lag1_ts", F.lag("epoch_s", 1).over(w))
        .withColumn("lag2_ts", F.lag("epoch_s", 2).over(w))
        .withColumn("lead1_ts", F.lead("epoch_s", 1).over(w))
        .withColumn("lead2_ts", F.lead("epoch_s", 2).over(w))
        .withColumn("lead3_ts", F.lead("epoch_s", 3).over(w))
        .withColumn("speed_lag1", F.when(F.col("lag1_ts") == F.col("epoch_s") - 300, F.lag("speed", 1).over(w)))
        .withColumn("speed_lag2", F.when(F.col("lag2_ts") == F.col("epoch_s") - 600, F.lag("speed", 2).over(w)))
        .withColumn("lead1_speed", F.when(F.col("lead1_ts") == F.col("epoch_s") + 300, F.lead("speed", 1).over(w)))
        .withColumn("lead2_speed", F.when(F.col("lead2_ts") == F.col("epoch_s") + 600, F.lead("speed", 2).over(w)))
        .withColumn("target_speed", F.when(F.col("lead3_ts") == F.col("epoch_s") + 900, F.lead("speed", 3).over(w)))
        .withColumn("congested_15m_label", F.when(F.col("target_speed") < 40.0, 1.0).otherwise(0.0))
        # Contract-compliant congestion onset (test_specification_v2.py):
        # Eligible only when non-congested at issuance (speed >= 40 and speed_lag1 >= 40)
        # and all 3 future 5-min intervals (+5/+10/+15m) exist; positive if any drops < 40 mph.
        .withColumn(
            "onset_eligible",
            (F.col("speed") >= 40.0)
            & (F.col("speed_lag1") >= 40.0)
            & F.col("lead1_speed").isNotNull()
            & F.col("lead2_speed").isNotNull()
            & F.col("target_speed").isNotNull(),
        )
        .withColumn(
            "onset_label",
            F.when(
                (F.col("lead1_speed") < 40.0) | (F.col("lead2_speed") < 40.0) | (F.col("target_speed") < 40.0),
                1.0,
            ).otherwise(0.0),
        )
        .dropna(subset=["speed", "speed_lag1", "speed_lag2", "occupancy", "target_speed"])
        .withColumn("speed_delta", F.col("speed") - F.col("speed_lag1"))
    )

    labeled = labeled.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        # Strict chronological split (zero look-ahead data leakage):
        # Train: Jun-Sep 2025 | Validation: Oct 2025 | Test: Nov 2025
        train = labeled.filter(F.col("event_date") < F.lit("2025-10-01"))
        val = labeled.filter((F.col("event_date") >= F.lit("2025-10-01")) & (F.col("event_date") < F.lit("2025-11-01")))
        test = labeled.filter(F.col("event_date") >= F.lit("2025-11-01"))

        # Fallback chronological 70/15/15 split by date if user runs a partial slice (e.g. single month)
        if test.limit(1).count() == 0 or train.limit(1).count() == 0:
            dates = [r[0] for r in labeled.select("event_date").distinct().orderBy("event_date").collect()]
            c1 = dates[max(1, int(len(dates) * 0.7))]
            c2 = dates[max(2, int(len(dates) * 0.85))] if len(dates) >= 3 else c1
            train = labeled.filter(F.col("event_date") < F.lit(c1))
            val = labeled.filter((F.col("event_date") >= F.lit(c1)) & (F.col("event_date") < F.lit(c2)))
            test = labeled.filter(F.col("event_date") >= F.lit(c2))
            split_desc = f"chronological_70_15_15_cutoffs_{c1}_{c2}"
        else:
            split_desc = "chronological_train_Jun-Sep_val_Oct_test_Nov_2025"

        has_volume = train.filter(F.col("volume").isNotNull()).limit(1).count() > 0
        if has_volume:
            imputer_in = ["speed", "speed_lag1", "speed_lag2", "occupancy", "volume"]
            imputer_out = ["f_sp0", "f_sp1", "f_sp2", "f_occ", "f_vol"]
            feature_cols = [
                "f_sp0",
                "f_sp1",
                "f_sp2",
                "f_occ",
                "f_vol",
                "speed_delta",
                "hour_of_day",
                "day_of_week",
                "is_weekend",
                "hour_sin",
                "hour_cos",
            ]
        else:
            imputer_in = ["speed", "speed_lag1", "speed_lag2", "occupancy"]
            imputer_out = ["f_sp0", "f_sp1", "f_sp2", "f_occ"]
            feature_cols = [
                "f_sp0",
                "f_sp1",
                "f_sp2",
                "f_occ",
                "speed_delta",
                "hour_of_day",
                "day_of_week",
                "is_weekend",
                "hour_sin",
                "hour_cos",
            ]

        imputer = Imputer(inputCols=imputer_in, outputCols=imputer_out, strategy="median")
        vec = VectorAssembler(inputCols=feature_cols, outputCol="features")

        reg_mae = RegressionEvaluator(labelCol="target_speed", predictionCol="prediction", metricName="mae")
        reg_rmse = RegressionEvaluator(labelCol="target_speed", predictionCol="prediction", metricName="rmse")

        persist_df = test.withColumn("prediction", F.col("speed"))
        speed_metrics: dict = {
            "persistence-baseline": {
                "mae": round(reg_mae.evaluate(persist_df), 4),
                "rmse": round(reg_rmse.evaluate(persist_df), 4),
            }
        }
        has_val = val.limit(1).count() > 0
        for name, est in [
            ("speed-lr", LinearRegression(labelCol="target_speed", featuresCol="features", maxIter=100, regParam=0.1)),
            ("speed-gbt", GBTRegressor(labelCol="target_speed", featuresCol="features", maxIter=20, maxDepth=5, seed=2026)),
        ]:
            fitted = Pipeline(stages=[imputer, vec, est]).fit(train)
            preds = fitted.transform(test)
            entry = {
                "mae": round(reg_mae.evaluate(preds), 4),
                "rmse": round(reg_rmse.evaluate(preds), 4),
            }
            if has_val:
                val_preds = fitted.transform(val)
                entry["val_mae"] = round(reg_mae.evaluate(val_preds), 4)
                entry["val_rmse"] = round(reg_rmse.evaluate(val_preds), 4)
            speed_metrics[name] = entry

        # 1) Contract-compliant congestion onset (non-congested cohort only)
        onset_train = train.filter(F.col("onset_eligible"))
        onset_test = test.filter(F.col("onset_eligible"))
        onset_test_count = onset_test.count()
        onset_pos_count = onset_test.filter(F.col("onset_label") == 1.0).count()
        onset_base_rate = round(onset_pos_count / onset_test_count, 6) if onset_test_count else None

        cls_pr = BinaryClassificationEvaluator(labelCol="onset_label", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
        cls_roc = BinaryClassificationEvaluator(labelCol="onset_label", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
        onset_metrics: dict = {
            "cohort_policy": "non_congested_at_issuance_speed_ge_40_and_lag1_ge_40_future_3_slots_lt_40",
            "test_eligible_rows": onset_test_count,
            "test_positive_rows": onset_pos_count,
            "base_rate": onset_base_rate,
        }
        if onset_pos_count > 0 and onset_pos_count < onset_test_count:
            for name, est in [
                ("onset-lr", LogisticRegression(labelCol="onset_label", featuresCol="features", maxIter=100, regParam=0.1)),
                ("onset-gbt", GBTClassifier(labelCol="onset_label", featuresCol="features", maxIter=20, maxDepth=5, seed=2026)),
            ]:
                preds = Pipeline(stages=[imputer, vec, est]).fit(onset_train).transform(onset_test)
                onset_metrics[name] = {
                    "pr_auc": round(cls_pr.evaluate(preds), 4),
                    "roc_auc": round(cls_roc.evaluate(preds), 4),
                }

        # 2) All-row congested state at t+15m (for transparent comparison against onset cohort)
        state_pr = BinaryClassificationEvaluator(labelCol="congested_15m_label", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
        congested_state_metrics: dict = {}
        for name, est in [
            ("state-lr", LogisticRegression(labelCol="congested_15m_label", featuresCol="features", maxIter=100, regParam=0.1)),
            ("state-gbt", GBTClassifier(labelCol="congested_15m_label", featuresCol="features", maxIter=20, maxDepth=5, seed=2026)),
        ]:
            preds = Pipeline(stages=[imputer, vec, est]).fit(train).transform(test)
            congested_state_metrics[name] = {"pr_auc": round(state_pr.evaluate(preds), 4)}

        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "mllib_results.json").write_text(
            json.dumps(
                {
                    "task_id": "A03",
                    "split_policy": split_desc,
                    "exact_grid_enforced": True,
                    "features": feature_cols,
                    "train_rows": train.count(),
                    "val_rows": val.count(),
                    "test_rows": test.count(),
                    "speed_15m": speed_metrics,
                    "onset_15m": onset_metrics,
                    "congested_state_15m": congested_state_metrics,
                },
                indent=2,
            ),
            encoding="utf-8",
        )
    finally:
        labeled.unpersist()


def run_a04_graphframes(spark: SparkSession, stations_path: str, edges_path: str, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    try:
        from graphframes import GraphFrame

        v = spark.read.option("header", True).option("inferSchema", True).csv(stations_path).withColumnRenamed("station_id", "id")
        e = spark.read.option("header", True).option("inferSchema", True).csv(edges_path)
        src_col = "src" if "src" in e.columns else e.columns[0]
        dst_col = "dst" if "dst" in e.columns else e.columns[1]
        e = e.withColumnRenamed(src_col, "src").withColumnRenamed(dst_col, "dst")

        g = GraphFrame(v, e)
        spark.sparkContext.setCheckpointDir("data/runs/graph-checkpoints")
        comps = g.connectedComponents().groupBy("component").count().count()
        pr = g.pageRank(resetProbability=0.15, maxIter=5)
        top_hubs = [
            {"id": str(r["id"]), "pagerank": round(float(r["pagerank"]), 4)}
            for r in pr.vertices.orderBy(F.desc("pagerank")).limit(5).collect()
        ]
        landmark_id = top_hubs[0]["id"] if top_hubs else None
        sp_summary: dict = {}
        if landmark_id is not None:
            sp = g.shortestPaths(landmarks=[landmark_id])
            sp_dist = sp.select(F.col("distances").getItem(landmark_id).alias("hops")).filter(F.col("hops").isNotNull())
            sp_stats = sp_dist.agg(F.count("*").alias("reachable"), F.max("hops").alias("max_hops")).collect()[0]
            sp_summary = {
                "landmark": landmark_id,
                "reachable_vertices": int(sp_stats["reachable"] or 0),
                "max_hops": int(sp_stats["max_hops"] or 0),
            }
        payload = {
            "task_id": "A04",
            "engine": "graphframes-spark",
            "network_source": "PeMS District 7 (Alternative B; PORTAL d01-v3 edges.parquet has 0 verified directed edges)",
            "vertices": v.count(),
            "edges": e.count(),
            "connected_components": comps,
            "top_pagerank_hubs": top_hubs,
            "shortest_paths_to_top_hub": sp_summary,
        }
    except Exception as exc:
        import csv
        from freewaypulse.analytics.graph import connected_components

        with Path(stations_path).open("r", encoding="utf-8") as fh:
            v_ids = [str(r["station_id"]) for r in csv.DictReader(fh)]
        with Path(edges_path).open("r", encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            cols = reader.fieldnames or []
            s_col = "src" if "src" in cols else cols[0]
            d_col = "dst" if "dst" in cols else cols[1]
            edge_rows = [{"src": str(r[s_col]), "dst": str(r[d_col])} for r in reader]
        comps_map = connected_components(v_ids, edge_rows)
        payload = {
            "task_id": "A04",
            "engine": "python-graph-fallback",
            "fallback_reason": str(exc),
            "network_source": "PeMS District 7 (Alternative B; PORTAL d01-v3 edges.parquet has 0 verified directed edges)",
            "vertices": len(v_ids),
            "edges": len(edge_rows),
            "connected_components": len(set(comps_map.values())),
        }

    (out_dir / "graphframes_results.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--portal-json", default="data/portal/portal_data/I205N_2025-06_to_2025-11_5min.json")
    parser.add_argument("--portal-dir", default=None, help="Optional directory of daily PORTAL .json.gz files (e.g. data/portal-i205n-2026-11)")
    parser.add_argument("--detectors", default="data/portal/portal_d01_root/portal-2026-jun-nov/metadata/version=d01-v3/detectors.parquet")
    parser.add_argument("--weather-glob", default="data/portal/portal_d01_root/portal-2026-jun-nov/raw/weather/source=iem_asos/station=PDX_TTD_HIO/*/*.csv")
    parser.add_argument("--max-rows", type=int, default=300_000, help="Rows to stage from PORTAL input (0 = all)")
    parser.add_argument("--force-stage", action="store_true", help="Re-stage NDJSON even if data/runs/portal_staged.jsonl exists")
    parser.add_argument("--stations", default="data/d07-1week-mainline/processed/stations.csv")
    parser.add_argument("--edges", default="data/d07-1week-mainline/processed/edges.csv")
    parser.add_argument("--only-a03", action="store_true", help="Run only A03 MLlib (skip E02 and A04)")
    args = parser.parse_args()

    ndjson_path = Path("data/runs/portal_staged.jsonl")
    if args.portal_dir:
        portal_dir = Path(args.portal_dir)
        if args.force_stage or not ndjson_path.is_file() or ndjson_path.stat().st_size == 0:
            staged, raw_mb = stage_portal_dir_ndjson(portal_dir, ndjson_path, args.max_rows)
            print(f"Staged {staged} PORTAL rows from {portal_dir} to {ndjson_path}")
        else:
            raw_mb = round(sum(p.stat().st_size for p in portal_dir.glob("*.json.gz")) / (1024 * 1024), 2)
    else:
        portal_path = Path(args.portal_json)
        raw_mb = round(portal_path.stat().st_size / (1024 * 1024), 2) if portal_path.is_file() else 0.0
        if args.force_stage or not ndjson_path.is_file() or ndjson_path.stat().st_size == 0:
            staged = stage_portal_ndjson(portal_path, ndjson_path, args.max_rows)
            print(f"Staged {staged} PORTAL rows to {ndjson_path}")
        else:
            print(f"Reusing existing staged NDJSON: {ndjson_path} ({round(ndjson_path.stat().st_size / 1048576, 1)} MB)")

    spark = (
        SparkSession.builder
        .appName("FreewayPulse-Spark-Rubric")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.cbo.enabled", "true")
        .config("spark.sql.cbo.joinReorder.enabled", "true")
        .getOrCreate()
    )
    try:
        if args.only_a03:
            run_a03_mllib(spark, str(ndjson_path), Path("reports/A03"))
            print("Done! Report written to reports/A03")
        else:
            run_e02_spark(spark, str(ndjson_path), args.detectors, args.weather_glob, raw_mb, Path("reports/E02"))
            run_a03_mllib(spark, str(ndjson_path), Path("reports/A03"))
            run_a04_graphframes(spark, args.stations, args.edges, Path("reports/A04"))
            print("Done! Reports written to reports/E02, reports/A03, reports/A04")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
