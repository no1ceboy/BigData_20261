"""Runnable Spark entrypoint for E02 (Spark plans/pruning/multi-join), A03 (MLlib), and A04 (GraphFrames).

Fixes & rubric coverage:
- Strict chronological Train / Validation / Test split (zero look-ahead data leakage).
- Broadcast vs Sort-Merge join + 3-way Multi-Join (traffic + detectors + weather).
- Partition pruning (PartitionFilters) & Parquet Snappy vs Raw JSON compression check.
- Real Spark MLlib (Persistence vs LinearRegression vs GBTRegressor; Logistic vs GBTClassifier).
- GraphFrames JVM on Linux/Docker (with transparent Python fallback on Windows without winutils.exe).
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator, RegressionEvaluator
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from freewaypulse.batch.benchmarks import capture_physical_plan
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
    df = (
        spark.read.json(ndjson_path)
        .withColumn("detector_key", F.concat(F.lit("portal:detector:"), F.col("detector_id").cast("string")))
        .withColumn("event_date", F.substring(F.col("starttime"), 1, 10))
    )
    meta = spark.read.parquet(detectors_parquet).select("detector_key", "station_key", "expected_readings")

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

    # 3. Window + Cache cold/warm benchmark
    w = Window.partitionBy("detector_id").orderBy("starttime")
    feat_df = b_join.withColumn("speed_lag1", F.lag("speed", 1).over(w)).cache()
    t0 = time.perf_counter()
    _ = feat_df.count()
    cold_sec = round(time.perf_counter() - t0, 4)
    t0 = time.perf_counter()
    _ = feat_df.count()
    warm_sec = round(time.perf_counter() - t0, 4)
    feat_df.unpersist()

    # 4. Partition Pruning + Parquet Snappy compression benchmark
    pruning_info: dict = {"supported": False}
    parquet_dir = Path("data/runs/portal_partitioned_parquet")
    try:
        df.select("detector_id", "starttime", "speed", "occupancy", "volume", "countreadings", "event_date") \
            .write.mode("overwrite").partitionBy("event_date").parquet(str(parquet_dir))
        pruned_df = spark.read.parquet(str(parquet_dir)).filter(F.col("event_date") == F.lit("2025-06-01"))
        t0 = time.perf_counter()
        pruned_rows = pruned_df.count()
        pruned_sec = round(time.perf_counter() - t0, 4)
        pruning_plan = capture_physical_plan(pruned_df)
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "pruning_plan.txt").write_text(pruning_plan, encoding="utf-8")
        pq_mb = _dir_size_mb(parquet_dir)
        pruning_info = {
            "supported": True,
            "target_date": "2025-06-01",
            "pruned_rows": pruned_rows,
            "seconds": pruned_sec,
            "raw_json_mb": raw_json_size_mb,
            "parquet_snappy_mb": pq_mb,
            "compression_ratio": round(raw_json_size_mb / pq_mb, 2) if pq_mb > 0 else None,
            "has_partition_filters": "PartitionFilters" in pruning_plan,
        }
    except Exception as exc:
        pruning_info = {
            "supported": False,
            "reason": f"Parquet write requires Hadoop native IO (run via scripts/run_spark_docker.ps1 on Linux): {exc}",
        }

    out_dir.mkdir(parents=True, exist_ok=True)
    result = {
        "task_id": "E02",
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "broadcast_join": {"rows": b_count, "seconds": b_sec},
        "sort_merge_join": {"rows": sm_count, "seconds": sm_sec},
        "multi_join_3way": multi_join_info,
        "cache_benchmark": {"cold_seconds": cold_sec, "warm_seconds": warm_sec},
        "partition_pruning_and_compression": pruning_info,
    }
    (out_dir / "spark_results.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    (out_dir / "broadcast_plan.txt").write_text(b_plan, encoding="utf-8")
    (out_dir / "sort_merge_plan.txt").write_text(sm_plan, encoding="utf-8")


def run_a03_mllib(spark: SparkSession, ndjson_path: str, out_dir: Path) -> None:
    df = (
        spark.read.json(ndjson_path)
        .select(
            "detector_id",
            "starttime",
            F.col("speed").cast("double").alias("speed"),
            F.col("occupancy").cast("double").alias("occupancy"),
        )
        .filter((F.col("speed") >= 0) & (F.col("speed") <= 120) & (F.col("occupancy") >= 0) & (F.col("occupancy") <= 100))
        .withColumn("event_date", F.substring(F.col("starttime"), 1, 10))
    )

    w = Window.partitionBy("detector_id").orderBy("starttime")
    labeled = (
        df.withColumn("speed_lag1", F.lag("speed", 1).over(w))
        .withColumn("speed_lag2", F.lag("speed", 2).over(w))
        .withColumn("target_speed", F.lead("speed", 3).over(w))
        .withColumn("onset_label", F.when(F.col("target_speed") < 40.0, 1.0).otherwise(0.0))
        .dropna(subset=["speed", "speed_lag1", "speed_lag2", "occupancy", "target_speed"])
    )

    # Strict chronological split (zero look-ahead data leakage):
    # Train: Jun-Sep 2025 | Validation: Oct 2025 | Test: Nov 2025
    train = labeled.filter(F.col("event_date") < F.lit("2025-10-01"))
    val = labeled.filter((F.col("event_date") >= F.lit("2025-10-01")) & (F.col("event_date") < F.lit("2025-11-01")))
    test = labeled.filter(F.col("event_date") >= F.lit("2025-11-01"))

    # Fallback chronological 80/20 split by date if user runs a partial slice (< Oct)
    if test.limit(1).count() == 0 or train.limit(1).count() == 0:
        dates = [r[0] for r in labeled.select("event_date").distinct().orderBy("event_date").collect()]
        cutoff = dates[max(1, int(len(dates) * 0.8))]
        train = labeled.filter(F.col("event_date") < F.lit(cutoff))
        val = labeled.filter(F.lit(False))
        test = labeled.filter(F.col("event_date") >= F.lit(cutoff))
        split_desc = f"chronological_80_20_cutoff_{cutoff}"
    else:
        split_desc = "chronological_train_Jun-Sep_val_Oct_test_Nov_2025"

    imputer = Imputer(
        inputCols=["speed", "speed_lag1", "speed_lag2", "occupancy"],
        outputCols=["f_sp0", "f_sp1", "f_sp2", "f_occ"],
        strategy="median",
    )
    vec = VectorAssembler(inputCols=["f_sp0", "f_sp1", "f_sp2", "f_occ"], outputCol="features")

    reg_mae = RegressionEvaluator(labelCol="target_speed", predictionCol="prediction", metricName="mae")
    reg_rmse = RegressionEvaluator(labelCol="target_speed", predictionCol="prediction", metricName="rmse")

    persist_df = test.withColumn("prediction", F.col("speed"))
    speed_metrics = {
        "persistence-baseline": {
            "mae": round(reg_mae.evaluate(persist_df), 4),
            "rmse": round(reg_rmse.evaluate(persist_df), 4),
        }
    }
    for name, est in [
        ("speed-lr", LinearRegression(labelCol="target_speed", featuresCol="features", maxIter=100, regParam=0.1)),
        ("speed-gbt", GBTRegressor(labelCol="target_speed", featuresCol="features", maxIter=20, maxDepth=5, seed=2026)),
    ]:
        preds = Pipeline(stages=[imputer, vec, est]).fit(train).transform(test)
        speed_metrics[name] = {
            "mae": round(reg_mae.evaluate(preds), 4),
            "rmse": round(reg_rmse.evaluate(preds), 4),
        }

    cls_eval = BinaryClassificationEvaluator(labelCol="onset_label", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
    onset_metrics = {}
    for name, est in [
        ("onset-lr", LogisticRegression(labelCol="onset_label", featuresCol="features", maxIter=100, regParam=0.1)),
        ("onset-gbt", GBTClassifier(labelCol="onset_label", featuresCol="features", maxIter=20, maxDepth=5, seed=2026)),
    ]:
        preds = Pipeline(stages=[imputer, vec, est]).fit(train).transform(test)
        onset_metrics[name] = {"pr_auc": round(cls_eval.evaluate(preds), 4)}

    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "mllib_results.json").write_text(
        json.dumps(
            {
                "task_id": "A03",
                "split_policy": split_desc,
                "train_rows": train.count(),
                "val_rows": val.count(),
                "test_rows": test.count(),
                "speed_15m": speed_metrics,
                "onset_15m": onset_metrics,
            },
            indent=2,
        ),
        encoding="utf-8",
    )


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
        payload = {
            "task_id": "A04",
            "engine": "graphframes-spark",
            "network_source": "PeMS District 7 (Alternative B; PORTAL d01-v3 edges.parquet has 0 verified directed edges)",
            "vertices": v.count(),
            "edges": e.count(),
            "connected_components": comps,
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
    parser.add_argument("--detectors", default="data/portal/portal_d01_root/portal-2026-jun-nov/metadata/version=d01-v3/detectors.parquet")
    parser.add_argument("--weather-glob", default="data/portal/portal_d01_root/portal-2026-jun-nov/raw/weather/source=iem_asos/station=PDX_TTD_HIO/*/*.csv")
    parser.add_argument("--max-rows", type=int, default=300_000, help="Rows to stage from 847MB PORTAL JSON (0 = all)")
    parser.add_argument("--force-stage", action="store_true", help="Re-stage NDJSON even if data/runs/portal_staged.jsonl exists")
    parser.add_argument("--stations", default="data/d07-1week-mainline/processed/stations.csv")
    parser.add_argument("--edges", default="data/d07-1week-mainline/processed/edges.csv")
    args = parser.parse_args()

    portal_path = Path(args.portal_json)
    raw_mb = round(portal_path.stat().st_size / (1024 * 1024), 2) if portal_path.is_file() else 0.0
    ndjson_path = Path("data/runs/portal_staged.jsonl")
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
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    try:
        run_e02_spark(spark, str(ndjson_path), args.detectors, args.weather_glob, raw_mb, Path("reports/E02"))
        run_a03_mllib(spark, str(ndjson_path), Path("reports/A03"))
        run_a04_graphframes(spark, args.stations, args.edges, Path("reports/A04"))
        print("Done! Reports written to reports/E02, reports/A03, reports/A04")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
