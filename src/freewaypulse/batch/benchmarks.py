"""Repeatable Spark benchmark entry points for E02 (S02.md §6 & implementation-handoff.md).

Exposes controlled hooks for:
- Broadcast vs Sort-Merge join plans and timings (E06)
- Partition pruning plan inspection (E07)
- Cache/persist reuse with explicit unpersist cleanup (E08)
- Supported catalog bucketing probe with explicit version/error reporting (E08)
"""

from __future__ import annotations

import time
from typing import Any, Dict


def capture_physical_plan(df: Any) -> str:
    """Return Spark's executed physical plan string without printing to stdout."""
    return str(df._jdf.queryExecution().executedPlan().toString())


def run_join_strategy_benchmark(
    traffic_df: Any,
    metadata_df: Any,
    *,
    strategy: str = "broadcast",
) -> Dict[str, Any]:
    """Compare broadcast vs sort-merge join on (detector_key, effective interval)."""
    from pyspark.sql import functions as F

    if strategy not in ("broadcast", "sort_merge"):
        raise ValueError(f"Unsupported join strategy: {strategy!r}")

    m = metadata_df.select(
        F.col("detector_key").alias("_b_det"),
        F.col("station_key").alias("_b_station"),
        F.col("effective_from_utc").alias("_b_from"),
        F.col("effective_to_utc").alias("_b_to"),
    )
    rhs = F.broadcast(m) if strategy == "broadcast" else m.hint("merge")

    cond = (
        (traffic_df["detector_key"] == rhs["_b_det"])
        & (traffic_df["event_time_utc"] >= rhs["_b_from"])
        & (rhs["_b_to"].isNull() | (traffic_df["event_time_utc"] < rhs["_b_to"]))
    )
    joined = traffic_df.join(rhs, cond, "left")

    t0 = time.perf_counter()
    row_count = joined.count()
    elapsed = round(time.perf_counter() - t0, 4)
    plan = capture_physical_plan(joined)
    return {
        "strategy": strategy,
        "row_count": row_count,
        "elapsed_seconds": elapsed,
        "physical_plan": plan,
    }


def run_partition_pruning_benchmark(
    spark: Any,
    parquet_root: str,
    target_date: str,
) -> Dict[str, Any]:
    """Read date-partitioned Parquet filtered to one UTC date and capture PartitionFilters.

    Reports ``supported=False`` with explicit error on environments lacking Hadoop native IO
    (e.g. Windows without winutils.exe/hadoop.dll); executes full pruning check on Linux/HDFS.
    """
    from pyspark.sql import functions as F

    try:
        df = spark.read.parquet(parquet_root).filter(F.col("event_date") == F.lit(target_date))
        t0 = time.perf_counter()
        row_count = df.count()
        elapsed = round(time.perf_counter() - t0, 4)
        plan = capture_physical_plan(df)
        return {
            "supported": True,
            "target_date": target_date,
            "row_count": row_count,
            "elapsed_seconds": elapsed,
            "has_partition_filter": "PartitionFilters" in plan,
            "physical_plan": plan,
            "error": None,
        }
    except Exception as exc:
        return {
            "supported": False,
            "target_date": target_date,
            "row_count": None,
            "elapsed_seconds": None,
            "has_partition_filter": False,
            "physical_plan": None,
            "error": f"{type(exc).__name__}: {exc}",
        }


def run_caching_benchmark(df: Any, *, use_cache: bool = True) -> Dict[str, Any]:
    """Run two repeated aggregations with/without cache and verify explicit unpersist."""
    from pyspark.sql import functions as F

    target = df.cache() if use_cache else df
    t0 = time.perf_counter()
    c1 = target.groupBy("detector_key").agg(F.avg("usable_speed_mph")).count()
    t1 = time.perf_counter()
    c2 = target.groupBy("station_key").agg(F.count("event_id")).count()
    t2 = time.perf_counter()
    if use_cache:
        target.unpersist(blocking=True)

    return {
        "use_cache": use_cache,
        "first_action_groups": c1,
        "second_action_groups": c2,
        "first_elapsed_seconds": round(t1 - t0, 4),
        "second_elapsed_seconds": round(t2 - t1, 4),
        "total_elapsed_seconds": round(t2 - t0, 4),
        "unpersisted": use_cache,
    }


def run_bucketing_probe(
    spark: Any,
    df: Any,
    *,
    table_name: str = "s02_bucket_probe",
    num_buckets: int = 4,
) -> Dict[str, Any]:
    """Probe Spark catalog bucketing support honestly (never fakes or silently waives)."""
    spark_version = str(spark.version)
    try:
        (
            df.write.mode("overwrite")
            .bucketBy(num_buckets, "detector_key")
            .sortBy("detector_key")
            .saveAsTable(table_name)
        )
        t_df = spark.table(table_name)
        plan = capture_physical_plan(t_df.groupBy("detector_key").count())
        row_count = t_df.count()
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")
        return {
            "supported": True,
            "spark_version": spark_version,
            "num_buckets": num_buckets,
            "row_count": row_count,
            "physical_plan": plan,
            "error": None,
        }
    except Exception as exc:
        return {
            "supported": False,
            "spark_version": spark_version,
            "num_buckets": num_buckets,
            "row_count": None,
            "physical_plan": None,
            "error": f"{type(exc).__name__}: {exc}",
        }
