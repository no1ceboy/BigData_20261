"""S02: Historical Spark batch aggregates, tombstones, discrepancy audit and advanced Spark ops.

Implements:
- Station-level ``traffic_windows`` and ``quality_windows`` conforming to P01 ``storage/schema.py``
- Tombstone generation for removed keys (so superseded aggregates never survive)
- Correction discrepancy table comparing prior/provisional vs batch-recomputed results
- Exact-grid lag & trailing window statistics obeying issuance-time availability cutoffs
- Fixed-category daily quality pivot & unpivot round-trip (``usable, missing, invalid, conflict``)
- Completeness-weighted diagnostic mean (custom mergeable partial-sum + native Spark SQL baseline),
  explicitly separated from the equal-detector serving mean
- Speed classification native expression (production default) vs Python UDF baseline for E08
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional, Tuple

POLICY_VERSION = "quality-v1"
WINDOW_SECONDS = 300
DEFAULT_MINIMUM_COVERAGE = 0.5
DAILY_QUALITY_CATEGORIES = ("usable", "missing", "invalid", "conflict")


def _speed_state_py(speed: Optional[float]) -> str:
    if speed is None:
        return "UNKNOWN"
    if speed < 20.0:
        return "SEVERE"
    if speed < 40.0:
        return "CONGESTED"
    if speed < 55.0:
        return "MODERATE"
    if speed <= 120.0:
        return "FREE"
    return "UNKNOWN"


def classify_speed_native_spark(
    df: Any,
    *,
    speed_col: str = "mean_speed_mph",
    output_col: str = "traffic_state",
) -> Any:
    """Production default: native Spark SQL traffic state classification."""
    from pyspark.sql import functions as F

    c = F.col(speed_col)
    expr = (
        F.when(c.isNull(), F.lit("UNKNOWN"))
        .when(c < F.lit(20.0), F.lit("SEVERE"))
        .when(c < F.lit(40.0), F.lit("CONGESTED"))
        .when(c < F.lit(55.0), F.lit("MODERATE"))
        .when(c <= F.lit(120.0), F.lit("FREE"))
        .otherwise(F.lit("UNKNOWN"))
    )
    return df.withColumn(output_col, expr)


def classify_speed_udf_spark(
    df: Any,
    *,
    speed_col: str = "mean_speed_mph",
    output_col: str = "traffic_state",
) -> Any:
    """E08 comparison baseline: Python UDF traffic state classification."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    state_udf = F.udf(_speed_state_py, StringType())
    return df.withColumn(output_col, state_udf(F.col(speed_col).cast("double")))


def compute_traffic_and_quality_windows_spark(
    silver_df: Any,
    metadata_df: Any,
    *,
    dataset_id: str,
    run_id: str,
    revision: int,
    layer: str = "batch",
    updated_at_utc: Optional[datetime] = None,
    policy_version: str = POLICY_VERSION,
    minimum_coverage: float = DEFAULT_MINIMUM_COVERAGE,
) -> Tuple[Any, Any]:
    """Compute P01-compatible station-level ``traffic_windows`` and ``quality_windows``.

    Rules (docs/data-contract.md & docs/analytics-design.md):
    - Deduplicate exact revisions, then aggregate distinct logical events per (station_key, event_time_utc).
    - Equal-detector mean speed & occupancy over ``trusted_analytics_eligible == True`` rows only.
    - Expected detector count N comes from effective-dated accepted metadata membership
      (classification_status != 'uncertain' and station_key is not null).
    - Coverage = usable_speed_count / N (null if N is unknown or 0).
    - Station traffic_state is published only when coverage >= minimum_coverage; otherwise UNKNOWN.
    - No volume totals.
    """
    from pyspark.sql import functions as F

    now_utc = (updated_at_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)

    # Collapse per logical event_id (in case unresolved conflicts have 2 revisions for same event_id)
    dedup_rev = silver_df.dropDuplicates(["revision_id"]).filter(F.col("station_key").isNotNull())

    logical_events = dedup_rev.groupBy("station_key", "event_time_utc", "detector_key", "event_id").agg(
        F.max(F.when(F.col("trusted_analytics_eligible"), F.col("usable_speed_mph"))).alias("trusted_speed"),
        F.max(F.when(F.col("trusted_analytics_eligible"), F.col("usable_occupancy_pct"))).alias("trusted_occ"),
        F.max(F.array_contains(F.col("quality_flags"), "invalid_occupancy").cast("int")).alias("has_invalid_occ"),
        F.max(F.array_contains(F.col("quality_flags"), "suspicious_speed_high").cast("int")).alias("has_suspicious_speed"),
        F.max(F.array_contains(F.col("quality_flags"), "incomplete_readings").cast("int")).alias("has_incomplete"),
        F.max(F.when(~F.col("trusted_analytics_eligible"), F.lit(1)).otherwise(F.lit(0))).alias("is_unresolved_conflict"),
    )

    # Expected active detectors per (station_key, window_start_utc) from effective-dated metadata
    distinct_ticks = logical_events.select("station_key", "event_time_utc").distinct()
    accepted_meta = F.broadcast(
        metadata_df.filter(
            F.col("station_key").isNotNull() & (F.col("classification_status") != F.lit("uncertain"))
        ).select(
            F.col("station_key").alias("_m_station"),
            F.col("detector_key").alias("_m_det"),
            F.col("effective_from_utc").alias("_m_from"),
            F.col("effective_to_utc").alias("_m_to"),
        )
    )
    expected_counts = (
        distinct_ticks.join(
            accepted_meta,
            (distinct_ticks["station_key"] == accepted_meta["_m_station"])
            & (distinct_ticks["event_time_utc"] >= accepted_meta["_m_from"])
            & (accepted_meta["_m_to"].isNull() | (distinct_ticks["event_time_utc"] < accepted_meta["_m_to"])),
            "left",
        )
        .groupBy("station_key", "event_time_utc")
        .agg(
            F.when(F.countDistinct("_m_det") > 0, F.countDistinct("_m_det").cast("long"))
            .otherwise(F.lit(None).cast("long"))
            .alias("expected_count")
        )
    )

    agg = (
        logical_events.groupBy("station_key", "event_time_utc")
        .agg(
            F.avg("trusted_speed").cast("double").alias("mean_speed_mph"),
            F.avg("trusted_occ").cast("double").alias("mean_occupancy_pct"),
            F.countDistinct("detector_key").cast("long").alias("received_detector_count"),
            F.count("trusted_speed").cast("long").alias("usable_speed_count"),
            F.count("event_id").cast("long").alias("received_record_count"),
            F.sum("has_invalid_occ").cast("long").alias("invalid_occupancy_count"),
            F.sum("has_suspicious_speed").cast("long").alias("suspicious_speed_count"),
            F.sum("has_incomplete").cast("long").alias("incomplete_readings_count"),
            F.sum("is_unresolved_conflict").cast("long").alias("conflicting_event_count"),
        )
        .join(expected_counts, on=["station_key", "event_time_utc"], how="left")
    )

    window_end = (F.unix_timestamp("event_time_utc") + F.lit(WINDOW_SECONDS)).cast("timestamp")
    start_iso = F.date_format(F.col("event_time_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    doc_id = F.concat_ws(
        "|",
        F.lit(dataset_id),
        F.col("station_key"),
        start_iso,
        F.lit(str(WINDOW_SECONDS)),
        F.lit(policy_version),
    )

    coverage_col = F.when(
        F.col("expected_count").isNotNull() & (F.col("expected_count") > F.lit(0)),
        (F.col("usable_speed_count").cast("double") / F.col("expected_count").cast("double")),
    ).otherwise(F.lit(None).cast("double"))

    base = (
        agg.withColumn("_id", doc_id)
        .withColumn("dataset_id", F.lit(dataset_id))
        .withColumn("entity_key", F.col("station_key"))
        .withColumn("window_start_utc", F.col("event_time_utc"))
        .withColumn("window_end_utc", window_end)
        .withColumn("window_seconds", F.lit(WINDOW_SECONDS).cast("long"))
        .withColumn("policy_version", F.lit(policy_version))
        .withColumn("layer", F.lit(layer))
        .withColumn("revision", F.lit(int(revision)).cast("long"))
        .withColumn("run_id", F.lit(run_id))
        .withColumn("updated_at_utc", F.lit(now_utc).cast("timestamp"))
        .withColumn("tombstone", F.lit(False))
        .withColumn("coverage", coverage_col)
    )

    with_raw_state = classify_speed_native_spark(base, speed_col="mean_speed_mph", output_col="_raw_state")
    eligible_state = F.when(
        F.col("mean_speed_mph").isNotNull()
        & F.col("coverage").isNotNull()
        & (F.col("coverage") >= F.lit(float(minimum_coverage))),
        F.col("_raw_state"),
    ).otherwise(F.lit("UNKNOWN"))

    traffic_windows_df = with_raw_state.select(
        "_id",
        "dataset_id",
        "entity_key",
        "window_start_utc",
        "window_end_utc",
        "window_seconds",
        "policy_version",
        "layer",
        "revision",
        "run_id",
        "updated_at_utc",
        "tombstone",
        "mean_speed_mph",
        "mean_occupancy_pct",
        F.col("expected_count").alias("expected_detector_count"),
        "received_detector_count",
        "usable_speed_count",
        "coverage",
        eligible_state.alias("traffic_state"),
        F.lit(None).cast("boolean").alias("persistent_congestion"),
    )

    missing_record_col = F.when(
        F.col("expected_count").isNotNull(),
        F.greatest(F.lit(0).cast("long"), F.col("expected_count") - F.col("received_record_count")),
    ).otherwise(F.lit(None).cast("long"))

    quality_windows_df = base.select(
        "_id",
        "dataset_id",
        "entity_key",
        "window_start_utc",
        "window_end_utc",
        "window_seconds",
        "policy_version",
        "layer",
        "revision",
        "run_id",
        "updated_at_utc",
        "tombstone",
        F.col("expected_count").alias("expected_record_count"),
        "received_record_count",
        "usable_speed_count",
        missing_record_col.alias("missing_record_count"),
        "invalid_occupancy_count",
        "suspicious_speed_count",
        "incomplete_readings_count",
        "conflicting_event_count",
        "coverage",
    )

    return traffic_windows_df, quality_windows_df


def generate_tombstones_spark(
    current_df: Any,
    previous_df: Any,
    *,
    collection: str,
    dataset_id: str,
    run_id: str,
    revision: int,
    layer: str = "batch",
    updated_at_utc: Optional[datetime] = None,
    policy_version: str = POLICY_VERSION,
) -> Any:
    """Emit P01-valid tombstone rows for keys present in ``previous_df`` but absent in ``current_df``."""
    from pyspark.sql import functions as F

    now_utc = (updated_at_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    removed = previous_df.filter(~F.coalesce(F.col("tombstone"), F.lit(False))).join(
        current_df.select("_id").distinct(), on="_id", how="left_anti"
    )

    common = (
        removed.select("_id", "entity_key", "window_start_utc", "window_end_utc", "window_seconds")
        .withColumn("dataset_id", F.lit(dataset_id))
        .withColumn("policy_version", F.lit(policy_version))
        .withColumn("layer", F.lit(layer))
        .withColumn("revision", F.lit(int(revision)).cast("long"))
        .withColumn("run_id", F.lit(run_id))
        .withColumn("updated_at_utc", F.lit(now_utc).cast("timestamp"))
        .withColumn("tombstone", F.lit(True))
    )

    if collection == "traffic_windows":
        return common.select(
            "_id",
            "dataset_id",
            "entity_key",
            "window_start_utc",
            "window_end_utc",
            "window_seconds",
            "policy_version",
            "layer",
            "revision",
            "run_id",
            "updated_at_utc",
            "tombstone",
            F.lit(None).cast("double").alias("mean_speed_mph"),
            F.lit(None).cast("double").alias("mean_occupancy_pct"),
            F.lit(None).cast("long").alias("expected_detector_count"),
            F.lit(0).cast("long").alias("received_detector_count"),
            F.lit(0).cast("long").alias("usable_speed_count"),
            F.lit(None).cast("double").alias("coverage"),
            F.lit("UNKNOWN").alias("traffic_state"),
            F.lit(None).cast("boolean").alias("persistent_congestion"),
        )
    if collection == "quality_windows":
        return common.select(
            "_id",
            "dataset_id",
            "entity_key",
            "window_start_utc",
            "window_end_utc",
            "window_seconds",
            "policy_version",
            "layer",
            "revision",
            "run_id",
            "updated_at_utc",
            "tombstone",
            F.lit(None).cast("long").alias("expected_record_count"),
            F.lit(0).cast("long").alias("received_record_count"),
            F.lit(0).cast("long").alias("usable_speed_count"),
            F.lit(None).cast("long").alias("missing_record_count"),
            F.lit(0).cast("long").alias("invalid_occupancy_count"),
            F.lit(0).cast("long").alias("suspicious_speed_count"),
            F.lit(0).cast("long").alias("incomplete_readings_count"),
            F.lit(0).cast("long").alias("conflicting_event_count"),
            F.lit(None).cast("double").alias("coverage"),
        )
    raise ValueError(f"Unsupported collection for tombstones: {collection!r}")


def compute_correction_discrepancy_spark(before_df: Any, after_df: Any) -> Any:
    """Compare prior/provisional ``traffic_windows`` against batch-recomputed ``traffic_windows``."""
    from pyspark.sql import functions as F

    b = before_df.select(
        F.col("_id").alias("_id"),
        F.col("entity_key").alias("b_entity_key"),
        F.col("window_start_utc").alias("b_window_start_utc"),
        F.col("mean_speed_mph").alias("before_mean_speed_mph"),
        F.col("traffic_state").alias("before_traffic_state"),
        F.col("coverage").alias("before_coverage"),
        F.col("usable_speed_count").alias("before_usable_speed_count"),
        F.col("tombstone").alias("before_tombstone"),
    )
    a = after_df.select(
        F.col("_id").alias("_id"),
        F.col("entity_key").alias("a_entity_key"),
        F.col("window_start_utc").alias("a_window_start_utc"),
        F.col("mean_speed_mph").alias("after_mean_speed_mph"),
        F.col("traffic_state").alias("after_traffic_state"),
        F.col("coverage").alias("after_coverage"),
        F.col("usable_speed_count").alias("after_usable_speed_count"),
        F.col("tombstone").alias("after_tombstone"),
    )
    joined = b.join(a, on="_id", how="full_outer")

    changed = (
        ~F.col("before_mean_speed_mph").eqNullSafe(F.col("after_mean_speed_mph"))
        | ~F.col("before_traffic_state").eqNullSafe(F.col("after_traffic_state"))
        | ~F.col("before_coverage").eqNullSafe(F.col("after_coverage"))
        | ~F.col("before_usable_speed_count").eqNullSafe(F.col("after_usable_speed_count"))
    )
    disc_type = (
        F.when(F.col("a_entity_key").isNull() | F.coalesce(F.col("after_tombstone"), F.lit(False)), F.lit("tombstoned"))
        .when(F.col("b_entity_key").isNull(), F.lit("added"))
        .when(changed, F.lit("updated"))
        .otherwise(F.lit("unchanged"))
    )
    return joined.select(
        "_id",
        F.coalesce("a_entity_key", "b_entity_key").alias("entity_key"),
        F.coalesce("a_window_start_utc", "b_window_start_utc").alias("window_start_utc"),
        disc_type.alias("discrepancy_type"),
        "before_mean_speed_mph",
        "after_mean_speed_mph",
        "before_traffic_state",
        "after_traffic_state",
        "before_coverage",
        "after_coverage",
        "before_usable_speed_count",
        "after_usable_speed_count",
    )


def compute_exact_grid_lags_and_windows_spark(
    silver_df: Any,
    issuance_df: Any,
) -> Any:
    """Compute exact-grid lags and trailing window features strictly as-of issuance_time_utc.

    Follows docs/ml-feature-contract.md:
    - Nominal anchor slot A = issuance_time_utc - 10 minutes (interval [I-10, I-5), available at I).
    - Only rows satisfying trusted_analytics_eligible=True, interval_end_utc <= issuance,
      available_at_utc <= issuance, and (if present) replay_available_at_utc <= issuance
      and (if present) resolution_decided_at_utc <= issuance may contribute.
    - Historical corrections with later decision timestamps NEVER backfill past issuances.
    - Missing slots remain in coverage denominators; population std requires >=2 usable values.
    """
    from pyspark.sql import functions as F

    s_cols = set(silver_df.columns)
    s = silver_df.filter(F.col("trusted_analytics_eligible") & F.col("usable_speed_mph").isNotNull())
    if "replay_available_at_utc" not in s_cols:
        s = s.withColumn("replay_available_at_utc", F.col("available_at_utc"))
    if "resolution_decided_at_utc" not in s_cols:
        s = s.withColumn("resolution_decided_at_utc", F.lit(None).cast("timestamp"))

    s_sel = s.select(
        F.col("detector_key").alias("_s_det"),
        F.col("event_time_utc").alias("_s_start"),
        F.col("interval_end_utc").alias("_s_end"),
        F.col("available_at_utc").alias("_s_avail"),
        F.col("replay_available_at_utc").alias("_s_replay"),
        F.col("resolution_decided_at_utc").alias("_s_dec"),
        F.col("usable_speed_mph").alias("_s_speed"),
        F.col("usable_occupancy_pct").alias("_s_occ"),
    )

    iss = issuance_df.select("detector_key", "issuance_time_utc").withColumn(
        "_anchor_sec", F.unix_timestamp("issuance_time_utc") - F.lit(600)
    )

    # Trailing 60-minute exact grid window: [A - 55min, A] = 12 five-minute slots
    join_cond = (
        (iss["detector_key"] == s_sel["_s_det"])
        & (s_sel["_s_end"] <= iss["issuance_time_utc"])
        & (s_sel["_s_avail"] <= iss["issuance_time_utc"])
        & (s_sel["_s_replay"] <= iss["issuance_time_utc"])
        & (s_sel["_s_dec"].isNull() | (s_sel["_s_dec"] <= iss["issuance_time_utc"]))
        & (F.unix_timestamp(s_sel["_s_start"]) >= iss["_anchor_sec"] - F.lit(3300))
        & (F.unix_timestamp(s_sel["_s_start"]) <= iss["_anchor_sec"])
    )

    joined = iss.join(s_sel, join_cond, "left").withColumn(
        "_lag_sec", iss["_anchor_sec"] - F.unix_timestamp(F.col("_s_start"))
    )

    in_15 = (F.col("_lag_sec") >= 0) & (F.col("_lag_sec") <= 600)
    in_30 = (F.col("_lag_sec") >= 0) & (F.col("_lag_sec") <= 1500)
    in_60 = (F.col("_lag_sec") >= 0) & (F.col("_lag_sec") <= 3300)

    agg = joined.groupBy("detector_key", "issuance_time_utc").agg(
        F.max(F.when(F.col("_lag_sec") == 0, F.col("_s_speed"))).alias("speed_now"),
        F.max(F.when(F.col("_lag_sec") == 300, F.col("_s_speed"))).alias("speed_lag5"),
        F.max(F.when(F.col("_lag_sec") == 600, F.col("_s_speed"))).alias("speed_lag10"),
        F.max(F.when(F.col("_lag_sec") == 900, F.col("_s_speed"))).alias("speed_lag15"),
        F.avg(F.when(in_15, F.col("_s_speed"))).alias("speed_mean_15"),
        F.avg(F.when(in_30, F.col("_s_speed"))).alias("speed_mean_30"),
        F.avg(F.when(in_60, F.col("_s_speed"))).alias("speed_mean_60"),
        F.when(F.count(F.when(in_15, F.col("_s_speed"))) >= 2, F.stddev_pop(F.when(in_15, F.col("_s_speed")))).alias("speed_std_15"),
        F.when(F.count(F.when(in_30, F.col("_s_speed"))) >= 2, F.stddev_pop(F.when(in_30, F.col("_s_speed")))).alias("speed_std_30"),
        (F.count(F.when(in_15, F.col("_s_speed"))).cast("double") / F.lit(3.0)).alias("coverage_15"),
        (F.count(F.when(in_30, F.col("_s_speed"))).cast("double") / F.lit(6.0)).alias("coverage_30"),
        (F.count(F.when(in_60, F.col("_s_speed"))).cast("double") / F.lit(12.0)).alias("coverage_60"),
        F.max(F.when(F.col("_lag_sec") == 0, F.col("_s_occ"))).alias("occupancy_now"),
        F.avg(F.when(in_15, F.col("_s_occ"))).alias("occupancy_mean_15"),
        F.count(F.when(in_15, F.col("_s_occ"))).cast("int").alias("occupancy_count_15"),
    )

    return (
        agg.withColumn(
            "speed_delta5",
            F.when(
                F.col("speed_now").isNotNull() & F.col("speed_lag5").isNotNull(),
                F.col("speed_now") - F.col("speed_lag5"),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "speed_delta15",
            F.when(
                F.col("speed_now").isNotNull() & F.col("speed_lag15").isNotNull(),
                F.col("speed_now") - F.col("speed_lag15"),
            ).otherwise(F.lit(None).cast("double")),
        )
    )


def pivot_and_unpivot_daily_quality_spark(grid_status_df: Any) -> Tuple[Any, Any]:
    """Fixed-category pivot (usable, missing, invalid, conflict) and unpivot round-trip.

    ``grid_status_df`` has columns ``(detector_key, event_date_utc, category)``.
    Returns ``(pivoted_df, unpivoted_df)`` with zero categories explicitly preserved.
    """
    from pyspark.sql import functions as F

    pivoted = (
        grid_status_df.groupBy("detector_key", "event_date_utc")
        .pivot("category", list(DAILY_QUALITY_CATEGORIES))
        .count()
        .na.fill(0, subset=list(DAILY_QUALITY_CATEGORIES))
    )

    unpivoted = pivoted.select(
        "detector_key",
        "event_date_utc",
        F.expr(
            "stack(4, 'usable', usable, 'missing', missing, 'invalid', invalid, 'conflict', conflict) "
            "as (category, slot_count)"
        ),
    )
    return pivoted, unpivoted


def compute_completeness_weighted_native_spark(silver_df: Any, *, group_cols: Tuple[str, ...] = ("station_key", "event_time_utc")) -> Any:
    """Native Spark SQL baseline for completeness-weighted diagnostic mean.

    Formula (docs/implementation-handoff.md):
        w_i = min(1, max(0, countreadings_i / expected_readings_i))
        weighted_mean = sum(w_i * s_i) / sum(w_i)  (null if sum(w_i) == 0)
    Rows with null usable_speed_mph, null/<=0 expected_readings, or null/<0 countreadings
    are excluded and counted in ``excluded_count``. Never replaces serving equal-detector mean.
    """
    from pyspark.sql import functions as F

    eligible = (
        F.col("trusted_analytics_eligible")
        & F.col("usable_speed_mph").isNotNull()
        & F.col("expected_readings").isNotNull()
        & (F.col("expected_readings") > F.lit(0))
        & F.col("countreadings").isNotNull()
        & (F.col("countreadings") >= F.lit(0))
    )
    weight = F.when(
        eligible,
        F.least(F.lit(1.0), F.greatest(F.lit(0.0), F.col("countreadings").cast("double") / F.col("expected_readings").cast("double"))),
    )
    ws = F.when(eligible, weight * F.col("usable_speed_mph"))

    return (
        silver_df.groupBy(*group_cols)
        .agg(
            F.sum(ws).alias("_sum_ws"),
            F.sum(weight).alias("_sum_w"),
            F.sum(eligible.cast("long")).alias("included_count"),
            F.sum((~eligible).cast("long")).alias("excluded_count"),
        )
        .withColumn(
            "diagnostic_weighted_speed_mph",
            F.when(F.col("_sum_w") > F.lit(0.0), F.col("_sum_ws") / F.col("_sum_w")).otherwise(F.lit(None).cast("double")),
        )
        .drop("_sum_ws", "_sum_w")
    )


def compute_completeness_weighted_custom_spark(silver_df: Any, *, group_cols: Tuple[str, ...] = ("station_key", "event_time_utc")) -> Any:
    """Custom mergeable partial-sum aggregation for completeness-weighted diagnostic mean.

    Uses RDD ``combineByKey`` with associative/commutative mergeable state
    ``(sum_ws, sum_w, included_count, excluded_count)`` for E08 comparison against native SQL.
    """
    from pyspark.sql.types import DoubleType, LongType, StructField, StructType

    spark = silver_df.sparkSession
    key_fields = [silver_df.schema[c] for c in group_cols]

    def _to_kv(row):
        key = tuple(row[c] for c in group_cols)
        trusted = bool(row["trusted_analytics_eligible"])
        speed = row["usable_speed_mph"]
        exp = row["expected_readings"]
        cnt = row["countreadings"]
        if trusted and speed is not None and exp is not None and exp > 0 and cnt is not None and cnt >= 0:
            w = min(1.0, max(0.0, float(cnt) / float(exp)))
            return (key, (w * float(speed), w, 1, 0))
        return (key, (0.0, 0.0, 0, 1))

    def _merge_val(acc, v):
        return (acc[0] + v[0], acc[1] + v[1], acc[2] + v[2], acc[3] + v[3])

    def _merge_comb(a, b):
        return (a[0] + b[0], a[1] + b[1], a[2] + b[2], a[3] + b[3])

    def _finalize(kv):
        key, (sum_ws, sum_w, inc, exc) = kv
        mean = (sum_ws / sum_w) if sum_w > 0.0 else None
        return (*key, int(inc), int(exc), mean)

    rdd = (
        silver_df.select(*group_cols, "trusted_analytics_eligible", "usable_speed_mph", "expected_readings", "countreadings")
        .rdd.map(_to_kv)
        .combineByKey(lambda v: v, _merge_val, _merge_comb)
        .map(_finalize)
    )
    out_schema = StructType(
        key_fields
        + [
            StructField("included_count", LongType(), False),
            StructField("excluded_count", LongType(), False),
            StructField("diagnostic_weighted_speed_mph", DoubleType(), True),
        ]
    )
    return spark.createDataFrame(rdd, schema=out_schema)
