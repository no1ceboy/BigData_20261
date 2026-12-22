"""Shared causal as-of weather normalization and Spark join (S02 / S03 / A02).

Follows docs/weather-contract.md and docs/ml-feature-contract.md:
- Normalizes IEM ASOS units (tmpf->C, sknt->m/s, vsby->m, p01i->mm with 0.0001 trace sentinel)
- Joins issuance rows to effective-dated traffic-weather mapping (broadcast)
- Left-joins weather strictly obeying observed_at <= issuance, available_at <= issuance,
  arrival_at <= issuance, and decision_at <= issuance (for resolved conflicts)
- Selects greatest observed_at_utc per (detector_key, issuance_time_utc)
- Marks weather_missing / weather_stale (>120 min); nulls stale numeric features
- Preserves all traffic rows in traffic-only fallback when weather/mapping is absent
"""

from __future__ import annotations

from typing import Any, Optional

MAX_WEATHER_AGE_SECONDS = 7200  # 120 minutes per docs/weather-contract.md
TRACE_SENTINEL_INCHES = 0.0001


def normalize_weather_units_spark(raw_weather_df: Any) -> Any:
    """Normalize raw IEM ASOS string/numeric fields into canonical SI units in Spark."""
    from pyspark.sql import functions as F

    def _clean_double(col_name: str):
        c = F.trim(F.col(col_name).cast("string"))
        return F.when(
            c.isNull() | (c == "") | (F.upper(c) == "M") | (F.lower(c) == "null"),
            F.lit(None).cast("double"),
        ).otherwise(c.cast("double"))

    tmpf = _clean_double("tmpf")
    sknt = _clean_double("sknt")
    vsby = _clean_double("vsby")
    p01i = _clean_double("p01i")

    temp_c_raw = (tmpf - F.lit(32.0)) * F.lit(5.0 / 9.0)
    temp_c = F.when(
        temp_c_raw.isNotNull() & (temp_c_raw >= F.lit(-90.0)) & (temp_c_raw <= F.lit(60.0)),
        temp_c_raw,
    ).otherwise(F.lit(None).cast("double"))

    wind_raw = sknt * F.lit(0.5144444444)
    wind_mps = F.when(
        wind_raw.isNotNull() & (wind_raw >= F.lit(0.0)) & (wind_raw <= F.lit(100.0)),
        wind_raw,
    ).otherwise(F.lit(None).cast("double"))

    vis_raw = vsby * F.lit(1609.344)
    vis_m = F.when(
        vis_raw.isNotNull() & (vis_raw >= F.lit(0.0)) & (vis_raw <= F.lit(100000.0)),
        vis_raw,
    ).otherwise(F.lit(None).cast("double"))

    is_trace = p01i.isNotNull() & (F.abs(p01i - F.lit(TRACE_SENTINEL_INCHES)) < F.lit(1e-9))
    precip_mm = F.when(
        is_trace | p01i.isNull() | (p01i < F.lit(0.0)),
        F.lit(None).cast("double"),
    ).otherwise(p01i * F.lit(25.4))

    wxcodes_clean = F.trim(F.col("wxcodes").cast("string")) if "wxcodes" in raw_weather_df.columns else F.lit(None).cast("string")
    cond_missing = wxcodes_clean.isNull() | (wxcodes_clean == "") | (F.upper(wxcodes_clean) == "M")
    cond_codes = F.when(cond_missing, F.lit(None).cast("array<string>")).otherwise(
        F.split(wxcodes_clean, r"\s+")
    )

    return (
        raw_weather_df.withColumn("temperature_c", temp_c)
        .withColumn("wind_mps", wind_mps)
        .withColumn("visibility_m", vis_m)
        .withColumn("precipitation_report_mm", precip_mm)
        .withColumn("precipitation_trace", F.when(p01i.isNull(), F.lit(None).cast("boolean")).otherwise(is_trace))
        .withColumn("condition_codes", cond_codes)
        .withColumn("conditions_missing", cond_missing)
    )


def join_weather_as_of_spark(
    issuance_df: Any,
    weather_df: Optional[Any] = None,
    mapping_df: Optional[Any] = None,
    *,
    max_age_seconds: int = MAX_WEATHER_AGE_SECONDS,
) -> Any:
    """Causal as-of weather join shared by S02, S03, and A02.

    ``issuance_df`` must contain ``detector_key`` and ``issuance_time_utc`` (TimestampType UTC).
    When ``weather_df`` or ``mapping_df`` is None (traffic-only fallback), returns all
    traffic rows with ``weather_missing=True``, ``weather_stale=False``, and null weather fields.
    """
    from pyspark.sql import Window, functions as F

    if weather_df is None or mapping_df is None:
        return (
            issuance_df.withColumn("weather_station_key", F.lit(None).cast("string"))
            .withColumn("weather_observed_at_utc", F.lit(None).cast("timestamp"))
            .withColumn("weather_event_id", F.lit(None).cast("string"))
            .withColumn("weather_temperature_c", F.lit(None).cast("double"))
            .withColumn("weather_wind_mps", F.lit(None).cast("double"))
            .withColumn("weather_visibility_m", F.lit(None).cast("double"))
            .withColumn("weather_precipitation_report_mm", F.lit(None).cast("double"))
            .withColumn("weather_trace", F.lit(None).cast("boolean"))
            .withColumn("weather_age_seconds", F.lit(None).cast("long"))
            .withColumn("weather_missing", F.lit(True))
            .withColumn("weather_stale", F.lit(False))
            .withColumn("weather_conditions_missing", F.lit(True))
        )

    # 1. Broadcast-join effective-dated mapping
    m = F.broadcast(
        mapping_df.select(
            F.col("detector_key").alias("_map_det"),
            F.col("weather_station_key").alias("_map_station"),
            F.col("valid_from_utc").alias("_map_from"),
            F.col("valid_to_utc").alias("_map_to"),
        )
    )
    with_map = issuance_df.join(
        m,
        (issuance_df["detector_key"] == m["_map_det"])
        & (issuance_df["issuance_time_utc"] >= m["_map_from"])
        & (m["_map_to"].isNull() | (issuance_df["issuance_time_utc"] < m["_map_to"])),
        "left",
    ).drop("_map_det", "_map_from", "_map_to")

    # 2. Prepare weather columns (optional columns defaulted cleanly)
    w_cols = set(weather_df.columns)
    w = weather_df
    if "arrival_at_utc" not in w_cols:
        w = w.withColumn("arrival_at_utc", F.col("available_at_utc"))
    if "decision_at_utc" not in w_cols:
        w = w.withColumn("decision_at_utc", F.lit(None).cast("timestamp"))
    if "is_unresolved_conflict" not in w_cols:
        w = w.withColumn("is_unresolved_conflict", F.lit(False))
    if "weather_event_id" not in w_cols:
        w = w.withColumn("weather_event_id", F.lit(None).cast("string"))
    for opt_double in ("temperature_c", "wind_mps", "visibility_m", "precipitation_report_mm"):
        if opt_double not in w_cols:
            w = w.withColumn(opt_double, F.lit(None).cast("double"))
    if "precipitation_trace" not in w_cols:
        w = w.withColumn("precipitation_trace", F.lit(None).cast("boolean"))
    if "conditions_missing" not in w_cols:
        w = w.withColumn("conditions_missing", F.lit(True))

    w_sel = w.select(
        F.col("weather_station_key").alias("_w_station"),
        F.col("weather_event_id").alias("_w_event_id"),
        F.col("observed_at_utc").alias("_w_obs"),
        F.col("available_at_utc").alias("_w_avail"),
        F.col("arrival_at_utc").alias("_w_arr"),
        F.col("decision_at_utc").alias("_w_dec"),
        F.col("is_unresolved_conflict").alias("_w_conflict"),
        F.col("temperature_c").alias("_w_temp"),
        F.col("wind_mps").alias("_w_wind"),
        F.col("visibility_m").alias("_w_vis"),
        F.col("precipitation_report_mm").alias("_w_precip"),
        F.col("precipitation_trace").alias("_w_trace"),
        F.col("conditions_missing").alias("_w_cond_missing"),
    )

    # 3. Causal left join: observed <= issuance AND available <= issuance AND arrival <= issuance
    #    AND not unresolved conflict AND (decision_at is null OR decision_at <= issuance)
    causal_cond = (
        (with_map["_map_station"] == w_sel["_w_station"])
        & (w_sel["_w_obs"] <= with_map["issuance_time_utc"])
        & (w_sel["_w_avail"] <= with_map["issuance_time_utc"])
        & (w_sel["_w_arr"] <= with_map["issuance_time_utc"])
        & (~F.coalesce(w_sel["_w_conflict"], F.lit(False)))
        & (w_sel["_w_dec"].isNull() | (w_sel["_w_dec"] <= with_map["issuance_time_utc"]))
    )

    joined = with_map.join(w_sel, causal_cond, "left")

    # 4. Select greatest observed_at_utc per (detector_key, issuance_time_utc)
    #    If multiple distinct rows tie at the exact same max observed_at_utc, treat as equal-time conflict (null).
    pick_win = Window.partitionBy("detector_key", "issuance_time_utc").orderBy(
        F.col("_w_obs").desc_nulls_last(), F.col("_w_event_id").asc_nulls_last()
    )
    tie_win = Window.partitionBy("detector_key", "issuance_time_utc", "_w_obs")

    ranked = (
        joined.withColumn("_w_tie_count", F.when(F.col("_w_obs").isNotNull(), F.count(F.lit(1)).over(tie_win)).otherwise(F.lit(0)))
        .withColumn("_rn", F.row_number().over(pick_win))
        .filter(F.col("_rn") == 1)
    )

    is_equal_time_conflict = F.col("_w_tie_count") > F.lit(1)
    has_match = F.col("_w_obs").isNotNull() & (~is_equal_time_conflict)
    age_sec = F.when(
        has_match,
        (F.unix_timestamp("issuance_time_utc") - F.unix_timestamp("_w_obs")).cast("long"),
    ).otherwise(F.lit(None).cast("long"))

    is_missing = ~has_match
    is_stale = has_match & (age_sec > F.lit(int(max_age_seconds)))
    is_usable = has_match & (~is_stale)

    return (
        ranked.withColumn("weather_station_key", F.col("_map_station"))
        .withColumn("weather_observed_at_utc", F.when(has_match, F.col("_w_obs")).otherwise(F.lit(None).cast("timestamp")))
        .withColumn("weather_event_id", F.when(has_match, F.col("_w_event_id")).otherwise(F.lit(None).cast("string")))
        .withColumn("weather_temperature_c", F.when(is_usable, F.col("_w_temp")).otherwise(F.lit(None).cast("double")))
        .withColumn("weather_wind_mps", F.when(is_usable, F.col("_w_wind")).otherwise(F.lit(None).cast("double")))
        .withColumn("weather_visibility_m", F.when(is_usable, F.col("_w_vis")).otherwise(F.lit(None).cast("double")))
        .withColumn("weather_precipitation_report_mm", F.when(is_usable, F.col("_w_precip")).otherwise(F.lit(None).cast("double")))
        .withColumn("weather_trace", F.when(is_usable, F.col("_w_trace")).otherwise(F.lit(None).cast("boolean")))
        .withColumn("weather_age_seconds", age_sec)
        .withColumn("weather_missing", is_missing)
        .withColumn("weather_stale", is_stale)
        .withColumn("weather_conditions_missing", F.when(is_usable, F.col("_w_cond_missing")).otherwise(F.lit(True)))
        .drop(
            "_map_station",
            "_w_station",
            "_w_event_id",
            "_w_obs",
            "_w_avail",
            "_w_arr",
            "_w_dec",
            "_w_conflict",
            "_w_temp",
            "_w_wind",
            "_w_vis",
            "_w_precip",
            "_w_trace",
            "_w_cond_missing",
            "_w_tie_count",
            "_rn",
        )
    )
