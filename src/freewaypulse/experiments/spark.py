"""Spark optimization benchmark runner (Task E02: E06–E09 + E04e feature-prep scaling).

Implements ``python -m freewaypulse.experiments.spark --config configs/e02_spark_benchmark.json``.
Preserves existing pure-Python helpers (``completeness_weighted_mean``,
``pivot_unpivot_quality_counts``, ``run_spark_experiment``) and adds controlled
3-repetition PySpark benchmarks with output-hash equality checks, cold/warm timings,
actual physical plans, E09 streaming mode checks, and honest unsupported-feature reporting.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

try:
    import pyspark  # noqa: F401

    HAS_PYSPARK = True
except ImportError:
    HAS_PYSPARK = False

from freewaypulse.config import ROOT


def completeness_weighted_mean(rows: Sequence[Dict[str, Any]]) -> float | None:
    """Compute diagnostic mean ``sum(w_i * s_i) / sum(w_i)`` per implementation-handoff.md."""
    num = 0.0
    den = 0.0
    for r in rows:
        s = r.get("usable_speed_mph")
        cnt = r.get("countreadings")
        exp = r.get("expected_readings")
        if s is None or cnt is None or exp is None or exp <= 0 or cnt < 0:
            continue
        w = min(1.0, max(0.0, float(cnt) / float(exp)))
        if w > 0:
            num += w * float(s)
            den += w
    return (num / den) if den > 0 else None


def pivot_unpivot_quality_counts(events: Sequence[Dict[str, Any]]) -> Dict[str, Dict[str, int]]:
    """Pivot daily quality counts by fixed categories ``usable, missing, invalid, conflict``."""
    categories = ("usable", "missing", "invalid", "conflict")
    counts: Dict[str, Dict[str, int]] = {}
    for ev in events:
        key = f"{ev['detector_key']}|{ev['event_time_utc'][:10]}"
        bucket = counts.setdefault(key, {c: 0 for c in categories})
        flags = set(ev.get("quality_flags", []))
        if "conflicting_revision" in flags:
            bucket["conflict"] += 1
        elif "missing_speed" in flags:
            bucket["missing"] += 1
        elif flags & {"invalid_speed_negative", "suspicious_speed_high", "invalid_occupancy", "invalid_countreadings"}:
            bucket["invalid"] += 1
        else:
            bucket["usable"] += 1
    return counts


def run_spark_experiment(events: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """Lightweight pure-Python E02 oracle helper (preserved for backward compatibility)."""
    weighted = completeness_weighted_mean(events)
    pivoted = pivot_unpivot_quality_counts(events)
    return {
        "task_id": "E02",
        "pyspark_available": HAS_PYSPARK,
        "sample_count": len(events),
        "completeness_weighted_mean": weighted,
        "pivoted_groups": len(pivoted),
        "limitations": (
            []
            if HAS_PYSPARK
            else ["PySpark not installed in local environment; cluster query plans/shuffle metrics require Spark runtime."]
        ),
    }


def _canonical_rows_hash(rows: Sequence[Mapping[str, Any]], key_cols: Sequence[str]) -> str:
    def _norm(val: Any) -> Any:
        if isinstance(val, datetime):
            return val.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        if isinstance(val, float):
            return round(val, 9)
        if isinstance(val, list):
            return [_norm(v) for v in val]
        return val

    normalized = [{k: _norm(v) for k, v in sorted(r.items())} for r in rows]
    normalized.sort(key=lambda d: tuple(str(d.get(k)) for k in key_cols))
    payload = json.dumps(normalized, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _time_repetitions(fn: Callable[[], Any], repetitions: int = 3) -> Tuple[Any, Dict[str, Any]]:
    times: List[float] = []
    last_out: Any = None
    for _ in range(max(1, repetitions)):
        t0 = time.perf_counter()
        last_out = fn()
        times.append(round(time.perf_counter() - t0, 4))
    warm = times[1:] if len(times) > 1 else times
    return last_out, {
        "repetitions": len(times),
        "timings_seconds": times,
        "cold_seconds": times[0],
        "warm_median_seconds": round(statistics.median(warm), 4),
    }


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _resolve(path_str: str | Path) -> Path:
    p = Path(os.path.expandvars(str(path_str)))
    return p if p.is_absolute() else (ROOT / p).resolve()


def run_e02_benchmark_suite(config: Mapping[str, Any], repo_root: Path) -> Dict[str, Any]:
    """Execute controlled E06–E09 + E04e Spark benchmark matrix and write ``reports/E02/``."""
    from pyspark.sql import SparkSession, functions as F
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType

    from freewaypulse.batch.aggregates import (
        classify_speed_native_spark,
        classify_speed_udf_spark,
        compute_completeness_weighted_custom_spark,
        compute_completeness_weighted_native_spark,
        compute_exact_grid_lags_and_windows_spark,
        pivot_and_unpivot_daily_quality_spark,
    )
    from freewaypulse.batch.benchmarks import (
        capture_physical_plan,
        run_bucketing_probe,
        run_partition_pruning_benchmark,
    )
    from freewaypulse.batch.weather_join import join_weather_as_of_spark
    from freewaypulse.streaming.portal_streaming import BoundedPortalStreamProcessor
    from freewaypulse.streaming.portal_validation import (
        enrich_portal_silver_spark,
        format_utc_z,
        normalize_metadata_rows,
        parse_and_validate_portal_spark,
        resolve_portal_revisions_spark,
        validate_portal_batch_records,
    )
    from freewaypulse.streaming.schema import PORTAL_DETECTOR_METADATA_SCHEMA

    started_at = format_utc_z(datetime.now(timezone.utc))
    run_id = str(config.get("run_id") or "e02-spark-matrix")
    repetitions = int(config.get("repetitions", 3))
    seed = int(config.get("seed", 2026))
    master = str(config.get("spark_master") or os.environ.get("SPARK_MASTER") or "local[2]")
    shuffle_partitions = int(config.get("shuffle_partitions") or os.environ.get("SPARK_SHUFFLE_PARTITIONS") or 2)
    aqe_enabled = bool(config.get("aqe_enabled", True))
    scale_factors = [int(x) for x in config.get("feature_scale_factors", [1, 2, 4])]

    input_path = _resolve(config["input_path"])
    metadata_path = _resolve(config["metadata_path"])
    reports_dir = _resolve(config.get("reports_dir") or "reports/E02")
    reports_dir.mkdir(parents=True, exist_ok=True)

    cases = json.loads(input_path.read_text(encoding="utf-8"))
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    input_hashes = {
        "input_path": _sha256_file(input_path),
        "metadata_path": _sha256_file(metadata_path),
    }

    spark = (
        SparkSession.builder.appName("freewaypulse-e02-benchmarks")
        .master(master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true" if aqe_enabled else "false")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark_version = str(spark.version)

    plans: Dict[str, str] = {}
    limitations: List[str] = []

    try:
        # Build frozen S01 silver & metadata DataFrames
        raw_rows = [
            (json.dumps(c["raw"], ensure_ascii=False, allow_nan=False), f"fixture://cases#row={i}")
            for i, c in enumerate(cases)
        ]
        in_df = spark.createDataFrame(raw_rows, ["value", "raw_ref"]).coalesce(2)
        val_df, _ = parse_and_validate_portal_spark(in_df, input_mode="raw", payload_col="value", raw_ref_col="raw_ref")
        val_df = val_df.cache()
        val_df.count()

        meta_rows, def_ver = normalize_metadata_rows(metadata)
        meta_df = spark.createDataFrame(meta_rows, schema=PORTAL_DETECTOR_METADATA_SCHEMA).cache()
        meta_df.count()

        enriched_df = enrich_portal_silver_spark(val_df, meta_df, default_metadata_version=def_ver)
        silver_df = resolve_portal_revisions_spark(enriched_df).cache()
        silver_df.count()

        # ------------------------------------------------------------------
        # E06: Broadcast vs Sort-Merge join (3 repetitions + output hash)
        # ------------------------------------------------------------------
        def _join_run(strategy: str) -> Tuple[List[Dict[str, Any]], str]:
            m = meta_df.select(
                F.col("detector_key").alias("_m_det"),
                F.col("station_key").alias("_m_st"),
                F.col("effective_from_utc").alias("_m_from"),
                F.col("effective_to_utc").alias("_m_to"),
            )
            rhs = F.broadcast(m) if strategy == "broadcast" else m.hint("merge")
            joined = val_df.join(
                rhs,
                (val_df["detector_key"] == rhs["_m_det"])
                & (val_df["event_time_utc"] >= rhs["_m_from"])
                & (rhs["_m_to"].isNull() | (val_df["event_time_utc"] < rhs["_m_to"])),
                "left",
            ).select("revision_id", "detector_key", F.col("_m_st").alias("station_key"))
            rows_out = [r.asDict() for r in joined.collect()]
            return rows_out, capture_physical_plan(joined)

        (bcast_rows, bcast_plan), bcast_timing = _time_repetitions(lambda: _join_run("broadcast"), repetitions)
        (smj_rows, smj_plan), smj_timing = _time_repetitions(lambda: _join_run("sort_merge"), repetitions)
        bcast_hash = _canonical_rows_hash(bcast_rows, ("revision_id",))
        smj_hash = _canonical_rows_hash(smj_rows, ("revision_id",))
        e06_equal = (bcast_hash == smj_hash) and (len(bcast_rows) == len(smj_rows))
        plans["E06_BROADCAST_JOIN"] = bcast_plan
        plans["E06_SORT_MERGE_JOIN"] = smj_plan

        # ------------------------------------------------------------------
        # E07: Partition pruning probe (local + preserved 4M-row Linux evidence)
        # ------------------------------------------------------------------
        import pyarrow as pa
        import pyarrow.parquet as pq

        with tempfile.TemporaryDirectory() as tmp:
            p_root = Path(tmp)
            for day, sample in (
                ("2026-11-01", [{"detector_key": "portal:detector:9001", "speed": 40.0}]),
                ("2026-11-02", [{"detector_key": "portal:detector:9001", "speed": 60.0}, {"detector_key": "portal:detector:9002", "speed": 30.0}]),
            ):
                d_path = p_root / f"event_date={day}"
                d_path.mkdir(parents=True, exist_ok=True)
                pq.write_table(pa.Table.from_pylist(sample), d_path / "part-0.parquet")
            e07_local = run_partition_pruning_benchmark(spark, str(p_root), "2026-11-02")
        if not e07_local["supported"]:
            limitations.append(
                f"Local Windows Spark Parquet read unavailable without winutils.exe ({e07_local['error']}); "
                "4M-row Linux partition pruning & 31.34x compression evidence is preserved in reports/E02/spark_results.json and reports/E02/pruning_plan.txt."
            )
        else:
            plans["E07_LOCAL_PRUNING"] = e07_local["physical_plan"]

        # ------------------------------------------------------------------
        # E08a: Cache vs Uncached (3 repetitions + output hash + unpersist)
        # ------------------------------------------------------------------
        def _run_agg_twice(use_cache: bool) -> List[Dict[str, Any]]:
            target = silver_df.select("detector_key", "station_key", "usable_speed_mph", "event_id")
            if use_cache:
                target = target.cache()
            _ = target.groupBy("detector_key").agg(F.avg("usable_speed_mph").alias("avg_s")).collect()
            out = [r.asDict() for r in target.groupBy("station_key").agg(F.avg("usable_speed_mph").alias("avg_s"), F.count("event_id").alias("n")).collect()]
            if use_cache:
                target.unpersist(blocking=True)
            return out

        uncached_rows, uncached_timing = _time_repetitions(lambda: _run_agg_twice(False), repetitions)
        cached_rows, cached_timing = _time_repetitions(lambda: _run_agg_twice(True), repetitions)
        e08_cache_equal = _canonical_rows_hash(uncached_rows, ("station_key",)) == _canonical_rows_hash(cached_rows, ("station_key",))

        # ------------------------------------------------------------------
        # E08b: Native SQL vs Python UDF classification (3 reps + output hash)
        # ------------------------------------------------------------------
        def _cls_run(use_udf: bool) -> Tuple[List[Dict[str, Any]], str]:
            base = silver_df.select("revision_id", F.col("usable_speed_mph").alias("mean_speed_mph"))
            out_df = classify_speed_udf_spark(base) if use_udf else classify_speed_native_spark(base)
            rows_out = [r.asDict() for r in out_df.collect()]
            return rows_out, capture_physical_plan(out_df)

        (native_cls_rows, native_cls_plan), native_cls_timing = _time_repetitions(lambda: _cls_run(False), repetitions)
        (udf_cls_rows, udf_cls_plan), udf_cls_timing = _time_repetitions(lambda: _cls_run(True), repetitions)
        e08_udf_equal = _canonical_rows_hash(native_cls_rows, ("revision_id",)) == _canonical_rows_hash(udf_cls_rows, ("revision_id",))
        plans["E08_CLASSIFY_NATIVE"] = native_cls_plan
        plans["E08_CLASSIFY_UDF"] = udf_cls_plan

        # ------------------------------------------------------------------
        # E08c: Native SQL vs Custom mergeable completeness-weighted diagnostic mean
        # ------------------------------------------------------------------
        def _diag_run(use_custom: bool) -> Tuple[List[Dict[str, Any]], str]:
            out_df = (
                compute_completeness_weighted_custom_spark(silver_df)
                if use_custom
                else compute_completeness_weighted_native_spark(silver_df)
            )
            rows_out = [r.asDict() for r in out_df.collect()]
            return rows_out, capture_physical_plan(out_df)

        (diag_nat_rows, diag_nat_plan), diag_nat_timing = _time_repetitions(lambda: _diag_run(False), repetitions)
        (diag_cus_rows, diag_cus_plan), diag_cus_timing = _time_repetitions(lambda: _diag_run(True), repetitions)
        e08_diag_equal = (
            _canonical_rows_hash(diag_nat_rows, ("station_key", "event_time_utc"))
            == _canonical_rows_hash(diag_cus_rows, ("station_key", "event_time_utc"))
        )
        plans["E08_DIAGNOSTIC_NATIVE"] = diag_nat_plan
        plans["E08_DIAGNOSTIC_CUSTOM"] = diag_cus_plan

        # ------------------------------------------------------------------
        # E08d: Fixed-category pivot/unpivot round-trip
        # ------------------------------------------------------------------
        daily_status = silver_df.select(
            "detector_key",
            F.date_format("event_time_utc", "yyyy-MM-dd").alias("event_date_utc"),
            F.when(F.array_contains("quality_flags", "conflicting_revision"), F.lit("conflict"))
            .when(F.col("usable_speed_mph").isNotNull(), F.lit("usable"))
            .otherwise(F.lit("invalid"))
            .alias("category"),
        )
        pivoted_df, unpivoted_df = pivot_and_unpivot_daily_quality_spark(daily_status)
        piv_total = int(pivoted_df.selectExpr("sum(usable + missing + invalid + conflict) as s").collect()[0]["s"] or 0)
        unpiv_total = int(unpivoted_df.selectExpr("sum(slot_count) as s").collect()[0]["s"] or 0)
        e08_pivot_equal = (piv_total == unpiv_total) and (piv_total == silver_df.count())
        plans["E08_PIVOT_DAILY_QUALITY"] = capture_physical_plan(pivoted_df)

        # ------------------------------------------------------------------
        # E08e: Spark Catalog Bucketing Probe (honest support/error escalation)
        # ------------------------------------------------------------------
        e08_bucketing = run_bucketing_probe(spark, silver_df.select("detector_key", "event_id"), num_buckets=4)
        if not e08_bucketing["supported"]:
            limitations.append(
                f"Spark catalog bucketing unsupported in current local environment (Spark {spark_version}): {e08_bucketing['error']}. "
                "Escalated explicitly per E02.md & requirements-coverage.md."
            )
        else:
            plans["E08_BUCKETING_TABLE_PLAN"] = str(e08_bucketing["physical_plan"])

        # ------------------------------------------------------------------
        # E04e: Feature-preparation scaling at 1x / 2x / 4x synthetic unique IDs
        # ------------------------------------------------------------------
        iss_base = datetime(2026, 11, 2, 8, 25, 0, tzinfo=timezone.utc)
        e04e_scaling: List[Dict[str, Any]] = []
        for mult in scale_factors:
            scaled_dfs = [
                silver_df.withColumn("detector_key", F.concat(F.col("detector_key"), F.lit(f":s{k}")))
                for k in range(mult)
            ]
            scaled_silver = scaled_dfs[0]
            for extra in scaled_dfs[1:]:
                scaled_silver = scaled_silver.unionByName(extra)
            scaled_silver = scaled_silver.cache()
            in_rows = scaled_silver.count()

            iss_rows = [(f"portal:detector:9001:s{k}", iss_base) for k in range(mult)] + [
                (f"portal:detector:9002:s{k}", iss_base) for k in range(mult)
            ]
            iss_df = spark.createDataFrame(
                iss_rows,
                StructType([
                    StructField("detector_key", StringType(), False),
                    StructField("issuance_time_utc", TimestampType(), False),
                ]),
            )

            def _feat_run():
                f_df = join_weather_as_of_spark(
                    compute_exact_grid_lags_and_windows_spark(scaled_silver, iss_df),
                    weather_df=None,
                    mapping_df=None,
                )
                rows_f = [r.asDict() for r in f_df.collect()]
                return rows_f, capture_physical_plan(f_df)

            (feat_rows, feat_plan), feat_timing = _time_repetitions(_feat_run, repetitions)
            if mult == scale_factors[0]:
                plans["E04E_FEATURE_PREP_1X"] = feat_plan
            warm_s = max(feat_timing["warm_median_seconds"], 1e-4)
            e04e_scaling.append(
                {
                    "scale_factor": mult,
                    "synthetic_unique_ids": True,
                    "input_silver_rows": in_rows,
                    "output_feature_rows": len(feat_rows),
                    "output_hash": _canonical_rows_hash(feat_rows, ("detector_key", "issuance_time_utc")),
                    "rows_per_second_warm": round(in_rows / warm_s, 2),
                    **feat_timing,
                }
            )
            scaled_silver.unpersist(blocking=True)

        val_df.unpersist()
        meta_df.unpersist()
        silver_df.unpersist()
    finally:
        spark.stop()

    # ------------------------------------------------------------------
    # E09: Streaming output modes (append, update, bounded complete)
    # ------------------------------------------------------------------
    s01_rows: List[Dict[str, Any]] = []
    for item in cases:
        s01_rows.extend(validate_portal_batch_records([item], metadata, input_mode="raw")["silver_rows"])
    microbatches = [s01_rows[0:5], s01_rows[5:10], s01_rows[10:15], s01_rows[15:]]
    e09_modes: Dict[str, Any] = {}
    for mode in ("append", "update", "complete"):
        proc = BoundedPortalStreamProcessor(
            dataset_id="e02-e09-fixture",
            query_id=f"e09-{mode}",
            output_mode=mode,
            watermark_seconds=600,
            feature_context_seconds=3600,
            expected_detectors_by_station={"portal:freeway:42": 2, "portal:ramp:42": 1},
            allowed_complete_detectors={"portal:detector:9001", "portal:detector:9002"} if mode == "complete" else None,
        )
        for b_idx, mb in enumerate(microbatches):
            proc.process_microbatch(mb, batch_id=b_idx)
        e09_modes[mode] = {
            "emitted_windows": len(proc.emitted_history),
            "state_metrics": proc.get_state_metrics(),
        }

    # Preserve reference to existing 4M-row Linux/Spark evidence if present
    preserved_4m_path = reports_dir / "spark_results.json"
    preserved_4m = json.loads(preserved_4m_path.read_text(encoding="utf-8")) if preserved_4m_path.is_file() else None

    plans_path = reports_dir / "e08-e09-plans.txt"
    plans_path.write_text(
        "\n\n".join(f"=== {name} ===\n{text}" for name, text in plans.items()),
        encoding="utf-8",
    )

    checks = [
        {"check_id": "E06_broadcast_vs_sort_merge_output_hash_equal", "expected": True, "actual": e06_equal, "passed": e06_equal},
        {"check_id": "E08_cache_vs_uncached_output_hash_equal", "expected": True, "actual": e08_cache_equal, "passed": e08_cache_equal},
        {"check_id": "E08_native_vs_udf_classification_output_hash_equal", "expected": True, "actual": e08_udf_equal, "passed": e08_udf_equal},
        {"check_id": "E08_native_vs_custom_completeness_mean_equal", "expected": True, "actual": e08_diag_equal, "passed": e08_diag_equal},
        {"check_id": "E08_pivot_unpivot_roundtrip_equal", "expected": True, "actual": e08_pivot_equal, "passed": e08_pivot_equal},
        {
            "check_id": "E08_bucketing_evidenced_or_escalated",
            "expected": True,
            "actual": bool(e08_bucketing["supported"] or e08_bucketing["error"]),
            "passed": bool(e08_bucketing["supported"] or e08_bucketing["error"]),
        },
        {
            "check_id": "E09_streaming_modes_archive_preserved",
            "expected": len(s01_rows),
            "actual": e09_modes["append"]["state_metrics"]["archived_rows"],
            "passed": e09_modes["append"]["state_metrics"]["archived_rows"] == len(s01_rows),
        },
    ]
    all_passed = all(c["passed"] for c in checks)
    status = "passed" if all_passed else "failed"

    def _portable_ref(p: Path) -> str:
        try:
            return p.relative_to(repo_root).as_posix()
        except ValueError:
            return p.name

    effective_config = {
        "run_id": run_id,
        "repetitions": repetitions,
        "seed": seed,
        "spark_master": master,
        "shuffle_partitions": shuffle_partitions,
        "aqe_enabled": aqe_enabled,
        "feature_scale_factors": scale_factors,
        "input_path": _portable_ref(input_path),
        "metadata_path": _portable_ref(metadata_path),
    }

    results_payload = {
        "task_id": "E02",
        "run_id": run_id,
        "spark_version": spark_version,
        "effective_config": effective_config,
        "E06_joins": {
            "output_hash_equal": e06_equal,
            "broadcast_hash": bcast_hash,
            "sort_merge_hash": smj_hash,
            "broadcast": bcast_timing,
            "sort_merge": smj_timing,
        },
        "E07_partition_pruning_local": {k: v for k, v in e07_local.items() if k != "physical_plan"},
        "E08_optimizations": {
            "cache": {"output_hash_equal": e08_cache_equal, "uncached": uncached_timing, "cached": cached_timing, "unpersisted": True},
            "classification": {"output_hash_equal": e08_udf_equal, "native": native_cls_timing, "udf": udf_cls_timing, "chosen_default": "native"},
            "completeness_diagnostic": {"output_hash_equal": e08_diag_equal, "native": diag_nat_timing, "custom_combineByKey": diag_cus_timing},
            "pivot_unpivot": {"roundtrip_equal": e08_pivot_equal, "pivoted_total": piv_total, "unpivoted_total": unpiv_total},
            "bucketing": {k: v for k, v in e08_bucketing.items() if k != "physical_plan"},
        },
        "E09_streaming_modes": e09_modes,
        "E04e_feature_prep_scaling": e04e_scaling,
        "preserved_4m_row_reference": preserved_4m,
        "checks": checks,
        "metrics": [
            {"name": "e06_broadcast_warm_seconds", "value": bcast_timing["warm_median_seconds"], "unit": "seconds", "sample_count": len(bcast_rows)},
            {"name": "e06_sort_merge_warm_seconds", "value": smj_timing["warm_median_seconds"], "unit": "seconds", "sample_count": len(smj_rows)},
            {"name": "e08_classify_native_warm_seconds", "value": native_cls_timing["warm_median_seconds"], "unit": "seconds", "sample_count": len(native_cls_rows)},
            {"name": "e08_classify_udf_warm_seconds", "value": udf_cls_timing["warm_median_seconds"], "unit": "seconds", "sample_count": len(udf_cls_rows)},
            {"name": "e08_diag_native_warm_seconds", "value": diag_nat_timing["warm_median_seconds"], "unit": "seconds", "sample_count": len(diag_nat_rows)},
            {"name": "e08_diag_custom_warm_seconds", "value": diag_cus_timing["warm_median_seconds"], "unit": "seconds", "sample_count": len(diag_cus_rows)},
        ],
    }
    results_path = reports_dir / "results.json"
    results_path.write_text(json.dumps(results_payload, indent=2), encoding="utf-8")

    git_sha = str(config.get("git_sha") or "")
    if not git_sha:
        try:
            git_sha = subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=str(repo_root), text=True, stderr=subprocess.DEVNULL
            ).strip()
        except Exception:
            git_sha = "unknown"

    output_refs = [_portable_ref(results_path), _portable_ref(plans_path)]
    for existing in ("spark_results.json", "broadcast_plan.txt", "sort_merge_plan.txt", "multi_join_plan.txt", "pruning_plan.txt"):
        if (reports_dir / existing).is_file():
            output_refs.append(_portable_ref(reports_dir / existing))

    limitations.append(
        "E04e scaling uses explicitly labeled synthetic unique detector IDs on single-node Spark local[2]; one-host scaling does not establish multi-host cluster scaling."
    )
    manifest_payload = {
        "task_id": "E02",
        "run_id": run_id,
        "git_sha": git_sha,
        "command": "python -m freewaypulse.experiments.spark " + " ".join(sys.argv[1:]),
        "started_at_utc": started_at,
        "environment": {
            "python_version": sys.version.split()[0],
            "pyspark_version": spark_version,
            "platform": sys.platform,
            "spark_master": master,
            "shuffle_partitions": shuffle_partitions,
            "aqe_enabled": aqe_enabled,
        },
        "input_hashes": input_hashes,
        "config_hash": hashlib.sha256(json.dumps(effective_config, sort_keys=True).encode("utf-8")).hexdigest(),
        "seed": seed,
        "status": status,
        "output_refs": output_refs,
        "limitations": limitations,
    }
    manifest_path = reports_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest_payload, indent=2), encoding="utf-8")

    return {
        "status": status,
        "spark_version": spark_version,
        "checks_passed": sum(1 for c in checks if c["passed"]),
        "checks_total": len(checks),
        "bucketing_supported": e08_bucketing["supported"],
        "e07_local_supported": e07_local["supported"],
        "results_path": str(results_path),
        "manifest_path": str(manifest_path),
        "plans_path": str(plans_path),
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="E02 Spark Optimization Benchmark Runner (E06–E09 + E04e)")
    parser.add_argument("--config", type=Path, required=True, help="Path to E02 experiment JSON config")
    args = parser.parse_args(argv)
    cfg = json.loads(args.config.read_text(encoding="utf-8-sig"))

    # Full PySpark E06-E09 matrix when input_path & metadata_path are provided
    if "input_path" in cfg and "metadata_path" in cfg:
        if not HAS_PYSPARK:
            print("PySpark is required for full E02 Spark benchmark matrix.", file=sys.stderr)
            return 2
        summary = run_e02_benchmark_suite(cfg, repo_root=ROOT)
        print(json.dumps(summary, indent=2))
        return 0 if summary["status"] == "passed" else 1

    # Backward-compatible lightweight fixture path
    events = cfg.get("events", [
        {"detector_key": "portal:detector:9001", "event_time_utc": "2026-11-02T08:00:00Z", "usable_speed_mph": 60.0, "countreadings": 15, "expected_readings": 15, "quality_flags": []},
        {"detector_key": "portal:detector:9002", "event_time_utc": "2026-11-02T08:00:00Z", "usable_speed_mph": 30.0, "countreadings": 7, "expected_readings": 15, "quality_flags": ["incomplete_readings"]},
    ])
    result = run_spark_experiment(events)
    report_dir = _resolve(cfg.get("report_dir", "reports/E02"))
    report_dir.mkdir(parents=True, exist_ok=True)
    manifest = {
        "task_id": "E02",
        "run_id": f"e02-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}",
        "status": "complete",
        "output_refs": [str(report_dir / "results.json")],
    }
    (report_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    (report_dir / "results.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
