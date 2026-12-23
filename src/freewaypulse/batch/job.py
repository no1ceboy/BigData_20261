"""S02: Historical batch recomputation CLI and evidence generator.

Planned CLI interface (docs/implementation-handoff.md):
    spark-submit src/freewaypulse/batch/job.py --config configs/s02_batch_fixture.json
    python -m freewaypulse.batch.job --config configs/s02_batch_fixture.json
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from freewaypulse.batch.aggregates import (
    POLICY_VERSION,
    classify_speed_native_spark,
    classify_speed_udf_spark,
    compute_completeness_weighted_custom_spark,
    compute_completeness_weighted_native_spark,
    compute_correction_discrepancy_spark,
    compute_traffic_and_quality_windows_spark,
    generate_tombstones_spark,
    pivot_and_unpivot_daily_quality_spark,
)
from freewaypulse.batch.benchmarks import capture_physical_plan, run_caching_benchmark, run_join_strategy_benchmark
from freewaypulse.storage.schema import normalize as p01_normalize
from freewaypulse.streaming.portal_validation import (
    enrich_portal_silver_spark,
    format_utc_z,
    normalize_metadata_rows,
    parse_and_validate_portal_spark,
    parse_offset_timestamp,
    resolve_portal_revisions_spark,
)
from freewaypulse.streaming.schema import (
    PORTAL_DECISION_SCHEMA,
    PORTAL_DETECTOR_METADATA_SCHEMA,
)


def _expand_path(raw: str | Path) -> Path:
    return Path(os.path.expandvars(str(raw)))


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _ensure_utc(rows: List[Dict[str, Any]], ts_fields: Sequence[str]) -> List[Dict[str, Any]]:
    for r in rows:
        for f in ts_fields:
            if r.get(f) is not None:
                # PySpark collect() returns naive datetimes in OS local timezone; convert to UTC.
                r[f] = r[f].astimezone(timezone.utc)
    return rows


def _write_gold_parquet_pyarrow(
    rows: Sequence[Mapping[str, Any]],
    root_dir: Path,
    dataset_version: str,
    product: str,
    run_id: str,
) -> List[str]:
    import pyarrow as pa
    import pyarrow.parquet as pq
    from collections import defaultdict

    by_date: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for r in rows:
        day = r["window_start_utc"].astimezone(timezone.utc).strftime("%Y-%m-%d")
        by_date[day].append(dict(r))

    written: List[str] = []
    for day, day_rows in sorted(by_date.items()):
        out_path = root_dir / dataset_version / "gold" / product / f"event_date={day}" / f"run_id={run_id}" / f"{product}.parquet"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(day_rows), out_path)
        written.append(str(out_path))
    return written


def run_batch_job(config: Mapping[str, Any], repo_root: Path) -> Dict[str, Any]:
    """Run S02 historical Spark batch job from JSON config and emit compact evidence."""
    from pyspark.sql import SparkSession, functions as F

    started_at = format_utc_z(datetime.now(timezone.utc))
    root_dir = _expand_path(config["root_dir"])
    dataset_version = str(config["dataset_version"])
    run_id = str(config.get("run_id") or f"s02-{dataset_version}")
    revision = int(config.get("revision", 1))
    input_generation = int(config.get("input_generation", 1))
    join_strategy = str(config.get("join_strategy", "broadcast")).lower()
    if join_strategy not in ("broadcast", "sort_merge"):
        raise ValueError(f"Unsupported join_strategy: {join_strategy!r}")
    start_date_utc = (
        parse_offset_timestamp(config["start_date_utc"], "start_date_utc", require_whole_seconds=False)[0]
        if config.get("start_date_utc")
        else None
    )
    end_date_utc = (
        parse_offset_timestamp(config["end_date_utc"], "end_date_utc", require_whole_seconds=False)[0]
        if config.get("end_date_utc")
        else None
    )
    input_mode = str(config.get("input_mode", "raw"))
    reports_dir = _expand_path(config.get("reports_dir") or (repo_root / "reports" / "S02"))
    reports_dir.mkdir(parents=True, exist_ok=True)

    input_path = _expand_path(config["input_path"])
    metadata_path = _expand_path(config["metadata_path"])
    decisions_path = _expand_path(config["decisions_path"]) if config.get("decisions_path") else None

    input_hashes = {
        "input_path": _sha256_file(input_path),
        "metadata_path": _sha256_file(metadata_path),
    }
    if decisions_path is not None and decisions_path.exists():
        input_hashes["decisions_path"] = _sha256_file(decisions_path)

    records = json.loads(input_path.read_text(encoding="utf-8"))
    if metadata_path.suffix == ".parquet":
        import pyarrow.parquet as pq

        metadata_input: Any = pq.read_table(metadata_path).to_pylist()
    else:
        metadata_input = json.loads(metadata_path.read_text(encoding="utf-8"))

    decisions = (
        json.loads(decisions_path.read_text(encoding="utf-8"))
        if decisions_path is not None and decisions_path.exists()
        else None
    )

    shuf = str(config.get("shuffle_partitions") or os.environ.get("SPARK_SHUFFLE_PARTITIONS") or "2")
    master = str(config.get("spark_master") or os.environ.get("SPARK_MASTER") or "local[2]")
    spark = (
        SparkSession.builder.appName("freewaypulse-s02-batch")
        .master(master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", shuf)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        rows: List[Tuple[str, str]] = []
        for idx, item in enumerate(records):
            if input_mode == "raw":
                payload = json.dumps(item["raw"] if isinstance(item, Mapping) and "raw" in item else item, ensure_ascii=False, allow_nan=False)
                raw_ref = str(item.get("raw_ref") if isinstance(item, Mapping) and item.get("raw_ref") else f"fixture://cases#row={idx}")
            else:
                payload = item if isinstance(item, str) else json.dumps(item, ensure_ascii=False, allow_nan=False)
                raw_ref = str(item.get("raw_ref")) if isinstance(item, Mapping) and item.get("raw_ref") else f"transport://row={idx}"
            rows.append((payload, raw_ref))

        in_df = spark.createDataFrame(rows, ["value", "raw_ref"]).coalesce(2)
        val_df, _ = parse_and_validate_portal_spark(in_df, input_mode=input_mode, payload_col="value", raw_ref_col="raw_ref")
        if start_date_utc is not None:
            val_df = val_df.filter(F.col("event_time_utc") >= F.lit(start_date_utc))
        if end_date_utc is not None:
            val_df = val_df.filter(F.col("event_time_utc") < F.lit(end_date_utc))
        val_df = val_df.cache()

        meta_rows, default_meta_ver = normalize_metadata_rows(metadata_input)
        meta_df = spark.createDataFrame(meta_rows, schema=PORTAL_DETECTOR_METADATA_SCHEMA)

        enriched_df = enrich_portal_silver_spark(val_df, meta_df, default_metadata_version=default_meta_ver).cache()

        # 1. Baseline (without decisions) vs Resolved (with decisions if provided)
        base_silver = resolve_portal_revisions_spark(enriched_df)
        decisions_df = None
        if decisions:
            dec_rows = [
                (
                    str(d["event_id"]),
                    str(d["selected_revision_id"]),
                    str(d["decision_id"]),
                    parse_offset_timestamp(d["decided_at_utc"], "decided_at_utc", require_whole_seconds=False)[0],
                    str(d["reason"]),
                )
                for d in decisions
            ]
            decisions_df = spark.createDataFrame(dec_rows, schema=PORTAL_DECISION_SCHEMA)
        resolved_silver = resolve_portal_revisions_spark(enriched_df, decisions_df=decisions_df)

        tw_before, _ = compute_traffic_and_quality_windows_spark(
            base_silver, meta_df, dataset_id=dataset_version, run_id=f"{run_id}-before", revision=revision
        )
        tw_after, qw_after = compute_traffic_and_quality_windows_spark(
            resolved_silver, meta_df, dataset_id=dataset_version, run_id=run_id, revision=revision + 1
        )

        # Tombstones check (none removed in same-scope run; explicit empty union check)
        tombstones = generate_tombstones_spark(
            tw_after, tw_before, collection="traffic_windows", dataset_id=dataset_version, run_id=run_id, revision=revision + 1
        )
        tw_final = tw_after.unionByName(tombstones)
        discrepancy_df = compute_correction_discrepancy_spark(tw_before, tw_final)

        # 2. Advanced Spark operations checks
        # 2a. Pivot/unpivot round-trip
        daily_status_df = resolved_silver.select(
            "detector_key",
            F.date_format("event_time_utc", "yyyy-MM-dd").alias("event_date_utc"),
            F.when(F.array_contains("quality_flags", "conflicting_revision"), F.lit("conflict"))
            .when(F.col("usable_speed_mph").isNotNull(), F.lit("usable"))
            .otherwise(F.lit("invalid"))
            .alias("category"),
        )
        pivoted, unpivoted = pivot_and_unpivot_daily_quality_spark(daily_status_df)
        pivot_total = pivoted.selectExpr("sum(usable + missing + invalid + conflict) as s").collect()[0]["s"]
        pivot_plan = capture_physical_plan(pivoted)
        unpivot_total = unpivoted.selectExpr("sum(slot_count) as s").collect()[0]["s"]

        # 2b. Custom vs native completeness-weighted diagnostic mean
        diag_native = compute_completeness_weighted_native_spark(resolved_silver)
        diag_custom = compute_completeness_weighted_custom_spark(resolved_silver)
        diag_native_rows = _ensure_utc([r.asDict(recursive=True) for r in diag_native.collect()], ("event_time_utc",))
        native_map = {(r["station_key"], r["event_time_utc"]): r["diagnostic_weighted_speed_mph"] for r in diag_native_rows}
        custom_map = {(r["station_key"], r["event_time_utc"].astimezone(timezone.utc)): r["diagnostic_weighted_speed_mph"] for r in diag_custom.collect()}
        diag_parity = (
            set(native_map.keys()) == set(custom_map.keys())
            and all(
                (native_map[k] is None and custom_map[k] is None)
                or (native_map[k] is not None and custom_map[k] is not None and abs(native_map[k] - custom_map[k]) < 1e-9)
                for k in native_map
            )
        )

        # 2c. Native vs UDF classification parity
        cls_df = classify_speed_udf_spark(
            classify_speed_native_spark(tw_final, output_col="native_state"),
            output_col="udf_state",
        )
        udf_parity = cls_df.filter(F.col("native_state") != F.col("udf_state")).count() == 0

        # 2d. Benchmark plans (broadcast vs sort-merge, cache)
        bcast_bench = run_join_strategy_benchmark(val_df, meta_df, strategy="broadcast")
        smj_bench = run_join_strategy_benchmark(val_df, meta_df, strategy="sort_merge")
        cache_bench = run_caching_benchmark(enriched_df, use_cache=True)

        # Collect gold rows and verify P01 schema compliance on every single row!
        tw_rows = _ensure_utc([r.asDict(recursive=True) for r in tw_final.collect()], ("window_start_utc", "window_end_utc", "updated_at_utc"))
        tw_plan = capture_physical_plan(tw_final)
        qw_rows = _ensure_utc([r.asDict(recursive=True) for r in qw_after.collect()], ("window_start_utc", "window_end_utc", "updated_at_utc"))
        disc_rows = _ensure_utc([r.asDict(recursive=True) for r in discrepancy_df.collect()], ("window_start_utc",))

        p01_valid = True
        for row in tw_rows:
            p01_normalize("traffic_windows", row, dataset_version)
        for row in qw_rows:
            p01_normalize("quality_windows", row, dataset_version)

        val_df.unpersist()
        enriched_df.unpersist()
    finally:
        spark.stop()

    tw_refs = _write_gold_parquet_pyarrow(tw_rows, root_dir, dataset_version, "traffic_windows", run_id)
    qw_refs = _write_gold_parquet_pyarrow(qw_rows, root_dir, dataset_version, "quality_windows", run_id)

    plans_path = reports_dir / "spark-plans.txt"
    plans_path.write_text(
        "\n\n".join(
            [
                "=== TRAFFIC WINDOWS AGGREGATION PLAN ===\n" + tw_plan,
                "=== DAILY QUALITY PIVOT PLAN ===\n" + pivot_plan,
                "=== BROADCAST JOIN PLAN ===\n" + bcast_bench["physical_plan"],
                "=== SORT-MERGE JOIN PLAN ===\n" + smj_bench["physical_plan"],
            ]
        ),
        encoding="utf-8",
    )

    def _serialize_rows(rows_in: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
        out = []
        for r in rows_in:
            out.append(
                {
                    k: (format_utc_z(v) if isinstance(v, datetime) else v)
                    for k, v in r.items()
                }
            )
        return out

    discrepancy_path = reports_dir / "discrepancy-table.json"
    discrepancy_path.write_text(
        json.dumps(sorted(_serialize_rows(disc_rows), key=lambda x: str(x.get("_id"))), indent=2),
        encoding="utf-8",
    )

    diagnostic_path = reports_dir / "diagnostic-weighted-speed.json"
    diagnostic_path.write_text(
        json.dumps(
            sorted(
                _serialize_rows(diag_native_rows),
                key=lambda x: (str(x.get("station_key")), str(x.get("event_time_utc"))),
            ),
            indent=2,
        ),
        encoding="utf-8",
    )

    def _portable_ref(p: str) -> str:
        path = Path(p)
        try:
            return "ROOT/" + path.relative_to(root_dir).as_posix()
        except ValueError:
            pass
        try:
            return path.relative_to(repo_root).as_posix()
        except ValueError:
            return path.name

    checks = [
        {
            "check_id": "S02_p01_gold_schema_normalization",
            "expected": True,
            "actual": p01_valid,
            "passed": p01_valid,
        },
        {
            "check_id": "S02_pivot_unpivot_roundtrip_total",
            "expected": int(pivot_total or 0),
            "actual": int(unpivot_total or 0),
            "passed": int(pivot_total or 0) == int(unpivot_total or 0),
        },
        {
            "check_id": "S02_custom_vs_native_completeness_mean_parity",
            "expected": True,
            "actual": diag_parity,
            "passed": diag_parity,
        },
        {
            "check_id": "S02_udf_vs_native_classification_parity",
            "expected": True,
            "actual": udf_parity,
            "passed": udf_parity,
        },
    ]
    all_passed = all(c["passed"] for c in checks)
    status = "passed" if all_passed else "failed"

    effective_config = {
        "dataset_version": dataset_version,
        "run_id": run_id,
        "revision": revision,
        "input_generation": input_generation,
        "start_date_utc": format_utc_z(start_date_utc) if start_date_utc else None,
        "end_date_utc": format_utc_z(end_date_utc) if end_date_utc else None,
        "join_strategy": join_strategy,
        "input_mode": input_mode,
        "input_path": _portable_ref(str(input_path)),
        "metadata_path": _portable_ref(str(metadata_path)),
        "decisions_path": _portable_ref(str(decisions_path)) if decisions_path is not None else None,
        "policy_version": POLICY_VERSION,
        "spark_master": master,
        "shuffle_partitions": int(shuf),
    }

    results_payload = {
        "task_id": "S02",
        "run_id": run_id,
        "dataset_version": dataset_version,
        "effective_config": effective_config,
        "row_counts": {
            "traffic_windows": len(tw_rows),
            "quality_windows": len(qw_rows),
            "discrepancy_rows": len(disc_rows),
        },
        "benchmarks": {
            "broadcast_join_seconds": bcast_bench["elapsed_seconds"],
            "sort_merge_join_seconds": smj_bench["elapsed_seconds"],
            "cache_total_seconds": cache_bench["total_elapsed_seconds"],
        },
        "checks": checks,
        "metrics": [
            {"name": "traffic_windows_rows", "value": len(tw_rows), "unit": "rows", "sample_count": len(tw_rows)},
            {"name": "quality_windows_rows", "value": len(qw_rows), "unit": "rows", "sample_count": len(qw_rows)},
            {"name": "broadcast_join_seconds", "value": bcast_bench["elapsed_seconds"], "unit": "seconds", "sample_count": bcast_bench["row_count"]},
            {"name": "sort_merge_join_seconds", "value": smj_bench["elapsed_seconds"], "unit": "seconds", "sample_count": smj_bench["row_count"]},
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

    manifest_payload = {
        "task_id": "S02",
        "run_id": run_id,
        "git_sha": git_sha,
        "command": "python -m freewaypulse.batch.job " + " ".join(sys.argv[1:]),
        "started_at_utc": started_at,
        "environment": {
            "python_version": sys.version.split()[0],
            "platform": sys.platform,
            "spark_master": master,
        },
        "input_hashes": input_hashes,
        "config_hash": hashlib.sha256(json.dumps(effective_config, sort_keys=True).encode("utf-8")).hexdigest(),
        "seed": None,
        "status": status,
        "input_generation": input_generation,
        "output_refs": [
            _portable_ref(p)
            for p in [*tw_refs, *qw_refs, str(results_path), str(plans_path), str(discrepancy_path), str(diagnostic_path)]
        ],
        "limitations": [
            "Fixture-level S02 evidence uses synthetic portal_v1 fixtures on Spark local[2]; live HDFS/MongoDB publication via P01 and full-scale D03 runs belong to integrated acceptance (I02/P02/E02).",
            "D01 weather feasibility currently recommends traffic-only fallback pending lead approval; causal weather join is verified on ml_weather_v2.json fixtures and defaults safely to traffic-only when weather is unavailable.",
        ],
    }
    manifest_path = reports_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest_payload, indent=2), encoding="utf-8")

    return {
        "status": status,
        "traffic_windows_count": len(tw_rows),
        "quality_windows_count": len(qw_rows),
        "results_path": str(results_path),
        "manifest_path": str(manifest_path),
        "plans_path": str(plans_path),
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="S02: Historical Spark batch recomputation and reconciliation.")
    parser.add_argument("--config", required=True, help="Path to S02 batch JSON configuration file.")
    args = parser.parse_args(argv)

    config_path = _expand_path(args.config)
    config = json.loads(config_path.read_text(encoding="utf-8"))
    for key in ("root_dir", "dataset_version", "input_path", "metadata_path"):
        if key not in config:
            print(f"Missing required config key: {key}", file=sys.stderr)
            return 2

    repo_root = Path(__file__).resolve().parents[3]
    summary = run_batch_job(config, repo_root)
    print(json.dumps(summary, indent=2))
    return 0 if summary["status"] == "passed" else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
