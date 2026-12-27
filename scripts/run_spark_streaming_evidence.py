"""Run real PySpark Structured Streaming evidence (S03) and write JSON report.

Executes inside a Docker image with PySpark 3.5.7 (freewaypulse-app:pinned or
freewaypulse-worker:ops). Verifies:
- Real spark.readStream / writeStream with 10-minute event-time watermarking
- Output modes: append (holds open window, emits once watermark passes),
  update (emits immediately and resumes across checkpoint restart), and complete
- Late-event drop past the 10-minute watermark (07:40 event dropped after 08:02 watermark=07:52)
- unittest suite tests/test_s03_streaming_spark.py

Writes: reports/S03/spark_streaming_results.json
"""

from __future__ import annotations

from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from typing import Any

from freewaypulse.producer.portal import iter_portal_raw_rows

REPO_ROOT = Path(__file__).resolve().parents[1]
OUT_PATH = REPO_ROOT / "reports" / "S03" / "spark_streaming_results.json"


def _build_window_df(spark: Any, src_dir: Path, schema: Any):
    from pyspark.sql import functions as F

    return (
        spark.readStream.schema(schema)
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


def _iter_raw_portal_rows_for_replay() -> tuple[str, Any]:
    """Return (source_label, iterator of parsed dicts) using the best available local PORTAL source."""
    staged = REPO_ROOT / "data" / "runs" / "portal_staged.jsonl"
    if staged.is_file() and staged.stat().st_size > 0:
        def _gen_jsonl():
            with staged.open("r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if line:
                        yield json.loads(line)
        return str(staged.relative_to(REPO_ROOT)).replace("\\", "/"), _gen_jsonl()

    portal_candidates: list[Path] = []
    primary = REPO_ROOT / "data" / "portal" / "portal_data" / "I205N_2025-06_to_2025-11_5min.json"
    if primary.is_file() and primary.stat().st_size > 0:
        portal_candidates.append(primary)
    portal_dir = REPO_ROOT / "data" / "portal" / "portal_data"
    if portal_dir.is_dir():
        for p in sorted(portal_dir.glob("*.json")):
            if p not in portal_candidates and p.stat().st_size > 0:
                portal_candidates.append(p)
    if portal_candidates:
        chosen = portal_candidates[0]
        def _gen_json_array():
            for _, raw_slice in iter_portal_raw_rows(chosen):
                yield json.loads(raw_slice)
        return str(chosen.relative_to(REPO_ROOT)).replace("\\", "/"), _gen_json_array()

    nov_dir = REPO_ROOT / "data" / "portal-i205n-2026-11"
    if nov_dir.is_dir():
        gz_files = sorted(p for p in nov_dir.glob("*.json.gz") if p.stat().st_size > 0)
        if gz_files:
            def _gen_gz():
                for gz_path in gz_files:
                    with gzip.open(gz_path, "rt", encoding="utf-8") as fh:
                        rows = json.load(fh)
                    if isinstance(rows, list):
                        for row in rows:
                            if isinstance(row, dict):
                                yield row
            return str(nov_dir.relative_to(REPO_ROOT)).replace("\\", "/") + "/*.json.gz", _gen_gz()

    return "", None


def _stage_real_portal_microbatches(dest_dir: Path, max_rows: int = 500_000, num_batches: int = 5) -> dict:
    """Collect up to max_rows real PORTAL rows, sort chronologically, and split into sequential NDJSON microbatches."""
    t_stage = time.perf_counter()
    source_label, row_iter = _iter_raw_portal_rows_for_replay()
    if row_iter is None:
        return {"executed": False, "reason": "no local PORTAL data found"}

    records: list[dict] = []
    detectors: set[str] = set()
    usable_speed_rows = 0

    for raw in row_iter:
        if len(records) >= max_rows:
            break
        det_id = raw.get("detector_id")
        st_raw = raw.get("starttime")
        if det_id is None or not isinstance(st_raw, str) or not st_raw.strip():
            continue
        try:
            det_key = f"portal:detector:{int(det_id)}"
            dt = datetime.fromisoformat(st_raw.strip())
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            event_time_utc = dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        except (TypeError, ValueError):
            continue

        speed_val = raw.get("speed")
        usable_speed: float | None = None
        if speed_val is not None:
            try:
                sp = float(speed_val)
                if 0.0 <= sp <= 120.0:
                    usable_speed = sp
                    usable_speed_rows += 1
            except (TypeError, ValueError):
                usable_speed = None

        detectors.add(det_key)
        records.append({
            "detector_key": det_key,
            "event_time_utc": event_time_utc,
            "usable_speed_mph": usable_speed,
        })

    if not records:
        return {"executed": False, "reason": f"no valid rows parsed from {source_label}"}

    # Sort chronologically so Replay Clock advances monotonically across microbatches
    # and valid rows are not erroneously dropped by the 10-minute event-time watermark.
    records.sort(key=lambda r: r["event_time_utc"])

    dest_dir.mkdir(parents=True, exist_ok=True)
    total = len(records)
    n_batches = max(1, min(num_batches, total))
    base_size, rem = divmod(total, n_batches)
    batch_files: list[Path] = []
    offset = 0
    for idx in range(n_batches):
        chunk_size = base_size + (1 if idx < rem else 0)
        chunk = records[offset : offset + chunk_size]
        offset += chunk_size
        batch_path = dest_dir / f"batch_{idx + 1:02d}.json"
        batch_path.write_text(
            "\n".join(json.dumps(r, separators=(",", ":")) for r in chunk) + "\n",
            encoding="utf-8",
        )
        batch_files.append(batch_path)

    return {
        "executed": True,
        "source": source_label,
        "rows_staged": total,
        "usable_speed_rows": usable_speed_rows,
        "distinct_detectors": len(detectors),
        "replay_start_utc": records[0]["event_time_utc"],
        "replay_end_utc": records[-1]["event_time_utc"],
        "batch_files": batch_files,
        "staging_seconds": round(time.perf_counter() - t_stage, 3),
    }


def _run_real_portal_replay(spark: Any, max_rows: int = 500_000, num_batches: int = 5) -> dict:
    """Replay real PORTAL rows across sequential microbatches through PySpark Structured Streaming."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

    schema = StructType([
        StructField("detector_key", StringType(), False),
        StructField("event_time_utc", TimestampType(), False),
        StructField("usable_speed_mph", DoubleType(), True),
    ])

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        stage_dir = root / "stage"
        src_dir = root / "in_real"
        ckpt_dir = root / "ckpt_real"
        src_dir.mkdir(parents=True, exist_ok=True)

        staged = _stage_real_portal_microbatches(stage_dir, max_rows=max_rows, num_batches=num_batches)
        if not staged.get("executed"):
            return staged

        batch_files: list[Path] = staged["batch_files"]
        windows_emitted = 0
        obs_aggregated = 0
        microbatches_executed = 0

        def _count_batch(df: Any, _batch_id: int) -> None:
            nonlocal windows_emitted, obs_aggregated, microbatches_executed
            cnt = df.count()
            if cnt > 0:
                windows_emitted += cnt
                total_obs = df.agg(F.sum("obs_count")).collect()[0][0]
                obs_aggregated += int(total_obs or 0)
                microbatches_executed += 1

        t_stream = time.perf_counter()
        for batch_file in batch_files:
            shutil.move(str(batch_file), str(src_dir / batch_file.name))
            stream_df = _build_window_df(spark, src_dir, schema)
            query = (
                stream_df.writeStream.outputMode("update")
                .option("checkpointLocation", str(ckpt_dir))
                .foreachBatch(_count_batch)
                .trigger(availableNow=True)
                .start()
            )
            query.awaitTermination()
        stream_elapsed = round(time.perf_counter() - t_stream, 3)

        rows_processed = staged["rows_staged"]
        throughput = round(rows_processed / stream_elapsed, 1) if stream_elapsed > 0 else 0.0
        return {
            "executed": True,
            "source": staged["source"],
            "output_mode": "update",
            "watermark": "10 minutes",
            "rows_processed": rows_processed,
            "usable_speed_rows": staged["usable_speed_rows"],
            "distinct_detectors": staged["distinct_detectors"],
            "num_microbatches": len(batch_files),
            "microbatches_executed": microbatches_executed,
            "replay_start_utc": staged["replay_start_utc"],
            "replay_end_utc": staged["replay_end_utc"],
            "windows_emitted": windows_emitted,
            "obs_aggregated": obs_aggregated,
            "staging_seconds": staged["staging_seconds"],
            "stream_elapsed_seconds": stream_elapsed,
            "throughput_rows_per_sec": throughput,
        }


def _run_mode_experiment(spark: Any) -> dict:
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

    schema = StructType([
        StructField("detector_key", StringType(), False),
        StructField("event_time_utc", TimestampType(), False),
        StructField("usable_speed_mph", DoubleType(), True),
    ])

    batch_1 = [
        {"detector_key": "portal:detector:9001", "event_time_utc": "2026-11-02T08:00:00Z", "usable_speed_mph": 60.0},
        {"detector_key": "portal:detector:9001", "event_time_utc": "2026-11-02T08:02:00Z", "usable_speed_mph": 50.0},
    ]
    # Advances watermark to 08:10:00Z (finalizes 08:00-08:05 window) and includes one late event at 07:40:00Z
    # (window [07:40, 07:45) ends before batch 1's 07:52 watermark and must be dropped).
    batch_2 = [
        {"detector_key": "portal:detector:9001", "event_time_utc": "2026-11-02T08:20:00Z", "usable_speed_mph": 42.0},
        {"detector_key": "portal:detector:9001", "event_time_utc": "2026-11-02T07:40:00Z", "usable_speed_mph": 15.0},
    ]

    results: dict = {}
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)

        for mode in ("append", "update", "complete"):
            src_dir = root / f"in_{mode}"
            ckpt_dir = root / f"ckpt_{mode}"
            src_dir.mkdir(parents=True, exist_ok=True)
            (src_dir / "batch_01.json").write_text(
                "\n".join(json.dumps(r) for r in batch_1) + "\n", encoding="utf-8"
            )

            batch1_rows: list[dict] = []
            batch2_rows: list[dict] = []

            def _sink(target: list[dict]):
                def _write(df, _batch_id):
                    for row in df.collect():
                        rec = row.asDict(recursive=True)
                        win = rec.get("win") or {}
                        target.append({
                            "detector_key": rec["detector_key"],
                            "window_start_utc": win["start"].isoformat() if win.get("start") else None,
                            "window_end_utc": win["end"].isoformat() if win.get("end") else None,
                            "mean_speed_mph": float(rec["mean_speed_mph"]) if rec["mean_speed_mph"] is not None else None,
                            "obs_count": int(rec["obs_count"]),
                        })
                return _write

            t0 = time.perf_counter()
            stream_df = _build_window_df(spark, src_dir, schema)
            q1 = (
                stream_df.writeStream.outputMode(mode)
                .option("checkpointLocation", str(ckpt_dir))
                .foreachBatch(_sink(batch1_rows))
                .trigger(availableNow=True)
                .start()
            )
            q1.awaitTermination()

            # Add batch 2 and restart query from the same checkpoint directory.
            (src_dir / "batch_02.json").write_text(
                "\n".join(json.dumps(r) for r in batch_2) + "\n", encoding="utf-8"
            )
            stream_df_restart = _build_window_df(spark, src_dir, schema)
            q2 = (
                stream_df_restart.writeStream.outputMode(mode)
                .option("checkpointLocation", str(ckpt_dir))
                .foreachBatch(_sink(batch2_rows))
                .trigger(availableNow=True)
                .start()
            )
            q2.awaitTermination()
            elapsed = round(time.perf_counter() - t0, 3)

            # In append mode, the 08:00-08:05 window should only finalize after batch 2 pushes the watermark.
            if mode == "append":
                # Spark needs one more trigger after watermark advances past 08:05 to flush finalized state.
                batch3_rows: list[dict] = []
                (src_dir / "batch_03.json").write_text(
                    json.dumps({"detector_key": "portal:detector:9001", "event_time_utc": "2026-11-02T08:25:00Z", "usable_speed_mph": 44.0}) + "\n",
                    encoding="utf-8",
                )
                stream_df_flush = _build_window_df(spark, src_dir, schema)
                q3 = (
                    stream_df_flush.writeStream.outputMode(mode)
                    .option("checkpointLocation", str(ckpt_dir))
                    .foreachBatch(_sink(batch3_rows))
                    .trigger(availableNow=True)
                    .start()
                )
                q3.awaitTermination()
                batch2_rows.extend(batch3_rows)

            all_after_b2 = batch1_rows + batch2_rows
            late_window_emitted = any(
                r["window_start_utc"] and "07:40:00" in r["window_start_utc"] for r in all_after_b2
            )
            finalized_0800 = [
                r for r in batch2_rows if r["window_start_utc"] and "08:00:00" in r["window_start_utc"]
            ]

            results[mode] = {
                "batch1_emitted_rows": len(batch1_rows),
                "after_restart_emitted_rows": len(batch2_rows),
                "late_0740_dropped": not late_window_emitted,
                "elapsed_seconds": elapsed,
            }
            if mode == "append":
                results[mode]["finalized_0800_window_mean_mph"] = (
                    finalized_0800[0]["mean_speed_mph"] if finalized_0800 else None
                )
                results[mode]["finalized_0800_obs_count"] = (
                    finalized_0800[0]["obs_count"] if finalized_0800 else 0
                )

    return results


def _run_unittest() -> dict:
    t0 = time.perf_counter()
    proc = subprocess.run(
        [sys.executable, "-m", "unittest", "-v", "tests/test_s03_streaming_spark.py"],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
    )
    elapsed = round(time.perf_counter() - t0, 3)
    combined = (proc.stdout or "") + "\n" + (proc.stderr or "")
    summary_line = next(
        (line.strip() for line in reversed(combined.splitlines()) if line.startswith("Ran ")),
        "",
    )
    return {
        "passed": proc.returncode == 0,
        "exit_code": proc.returncode,
        "summary": summary_line,
        "elapsed_seconds": elapsed,
    }


def main() -> None:
    from pyspark.sql import SparkSession

    t_start = time.perf_counter()
    spark = (
        SparkSession.builder.appName("freewaypulse-s03-streaming-evidence")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        spark_version = spark.version
        modes = _run_mode_experiment(spark)
        real_replay = _run_real_portal_replay(spark)
    finally:
        spark.stop()

    unit = _run_unittest()

    payload = {
        "task_id": "S03-SPARK",
        "engine": "pyspark-structured-streaming",
        "spark_version": spark_version,
        "watermark": "10 minutes",
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "modes": modes,
        "real_portal_replay": real_replay,
        "append_held_before_watermark": modes["append"]["batch1_emitted_rows"] == 0,
        "append_finalized_after_watermark": modes["append"]["finalized_0800_window_mean_mph"] == 55.0,
        # Spark complete mode retains all historical windows by design; append and update drop past watermark.
        "late_event_dropped": (
            modes["append"]["late_0740_dropped"] and modes["update"]["late_0740_dropped"]
        ),
        "complete_mode_note": "Retains full aggregate state (including late arrivals) per Spark Structured Streaming semantics.",
        "checkpoint_restart_verified": (
            modes["update"]["after_restart_emitted_rows"] >= 1
            and modes["complete"]["after_restart_emitted_rows"] >= 1
            and unit["passed"]
        ),
        "unittest": unit,
        "total_elapsed_seconds": round(time.perf_counter() - t_start, 3),
    }

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(payload, indent=2))
    replay_ok = (not real_replay.get("executed")) or real_replay.get("windows_emitted", 0) > 0
    if not (payload["unittest"]["passed"] and payload["checkpoint_restart_verified"] and replay_ok):
        sys.exit(1)


if __name__ == "__main__":
    main()
