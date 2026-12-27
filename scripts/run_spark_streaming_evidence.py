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
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

REPO_ROOT = Path(__file__).resolve().parents[1]
OUT_PATH = REPO_ROOT / "reports" / "S03" / "spark_streaming_results.json"


def _build_window_df(spark: SparkSession, src_dir: Path, schema: StructType):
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


def _run_mode_experiment(spark: SparkSession) -> dict:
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
    t_start = time.perf_counter()
    spark = (
        SparkSession.builder.appName("freewaypulse-s03-streaming-evidence")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        spark_version = spark.version
        modes = _run_mode_experiment(spark)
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
    if not (payload["unittest"]["passed"] and payload["checkpoint_restart_verified"]):
        sys.exit(1)


if __name__ == "__main__":
    main()
