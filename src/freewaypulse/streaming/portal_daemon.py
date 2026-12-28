"""Continuous PORTAL v1 Spark Structured Streaming daemon (Speed Layer -> P01 MongoDB).

Connects:
    Kafka (freewaypulse.portal.events.v1, failOnDataLoss=true) or JSON file stream
      -> S01 canonical validation & quality-v1 usable-field projection
      -> 10-minute event-time watermark + revision deduplication + 5-min window agg
      -> foreachBatch idempotent P01 MongoDB upsert (layer="stream", rank=0 < batch=1)
      -> system_status heartbeat + liveness/readiness health file + SIGTERM graceful stop

Run via:
    python -m freewaypulse.streaming.portal_daemon --config <daemon.json>
    python -m freewaypulse.streaming.portal_daemon   # configured via environment variables
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import signal
import sys
import threading
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence

from freewaypulse.storage.identity import canonical, digest
from freewaypulse.storage.schema import normalize as p01_normalize
from freewaypulse.streaming.portal_streaming import (
    _speed_state,
    build_portal_kafka_source,
    build_portal_window_agg_stream_df,
)
from freewaypulse.streaming.portal_validation import (
    QUALITY_POLICY_VERSION,
    RESOLUTION_SECONDS,
    format_utc_z,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("freewaypulse.streaming.portal_daemon")

DEFAULT_HEALTH_FILE = "/tmp/freewaypulse-streaming-healthy"


@dataclass(frozen=True)
class PortalDaemonConfig:
    """Externalized runtime configuration for the PORTAL streaming daemon."""

    dataset_version: str
    run_id: str
    source: str  # "kafka" or "file"
    kafka_bootstrap_servers: str
    kafka_topic: str
    starting_offsets: str
    max_offsets_per_trigger: int
    file_source_dir: Optional[str]
    watermark: str
    output_mode: str  # "update" or "append"
    trigger_mode: str  # "processing_time" or "available_now"
    trigger_interval: str
    checkpoint_location: str
    mongodb_uri: str
    mongodb_database: str
    spark_master: str
    shuffle_partitions: int
    health_file: str
    include_kafka_package: bool
    timeout_seconds: int


def load_daemon_config(config_path: Optional[Path] = None, env: Optional[Mapping[str, str]] = None) -> PortalDaemonConfig:
    """Load daemon configuration from optional JSON file with environment-variable fallback."""
    environ = env if env is not None else os.environ
    raw: Dict[str, Any] = {}
    if config_path is not None:
        raw = json.loads(config_path.read_text(encoding="utf-8-sig"))
        if not isinstance(raw, dict):
            raise ValueError("Daemon config must be a JSON object")

    def _get(key: str, env_key: str, default: Any) -> Any:
        if key in raw and raw[key] is not None:
            return raw[key]
        val = environ.get(env_key)
        return val if val not in (None, "") else default

    source = str(_get("source", "STREAM_SOURCE", "kafka")).strip().lower()
    if source not in ("kafka", "file"):
        raise ValueError(f"Unsupported stream source: {source!r} (expected 'kafka' or 'file')")

    output_mode = str(_get("output_mode", "STREAM_OUTPUT_MODE", "update")).strip().lower()
    if output_mode not in ("update", "append"):
        raise ValueError(f"Unsupported daemon output_mode: {output_mode!r} (expected 'update' or 'append')")

    trigger_mode = str(_get("trigger_mode", "STREAM_TRIGGER_MODE", "processing_time")).strip().lower()
    if trigger_mode not in ("processing_time", "available_now"):
        raise ValueError(f"Unsupported trigger_mode: {trigger_mode!r}")

    dataset_version = str(_get("dataset_version", "DATASET_VERSION", "portal-2025-jun-nov")).strip()
    run_id = str(_get("run_id", "STREAM_RUN_ID", f"stream-daemon-{dataset_version}")).strip()
    checkpoint_root = str(_get("checkpoint_location", "CHECKPOINT_ROOT", f"/var/lib/freewaypulse/checkpoints/{run_id}")).strip()

    return PortalDaemonConfig(
        dataset_version=dataset_version,
        run_id=run_id,
        source=source,
        kafka_bootstrap_servers=str(_get("kafka_bootstrap_servers", "KAFKA_BOOTSTRAP_SERVERS", "freewaypulse-kafka:9092")),
        kafka_topic=str(_get("kafka_topic", "KAFKA_TOPIC", "freewaypulse.portal.events.v1")),
        starting_offsets=str(_get("starting_offsets", "KAFKA_STARTING_OFFSETS", "earliest")),
        max_offsets_per_trigger=int(_get("max_offsets_per_trigger", "MAX_OFFSETS_PER_TRIGGER", 5000)),
        file_source_dir=raw.get("file_source_dir") or environ.get("STREAM_FILE_SOURCE_DIR"),
        watermark=str(_get("watermark", "SPARK_WATERMARK", "10 minutes")),
        output_mode=output_mode,
        trigger_mode=trigger_mode,
        trigger_interval=str(_get("trigger_interval", "STREAM_TRIGGER_INTERVAL", "5 seconds")),
        checkpoint_location=checkpoint_root,
        mongodb_uri=str(_get("mongodb_uri", "MONGODB_URI", "")),
        mongodb_database=str(_get("mongodb_database", "MONGODB_DATABASE", "freewaypulse")),
        spark_master=str(_get("spark_master", "SPARK_MASTER", "local[2]")),
        shuffle_partitions=int(_get("shuffle_partitions", "SPARK_SHUFFLE_PARTITIONS", 2)),
        health_file=str(_get("health_file", "STREAM_HEALTH_FILE", DEFAULT_HEALTH_FILE)),
        include_kafka_package=str(_get("include_kafka_package", "INCLUDE_KAFKA_PACKAGE", "true")).lower() in ("true", "1", "yes"),
        timeout_seconds=int(_get("timeout_seconds", "STREAM_TIMEOUT_SECONDS", 0)),
    )


def build_p01_stream_window_doc(
    row: Mapping[str, Any],
    *,
    dataset_id: str,
    run_id: str,
    revision: int,
    updated_at_utc: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Convert one aggregated Spark window row into a P01-valid ``traffic_windows`` doc."""
    now_utc = (updated_at_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    win_start = row["window_start_utc"]
    win_end = row["window_end_utc"]
    if isinstance(win_start, datetime) and win_start.tzinfo is None:
        win_start = win_start.replace(tzinfo=timezone.utc)
    if isinstance(win_end, datetime) and win_end.tzinfo is None:
        win_end = win_end.replace(tzinfo=timezone.utc)

    entity_key = str(row["entity_key"])
    mean_speed = None if row.get("mean_speed_mph") is None else float(row["mean_speed_mph"])
    mean_occ = None if row.get("mean_occupancy_pct") is None else float(row["mean_occupancy_pct"])
    usable_count = int(row.get("usable_speed_count") or 0)
    received_count = max(usable_count, int(row.get("received_record_count") or usable_count))
    # Detector-level windows have expected=1 when entity_key is a single detector; station membership stays null unless verified.
    is_detector = entity_key.startswith("portal:detector:")
    expected_count = 1 if is_detector else None
    coverage = min(1.0, usable_count / expected_count) if expected_count else None
    traffic_state = _speed_state(mean_speed, coverage) if is_detector else "UNKNOWN"
    if mean_speed is None:
        usable_count = 0
        traffic_state = "UNKNOWN"

    start_iso = format_utc_z(win_start) if isinstance(win_start, datetime) else str(win_start)
    doc = {
        "_id": f"{dataset_id}|{entity_key}|{start_iso}|{RESOLUTION_SECONDS}|{QUALITY_POLICY_VERSION}",
        "dataset_id": dataset_id,
        "entity_key": entity_key,
        "window_start_utc": win_start,
        "window_end_utc": win_end,
        "window_seconds": RESOLUTION_SECONDS,
        "policy_version": QUALITY_POLICY_VERSION,
        "layer": "stream",
        "revision": int(revision),
        "run_id": run_id,
        "updated_at_utc": now_utc,
        "tombstone": False,
        "mean_speed_mph": mean_speed,
        "mean_occupancy_pct": mean_occ,
        "expected_detector_count": expected_count,
        "received_detector_count": received_count,
        "usable_speed_count": usable_count,
        "coverage": coverage,
        "traffic_state": traffic_state,
        "persistent_congestion": None,
    }
    normalized, _ = p01_normalize("traffic_windows", doc, dataset_id)
    return normalized


class IdempotentStreamMongoSink:
    """Idempotent MongoDB writer for streaming micro-batches respecting ``batch > stream``.

    Enforces single-document CAS precedence:
    - Never overwrites an existing ``layer == "batch"`` document (returns ``"stale"``).
    - Never overwrites a higher streaming ``revision`` (returns ``"stale"``).
    - Same ``(layer="stream", revision)`` with matching ``semantic_sha256`` returns ``"retry"``.
    - Publishes ``system_status`` heartbeat for ``component="spark_streaming"``.
    """

    def __init__(self, database: Any, dataset_id: str, run_id: str) -> None:
        self.db = database
        self.dataset_id = dataset_id
        self.run_id = run_id

    def upsert_stream_window(self, doc: Mapping[str, Any]) -> str:
        col = self.db["traffic_windows"]
        key = str(doc["_id"])
        rev = int(doc["revision"])
        semantic_sha = digest(
            {k: v for k, v in doc.items() if k not in {"_id", "updated_at_utc", "run_id", "layer", "revision"}}
        )
        incoming = {
            **dict(doc),
            "kind": "aggregate",
            "layer": "stream",
            "revision": rev,
            "run_id": self.run_id,
            "semantic_sha256": semantic_sha,
            "pending_correction": False,
        }

        existing = col.find_one({"_id": key})
        if existing is None:
            col.insert_one(incoming)
            return "accepted"

        if existing.get("layer") == "batch":
            return "stale"

        old_rev = int(existing.get("revision", 0))
        if rev < old_rev:
            return "stale"
        if rev == old_rev:
            return "retry" if existing.get("semantic_sha256") == semantic_sha else "conflict"

        res = col.update_one(
            {"_id": key, "layer": {"$ne": "batch"}, "revision": old_rev},
            {"$set": incoming},
        )
        return "accepted" if res.modified_count == 1 else "stale"

    def write_batch(
        self,
        rows: Iterable[Mapping[str, Any]],
        *,
        batch_id: int,
        now_utc: Optional[datetime] = None,
    ) -> Dict[str, Any]:
        ts = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
        revision = max(1, int(batch_id) + 1)
        counts = {"accepted": 0, "retry": 0, "stale": 0, "conflict": 0}
        max_replay_ts: Optional[datetime] = None

        for row in rows:
            doc = build_p01_stream_window_doc(
                row,
                dataset_id=self.dataset_id,
                run_id=self.run_id,
                revision=revision,
                updated_at_utc=ts,
            )
            outcome = self.upsert_stream_window(doc)
            counts[outcome] = counts.get(outcome, 0) + 1
            win_start = doc["window_start_utc"]
            if isinstance(win_start, datetime) and (max_replay_ts is None or win_start > max_replay_ts):
                max_replay_ts = win_start

        self.write_heartbeat(
            status="healthy",
            replay_event_time_utc=max_replay_ts,
            error_count=counts["conflict"],
            details=f"batch_id={batch_id} outcomes={json.dumps(counts, sort_keys=True)}",
            now_utc=ts,
        )
        return {"batch_id": batch_id, "revision": revision, "counts": counts}

    def write_heartbeat(
        self,
        *,
        status: str,
        replay_event_time_utc: Optional[datetime] = None,
        error_count: int = 0,
        details: str = "",
        now_utc: Optional[datetime] = None,
    ) -> None:
        ts = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
        key = f"{self.dataset_id}|spark_streaming"
        update_doc = {
            "dataset_id": self.dataset_id,
            "component": "spark_streaming",
            "status": status,
            "observed_at_utc": ts,
            "last_success_utc": ts if status == "healthy" else None,
            "replay_event_time_utc": replay_event_time_utc,
            "kafka_lag": None,
            "error_count": int(error_count),
            "details": details,
        }
        self.db["system_status"].update_one({"_id": key}, {"$set": update_doc}, upsert=True)


def _touch_health_file(path_str: str, payload: Mapping[str, Any]) -> None:
    if not path_str:
        return
    p = Path(path_str)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(canonical(dict(payload)) + b"\n")


def _remove_health_file(path_str: str) -> None:
    if not path_str:
        return
    try:
        Path(path_str).unlink(missing_ok=True)
    except OSError:
        pass


def build_portal_daemon_stream_df(spark: Any, cfg: PortalDaemonConfig) -> Any:
    """Build the PORTAL v1 streaming DataFrame from Kafka or JSON files into 5-min windows."""
    from pyspark.sql import functions as F
    from freewaypulse.streaming.schema import PORTAL_CANONICAL_TRANSPORT_SCHEMA

    if cfg.source == "kafka":
        raw_kafka = build_portal_kafka_source(
            spark,
            bootstrap_servers=cfg.kafka_bootstrap_servers,
            topic=cfg.kafka_topic,
            starting_offsets=cfg.starting_offsets,
            max_offsets_per_trigger=cfg.max_offsets_per_trigger,
        )
        parsed = (
            raw_kafka.select(F.from_json(F.col("value").cast("string"), PORTAL_CANONICAL_TRANSPORT_SCHEMA).alias("e"))
            .where(F.col("e").isNotNull())
            .select("e.*")
        )
    else:
        if not cfg.file_source_dir:
            raise ValueError("file_source_dir is required when source='file'")
        parsed = spark.readStream.schema(PORTAL_CANONICAL_TRANSPORT_SCHEMA).json(cfg.file_source_dir)

    # Apply quality-v1 usable bounds without mutating raw fields
    silver_like = (
        parsed.withColumn("station_key", F.lit(None).cast("string"))
        .withColumn(
            "usable_speed_mph",
            F.when((F.col("speed_mph") >= 0.0) & (F.col("speed_mph") <= 120.0), F.col("speed_mph")),
        )
        .withColumn(
            "usable_occupancy_pct",
            F.when((F.col("occupancy_pct") >= 0.0) & (F.col("occupancy_pct") <= 100.0), F.col("occupancy_pct")),
        )
        .withColumn("trusted_analytics_eligible", F.col("usable_speed_mph").isNotNull())
    )
    return build_portal_window_agg_stream_df(silver_like, watermark=cfg.watermark)


def run_daemon(
    cfg: PortalDaemonConfig,
    *,
    sink_factory: Optional[Callable[[], IdempotentStreamMongoSink]] = None,
) -> int:
    """Run the PORTAL v1 streaming daemon until SIGTERM/SIGINT, timeout, or availableNow completion."""
    from pyspark.sql import SparkSession

    stop_event = threading.Event()

    def _handle_stop(signum: int, _frame: object) -> None:
        logger.info("Received signal %d; stopping PORTAL streaming daemon cleanly...", signum)
        stop_event.set()

    prev_sigterm = signal.getsignal(signal.SIGTERM) if hasattr(signal, "SIGTERM") else None
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_stop)

    builder = (
        SparkSession.builder.appName(f"freewaypulse-portal-daemon-{cfg.run_id}")
        .master(cfg.spark_master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
        .config("spark.ui.enabled", "false")
    )
    if cfg.source == "kafka" and cfg.include_kafka_package:
        builder = builder.config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    mongo_client = None
    sink: Optional[IdempotentStreamMongoSink] = None
    if sink_factory is not None:
        sink = sink_factory()
    elif cfg.mongodb_uri:
        from pymongo import MongoClient

        mongo_client = MongoClient(cfg.mongodb_uri, serverSelectionTimeoutMS=10000)
        sink = IdempotentStreamMongoSink(mongo_client[cfg.mongodb_database], cfg.dataset_version, cfg.run_id)

    def _foreach_batch(batch_df: Any, batch_id: int) -> None:
        rows = [r.asDict(recursive=True) for r in batch_df.collect()]
        now_utc = datetime.now(timezone.utc)
        if sink is not None:
            summary = sink.write_batch(rows, batch_id=batch_id, now_utc=now_utc)
            logger.info("Published micro-batch %s", summary)
        else:
            logger.info("Processed micro-batch %d (%d windows, no MongoDB sink configured)", batch_id, len(rows))
        _touch_health_file(
            cfg.health_file,
            {
                "status": "healthy",
                "run_id": cfg.run_id,
                "dataset_version": cfg.dataset_version,
                "last_batch_id": int(batch_id),
                "windows": len(rows),
                "updated_at_utc": format_utc_z(now_utc),
            },
        )

    query = None
    try:
        agg_df = build_portal_daemon_stream_df(spark, cfg)
        writer = (
            agg_df.writeStream.outputMode(cfg.output_mode)
            .option("checkpointLocation", cfg.checkpoint_location)
            .foreachBatch(_foreach_batch)
        )
        if cfg.trigger_mode == "available_now":
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime=cfg.trigger_interval)

        query = writer.start()
        _touch_health_file(
            cfg.health_file,
            {
                "status": "starting",
                "run_id": cfg.run_id,
                "dataset_version": cfg.dataset_version,
                "query_id": str(query.id),
                "updated_at_utc": format_utc_z(datetime.now(timezone.utc)),
            },
        )
        logger.info("PORTAL streaming daemon started (query_id=%s, mode=%s, source=%s)", query.id, cfg.output_mode, cfg.source)

        started_monotonic = datetime.now(timezone.utc).timestamp()
        while query.isActive:
            if stop_event.is_set():
                query.stop()
                return 0
            if query.exception():
                logger.error("Streaming query failed: %s", query.exception())
                return 1
            if cfg.timeout_seconds > 0 and (datetime.now(timezone.utc).timestamp() - started_monotonic) >= cfg.timeout_seconds:
                logger.info("Reached configured timeout (%ds); stopping daemon.", cfg.timeout_seconds)
                query.stop()
                return 0
            stop_event.wait(timeout=2.0)

        if query.exception():
            logger.error("Streaming query exited with exception: %s", query.exception())
            return 1
        return 0
    except KeyboardInterrupt:
        logger.info("Interrupted by user; stopping daemon.")
        if query is not None and query.isActive:
            query.stop()
        return 130
    finally:
        _remove_health_file(cfg.health_file)
        if prev_sigterm is not None and hasattr(signal, "SIGTERM"):
            signal.signal(signal.SIGTERM, prev_sigterm)
        if mongo_client is not None:
            mongo_client.close()
        spark.stop()


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Continuous PORTAL v1 Spark Structured Streaming daemon.")
    parser.add_argument("--config", type=Path, default=None, help="Optional JSON configuration file.")
    args = parser.parse_args(argv)
    cfg = load_daemon_config(args.config)
    return run_daemon(cfg)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
