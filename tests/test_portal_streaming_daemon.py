"""Unit tests for the continuous PORTAL v1 Spark Structured Streaming daemon."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import unittest

from freewaypulse.streaming.portal_daemon import (
    IdempotentStreamMongoSink,
    build_p01_stream_window_doc,
    load_daemon_config,
)


class _FakeUpdateResult:
    def __init__(self, modified_count: int) -> None:
        self.modified_count = modified_count


class _FakeCollection:
    def __init__(self) -> None:
        self.docs: dict[str, dict] = {}

    def find_one(self, query: dict) -> dict | None:
        doc = self.docs.get(query["_id"])
        return dict(doc) if doc is not None else None

    def insert_one(self, doc: dict) -> None:
        self.docs[doc["_id"]] = dict(doc)

    def update_one(self, filt: dict, update: dict, upsert: bool = False) -> _FakeUpdateResult:
        key = filt["_id"]
        existing = self.docs.get(key)
        if existing is None:
            if upsert:
                self.docs[key] = {"_id": key, **dict(update.get("$set", {}))}
                return _FakeUpdateResult(1)
            return _FakeUpdateResult(0)

        # Match layer != "batch" and revision check when present
        layer_cond = filt.get("layer")
        if isinstance(layer_cond, dict) and "$ne" in layer_cond:
            if existing.get("layer") == layer_cond["$ne"]:
                return _FakeUpdateResult(0)
        if "revision" in filt and existing.get("revision") != filt["revision"]:
            return _FakeUpdateResult(0)

        merged = dict(existing)
        merged.update(update.get("$set", {}))
        self.docs[key] = merged
        return _FakeUpdateResult(1)


class _FakeDB:
    def __init__(self) -> None:
        self._cols = {
            "traffic_windows": _FakeCollection(),
            "system_status": _FakeCollection(),
        }

    def __getitem__(self, name: str) -> _FakeCollection:
        return self._cols[name]


class PortalStreamingDaemonTest(unittest.TestCase):
    def test_load_daemon_config_defaults_and_json_override(self) -> None:
        cfg_env = load_daemon_config(
            env={
                "DATASET_VERSION": "portal-test",
                "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
                "STREAM_OUTPUT_MODE": "append",
            }
        )
        self.assertEqual(cfg_env.dataset_version, "portal-test")
        self.assertEqual(cfg_env.kafka_bootstrap_servers, "broker:9092")
        self.assertEqual(cfg_env.output_mode, "append")
        self.assertEqual(cfg_env.source, "kafka")

        with tempfile.TemporaryDirectory() as tmp:
            cfg_file = Path(tmp) / "daemon.json"
            cfg_file.write_text(
                json.dumps({
                    "dataset_version": "portal-file-test",
                    "source": "file",
                    "file_source_dir": tmp,
                    "trigger_mode": "available_now",
                    "output_mode": "update",
                }),
                encoding="utf-8",
            )
            cfg_json = load_daemon_config(cfg_file, env={})
            self.assertEqual(cfg_json.source, "file")
            self.assertEqual(cfg_json.trigger_mode, "available_now")
            self.assertEqual(cfg_json.dataset_version, "portal-file-test")

    def test_invalid_daemon_config_rejected(self) -> None:
        with self.assertRaises(ValueError):
            load_daemon_config(env={"STREAM_SOURCE": "unknown"})
        with self.assertRaises(ValueError):
            load_daemon_config(env={"STREAM_OUTPUT_MODE": "complete"})

    def test_build_p01_stream_window_doc_conforms_to_p01_schema(self) -> None:
        row = {
            "entity_key": "portal:detector:9001",
            "window_start_utc": datetime(2026, 11, 2, 8, 0, 0, tzinfo=timezone.utc),
            "window_end_utc": datetime(2026, 11, 2, 8, 5, 0, tzinfo=timezone.utc),
            "mean_speed_mph": 35.0,
            "mean_occupancy_pct": 18.5,
            "usable_speed_count": 1,
            "received_record_count": 1,
        }
        doc = build_p01_stream_window_doc(row, dataset_id="portal-test", run_id="r1", revision=1)
        self.assertEqual(doc["_id"], "portal-test|portal:detector:9001|2026-11-02T08:00:00Z|300|quality-v1")
        self.assertEqual(doc["layer"], "stream")
        self.assertEqual(doc["traffic_state"], "CONGESTED")
        self.assertEqual(doc["coverage"], 1.0)

    def test_idempotent_mongo_sink_enforces_batch_over_stream_and_heartbeat(self) -> None:
        db = _FakeDB()
        sink = IdempotentStreamMongoSink(db, dataset_id="portal-test", run_id="daemon-1")
        t0 = datetime(2026, 11, 2, 8, 0, 0, tzinfo=timezone.utc)
        t1 = datetime(2026, 11, 2, 8, 5, 0, tzinfo=timezone.utc)
        row = {
            "entity_key": "portal:detector:9001",
            "window_start_utc": t0,
            "window_end_utc": t1,
            "mean_speed_mph": 55.0,
            "mean_occupancy_pct": 8.0,
            "usable_speed_count": 1,
            "received_record_count": 1,
        }

        # 1. First write accepted
        s1 = sink.write_batch([row], batch_id=0, now_utc=t1)
        self.assertEqual(s1["counts"]["accepted"], 1)

        # 2. Exact replay of same batch_id is idempotent retry (0 duplicates)
        s2 = sink.write_batch([row], batch_id=0, now_utc=t1)
        self.assertEqual(s2["counts"]["retry"], 1)

        # 3. Newer streaming revision updates provisional window
        row_updated = {**row, "mean_speed_mph": 38.0}
        s3 = sink.write_batch([row_updated], batch_id=1, now_utc=t1)
        self.assertEqual(s3["counts"]["accepted"], 1)
        key = "portal-test|portal:detector:9001|2026-11-02T08:00:00Z|300|quality-v1"
        self.assertEqual(db["traffic_windows"].docs[key]["mean_speed_mph"], 38.0)

        # 4. Once Batch layer finalizes the key, streaming updates MUST be rejected as stale
        db["traffic_windows"].docs[key]["layer"] = "batch"
        db["traffic_windows"].docs[key]["mean_speed_mph"] = 42.0
        s4 = sink.write_batch([{**row, "mean_speed_mph": 20.0}], batch_id=2, now_utc=t1)
        self.assertEqual(s4["counts"]["stale"], 1)
        self.assertEqual(db["traffic_windows"].docs[key]["mean_speed_mph"], 42.0)

        # 5. Heartbeat recorded in system_status
        hb = db["system_status"].docs["portal-test|spark_streaming"]
        self.assertEqual(hb["status"], "healthy")
        self.assertEqual(hb["replay_event_time_utc"], t0)


if __name__ == "__main__":
    unittest.main()
