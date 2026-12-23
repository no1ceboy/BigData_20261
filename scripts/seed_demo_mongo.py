"""Populate MongoDB serving collections from the synthetic-phase03 fixture pipeline.

Runs S01 validation, A01 station/quality aggregation, and A02/A03 v2 predictions
on ``tests/fixtures/portal_v1`` and upserts the resulting documents into MongoDB
so the I03 Streamlit dashboard can display real pipeline outputs.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path

from pymongo import MongoClient

from freewaypulse.analytics.features import build_feature_row, persistence_speed_baseline
from freewaypulse.analytics.models import build_v2_prediction_doc
from freewaypulse.analytics.portal_conditions import station_window
from freewaypulse.config import ROOT
from freewaypulse.integration import _load_metadata_index, validate_and_enrich_events
from freewaypulse.producer.portal import build_canonical_transport_event


def main() -> None:
    uri = os.environ.get("MONGODB_URI", "mongodb://localhost:27017")
    db_name = os.environ.get("MONGODB_DATABASE", "freewaypulse")
    dataset_id = os.environ.get("DATASET_VERSION", "synthetic-phase03")

    fixture_dir = ROOT / "tests" / "fixtures" / "portal_v1"
    cases = json.loads((fixture_dir / "cases.json").read_text(encoding="utf-8"))
    metadata = _load_metadata_index(fixture_dir / "metadata.json")

    canonical = [
        build_canonical_transport_event(json.dumps(c["raw"]), raw_ref=f"cases.json#row={i}")
        for i, c in enumerate(cases)
    ]
    s01 = validate_and_enrich_events(canonical, metadata)
    silver = s01["silver_rows"]

    client = MongoClient(uri, serverSelectionTimeoutMS=5000)
    db = client[db_name]

    # 1. traffic_windows & quality_windows for station 42 across available 5-min slots
    expected_42 = ["portal:detector:9001", "portal:detector:9002"]
    slots = sorted({r["event_time_utc"] for r in silver if r.get("station_key") == "portal:freeway:42"})
    traffic_count = quality_count = 0
    for idx, slot_iso in enumerate(slots):
        slot_dt = datetime.fromisoformat(slot_iso.replace("Z", "+00:00"))
        trusted = [
            r for r in silver
            if r.get("station_key") == "portal:freeway:42"
            and r["event_time_utc"] == slot_iso
            and r.get("trusted_analytics_eligible", True)
        ]
        all_slot = [
            r for r in silver
            if r.get("station_key") == "portal:freeway:42"
            and r["event_time_utc"] == slot_iso
        ]
        win = station_window(trusted, expected_42) if trusted else {
            "expected_detector_count": 2,
            "received_detector_count": 0,
            "usable_speed_count": 0,
            "mean_speed_mph": None,
            "mean_occupancy_pct": None,
            "coverage": 0.0,
            "traffic_state": "unknown",
        }
        has_conflict = any("conflicting_revision" in r.get("quality_flags", []) for r in all_slot)
        t_id = f"{dataset_id}|portal:freeway:42|{slot_iso}|300|quality-v1"
        db["traffic_windows"].replace_one(
            {"_id": t_id},
            {
                "_id": t_id,
                "dataset_id": dataset_id,
                "entity_key": "portal:freeway:42",
                "window_start_utc": slot_dt,
                "mean_speed_mph": win["mean_speed_mph"],
                "mean_occupancy_pct": win["mean_occupancy_pct"],
                "coverage": win["coverage"],
                "traffic_state": win["traffic_state"] or "unknown",
                "persistent_congestion": (win["mean_speed_mph"] is not None and win["mean_speed_mph"] < 40.0),
                "layer": "batch" if idx % 2 == 0 else "stream",
                "revision": 1,
                "pending_correction": has_conflict,
                "run_id": "seed-demo-1",
            },
            upsert=True,
        )
        traffic_count += 1

        inv_occ = sum(1 for r in all_slot if "invalid_occupancy" in r.get("quality_flags", []))
        inc_cnt = sum(1 for r in all_slot if "incomplete_readings" in r.get("quality_flags", []))
        conf_cnt = sum(1 for r in all_slot if "conflicting_revision" in r.get("quality_flags", []))
        db["quality_windows"].replace_one(
            {"_id": t_id},
            {
                "_id": t_id,
                "dataset_id": dataset_id,
                "entity_key": "portal:freeway:42",
                "window_start_utc": slot_dt,
                "expected_record_count": 2,
                "received_record_count": len(all_slot),
                "usable_speed_count": win["usable_speed_count"],
                "missing_record_count": max(0, 2 - len(all_slot)),
                "invalid_occupancy_count": inv_occ,
                "incomplete_readings_count": inc_cnt,
                "conflicting_event_count": conf_cnt,
                "coverage": win["coverage"],
                "layer": "batch" if idx % 2 == 0 else "stream",
            },
            upsert=True,
        )
        quality_count += 1

    # 2. v2 predictions (speed_15m & onset_15m) for detector 9001
    issuance_iso = "2026-11-02T08:15:00Z"
    feat = build_feature_row("portal:detector:9001", issuance_iso, silver, dataset_version=dataset_id)
    pred_mph = persistence_speed_baseline(feat) or 55.0
    speed_doc = build_v2_prediction_doc(
        feat, "speed_15m", "speed-persistence-v1", "seed-demo-1",
        prediction_mph=pred_mph, weather_fallback_used=True, emission_delay_seconds=0.4,
    )
    onset_doc = build_v2_prediction_doc(
        feat, "onset_15m", "onset-rate-v1", "seed-demo-1",
        onset_probability=0.35, decision_threshold=0.5, weather_fallback_used=True, emission_delay_seconds=0.4,
    )
    for d in (speed_doc, onset_doc):
        d["issuance_time_utc"] = datetime.fromisoformat(d["issuance_time_utc"].replace("Z", "+00:00"))
        db["predictions"].replace_one({"_id": d["_id"]}, d, upsert=True)

    # 3. system_status
    now_utc = datetime.now(timezone.utc)
    replay_utc = datetime(2026, 11, 2, 8, 25, tzinfo=timezone.utc)
    for comp, lag in [("kafka", 0), ("spark_streaming", None), ("mongodb", None)]:
        sid = f"{dataset_id}|{comp}"
        db["system_status"].replace_one(
            {"_id": sid},
            {
                "_id": sid,
                "dataset_id": dataset_id,
                "component": comp,
                "status": "healthy",
                "replay_event_time_utc": replay_utc,
                "observed_at_utc": now_utc,
                "kafka_lag": lag,
                "last_success_utc": replay_utc,
                "error_count": 0,
                "details": "Seeded from synthetic-phase03 fixture pipeline",
            },
            upsert=True,
        )

    print(json.dumps({
        "database": db_name,
        "dataset_id": dataset_id,
        "traffic_windows": traffic_count,
        "quality_windows": quality_count,
        "predictions": 2,
        "system_status": 3,
    }))


if __name__ == "__main__":
    main()
