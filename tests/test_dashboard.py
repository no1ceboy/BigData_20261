"""Unit tests for I03 dashboard repository and view formatters."""

from datetime import datetime, timezone
import json
import pytest

from freewaypulse.dashboard.app import (
    _format_compact_count,
    build_condition_rows,
    build_onset_warning_rows,
    build_quality_rows,
    build_readable_condition_rows,
    build_speed_forecast_rows,
    build_system_health_rows,
    format_entity_label,
    load_dashboard_config,
    summarize_conditions,
    summarize_quality,
)
from freewaypulse.dashboard.repository import (
    DEFAULT_PAGE_LIMIT,
    DashboardRepository,
    format_metric,
    format_onset_probability,
)


class InMemoryCollection:
    def __init__(self, docs):
        self.docs = docs

    def find(self, query):
        matched = []
        for doc in self.docs:
            ok = True
            for key, cond in query.items():
                val = doc.get(key)
                if isinstance(cond, dict):
                    if "$gte" in cond and (val is None or val < cond["$gte"]):
                        ok = False
                    if "$lte" in cond and (val is None or val > cond["$lte"]):
                        ok = False
                    if "$lt" in cond and (val is None or val >= cond["$lt"]):
                        ok = False
                elif val != cond:
                    ok = False
            if ok:
                matched.append(doc)
        return matched


def _sample_db():
    t0 = datetime(2026, 11, 2, 8, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 11, 2, 8, 5, tzinfo=timezone.utc)
    t2 = datetime(2026, 11, 2, 8, 15, tzinfo=timezone.utc)
    return {
        "traffic_windows": InMemoryCollection([
            {
                "dataset_id": "synthetic-phase03",
                "entity_key": "portal:freeway:1",
                "window_start_utc": t0,
                "mean_speed_mph": 60.0,
                "mean_occupancy_pct": 5.0,
                "coverage": 1.0,
                "traffic_state": "free",
                "persistent_congestion": False,
                "layer": "stream",
                "revision": 1,
                "pending_correction": True,
                "run_id": "r1",
            },
            {
                "dataset_id": "synthetic-phase03",
                "entity_key": "portal:freeway:1",
                "window_start_utc": t1,
                "mean_speed_mph": None,  # missing -> unavailable, never 0
                "mean_occupancy_pct": None,
                "coverage": None,
                "traffic_state": "unknown",
                "persistent_congestion": None,
                "layer": "batch",
                "revision": 2,
                "pending_correction": False,
                "run_id": "r2",
            },
        ]),
        "quality_windows": InMemoryCollection([
            {
                "dataset_id": "synthetic-phase03",
                "entity_key": "portal:freeway:1",
                "window_start_utc": t0,
                "expected_record_count": None,
                "received_record_count": 2,
                "usable_speed_count": 1,
                "missing_record_count": None,
                "invalid_occupancy_count": 1,
                "incomplete_readings_count": 0,
                "conflicting_event_count": 1,
                "coverage": None,
                "layer": "stream",
            }
        ]),
        "predictions": InMemoryCollection([
            {
                "dataset_version": "synthetic-phase03",
                "detector_key": "portal:detector:9001",
                "issuance_time_utc": t1,
                "target_interval_start_utc": t2,
                "prediction_objective": "speed_15m",
                "prediction_scope": "issued",
                "prediction_mph": 54.5,
                "actual_speed_mph": None,
                "model_id": "speed-gbt-v1",
                "weather_fallback_used": True,
                "emission_delay_seconds": 1.2,
            },
            {
                "dataset_version": "synthetic-phase03",
                "detector_key": "portal:detector:9001",
                "issuance_time_utc": t1,
                "target_interval_start_utc": t2,
                "prediction_objective": "speed_15m",
                "prediction_scope": "evaluation:eval-1",
                "prediction_mph": 51.0,
                "actual_speed_mph": 52.0,
                "model_id": "speed-eval-v1",
                "weather_station": "PDX",
                "weather_age_seconds": 300,
                "weather_stale": False,
                "emission_delay_seconds": 0.5,
            },
            {
                "dataset_version": "synthetic-phase03",
                "detector_key": "portal:detector:9001",
                "issuance_time_utc": t1,
                "target_interval_start_utc": t2,
                "prediction_objective": "onset_15m",
                "prediction_scope": "issued",
                "onset_probability": 0.72,
                "decision_threshold": 0.5,
                "warning": True,
                "actual_onset": None,
                "model_id": "onset-lr-v1",
                "weather_status": "unavailable",
            },
        ]),
        "system_status": InMemoryCollection([
            {
                "dataset_id": "synthetic-phase03",
                "component": "kafka",
                "status": "healthy",
                "replay_event_time_utc": t1,
                "observed_at_utc": t2,
                "kafka_lag": None,  # unmeasured -> unavailable, never 0
                "last_success_utc": t1,
                "error_count": 0,
            }
        ]),
    }


def test_null_never_rendered_as_zero_and_onset_is_not_mph():
    assert format_metric(None, "mph") == "unavailable"
    assert format_metric(0, "mph") == "0 mph"
    assert format_onset_probability(0.72) == "72.0%"
    assert "mph" not in format_onset_probability(0.72)


def test_issued_scope_default_and_explicit_evaluation_selector():
    repo = DashboardRepository(_sample_db())
    issued_speed = repo.predictions("synthetic-phase03", objective="speed_15m")
    assert len(issued_speed) == 1
    assert issued_speed[0]["model_id"] == "speed-gbt-v1"

    eval_speed = repo.predictions("synthetic-phase03", objective="speed_15m", evaluation_run_id="eval-1")
    assert len(eval_speed) == 1
    assert eval_speed[0]["model_id"] == "speed-eval-v1"


def test_pagination_bounded_at_1000():
    many = [
        {"dataset_id": "d1", "entity_key": f"e{i}", "window_start_utc": datetime(2026, 11, 2, 8, 0, tzinfo=timezone.utc)}
        for i in range(1200)
    ]
    repo = DashboardRepository({"traffic_windows": InMemoryCollection(many)})
    rows = repo.current_conditions("d1", limit=5000)
    assert len(rows) == DEFAULT_PAGE_LIMIT


def test_all_six_view_formatters_preserve_contract_labels():
    repo = DashboardRepository(_sample_db())
    cond_rows = build_condition_rows(repo.current_conditions("synthetic-phase03"))
    assert cond_rows[0]["mean_speed"] == "unavailable"
    assert cond_rows[1]["pending_correction"] is True

    qual_rows = build_quality_rows(repo.quality("synthetic-phase03"))
    assert qual_rows[0]["expected_records"] == "unavailable"
    assert qual_rows[0]["missing_records"] == "unavailable"

    speed_rows = build_speed_forecast_rows(repo.predictions("synthetic-phase03", objective="speed_15m"))
    assert speed_rows[0]["actual_speed"] == "unevaluated"
    assert "fallback" in speed_rows[0]["weather"]

    onset_rows = build_onset_warning_rows(repo.predictions("synthetic-phase03", objective="onset_15m"))
    assert onset_rows[0]["onset_probability"] == "72.0%"
    assert onset_rows[0]["actual_onset"] == "unevaluated"

    health_rows = build_system_health_rows(repo.system_status("synthetic-phase03"))
    assert health_rows[0]["kafka_lag"] == "unavailable"


def test_dashboard_config_rejects_over_1000_page_limit(tmp_path):
    cfg_file = tmp_path / "dash.json"
    cfg_file.write_text(json.dumps({"page_limit": 2000}), encoding="utf-8")
    with pytest.raises(ValueError, match="page_limit"):
        load_dashboard_config(cfg_file)


def test_ui_helpers_format_labels_and_summarize_without_faking_zeros():
    assert format_entity_label("portal:detector:100927") == "Detector #100927"
    assert format_entity_label("portal:freeway:42") == "Station #42"
    assert format_entity_label(None) == "Unknown Location"

    repo = DashboardRepository(_sample_db())
    conds = repo.current_conditions("synthetic-phase03")
    summary = summarize_conditions(conds)
    assert summary["entity_count"] == 1
    assert summary["window_count"] == 2
    assert summary["avg_speed_mph"] == 60.0  # missing window excluded, never 0
    assert summary["congested_count"] == 0
    assert summary["batch_count"] == 1
    assert summary["stream_count"] == 1
    assert summary["pending_correction_count"] == 1

    readable = build_readable_condition_rows(conds)
    assert readable[0]["Location"] == "Station #1"
    assert readable[0]["Speed"] == "unavailable"
    assert readable[1]["Review Flag"] == "Pending correction"

    q_sum = summarize_quality(repo.quality("synthetic-phase03"))
    assert q_sum["missing"] is None  # unmeasured stays None, never 0
    assert q_sum["received"] == 2
    assert q_sum["usable_speed"] == 1
    assert q_sum["invalid_occupancy"] == 1
    assert q_sum["conflicts"] == 1

    assert _format_compact_count(0) == "0"
    assert _format_compact_count(6366) == "6366"
    assert _format_compact_count(157429) == "157.4k"
    assert _format_compact_count(4040480) == "4.0M"
