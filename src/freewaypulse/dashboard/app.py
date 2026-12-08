"""Streamlit serving dashboard for FreewayPulse (Task I03).

Run via:
    streamlit run src/freewaypulse/dashboard/app.py -- --config <dashboard.json>
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

try:
    import streamlit as st
except ImportError:  # pragma: no cover - optional when running headless unit tests
    st = None

from freewaypulse.dashboard.repository import (
    DEFAULT_PAGE_LIMIT,
    DashboardRepository,
    format_metric,
    format_onset_probability,
    serialize_for_export,
)


def load_dashboard_config(config_path: Optional[Path] = None) -> Dict[str, Any]:
    """Load externalized dashboard configuration from JSON and environment variables."""
    raw: Dict[str, Any] = {}
    if config_path is not None:
        raw = json.loads(config_path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError("Dashboard config must be a JSON object")

    dataset_version = raw.get("dataset_version") or os.environ.get("DATASET_VERSION") or "synthetic-phase03"
    mongodb_uri = raw.get("mongodb_uri") or os.environ.get("MONGODB_URI") or ""
    mongodb_database = raw.get("mongodb_database") or os.environ.get("MONGODB_DATABASE") or "freewaypulse"
    page_limit = int(raw.get("page_limit", DEFAULT_PAGE_LIMIT))
    if page_limit <= 0 or page_limit > DEFAULT_PAGE_LIMIT:
        raise ValueError(f"page_limit must be in 1..{DEFAULT_PAGE_LIMIT}")

    return {
        "dataset_version": str(dataset_version),
        "mongodb_uri": str(mongodb_uri),
        "mongodb_database": str(mongodb_database),
        "page_limit": page_limit,
        "freshness_warn_seconds": int(raw.get("freshness_warn_seconds", 600)),
        "evaluation_run_id": raw.get("evaluation_run_id"),
    }


def weather_status_label(doc: Dict[str, Any]) -> str:
    """Describe weather availability, age, stale status and traffic-only fallback."""
    if doc.get("weather_fallback_used") or doc.get("weather_status") == "unavailable":
        return "unavailable (traffic-only fallback)"
    station = doc.get("weather_station") or "unknown_station"
    age = doc.get("weather_age_seconds")
    stale = doc.get("weather_stale", False)
    age_txt = f"{int(age)}s" if age is not None else "unknown age"
    return f"{station} ({age_txt}, {'stale' if stale else 'fresh'})"


def build_condition_rows(docs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    rows = []
    for d in serialize_for_export(docs):
        rows.append({
            "entity_key": d.get("entity_key"),
            "window_start_utc": d.get("window_start_utc"),
            "mean_speed": format_metric(d.get("mean_speed_mph"), "mph"),
            "mean_occupancy": format_metric(d.get("mean_occupancy_pct"), "%"),
            "coverage": format_metric(d.get("coverage")),
            "traffic_state": d.get("traffic_state") or "unknown",
            "persistent_congestion": d.get("persistent_congestion") if d.get("persistent_congestion") is not None else "unavailable",
            "layer": d.get("layer") or "unknown",
            "revision": d.get("revision"),
            "pending_correction": bool(d.get("pending_correction", False)),
            "run_id": d.get("run_id"),
        })
    return rows


def build_quality_rows(docs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    rows = []
    for d in serialize_for_export(docs):
        rows.append({
            "entity_key": d.get("entity_key"),
            "window_start_utc": d.get("window_start_utc"),
            "expected_records": format_metric(d.get("expected_record_count")),
            "received_records": format_metric(d.get("received_record_count")),
            "usable_speed_count": format_metric(d.get("usable_speed_count")),
            "missing_records": format_metric(d.get("missing_record_count")),
            "invalid_occupancy": format_metric(d.get("invalid_occupancy_count")),
            "incomplete_readings": format_metric(d.get("incomplete_readings_count")),
            "conflicting_events": format_metric(d.get("conflicting_event_count")),
            "coverage": format_metric(d.get("coverage")),
            "layer": d.get("layer") or "unknown",
        })
    return rows


def build_speed_forecast_rows(docs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    rows = []
    for d in serialize_for_export(docs):
        target_actual = d.get("actual_speed_mph")
        rows.append({
            "detector_key": d.get("detector_key"),
            "issuance_time_utc": d.get("issuance_time_utc"),
            "target_interval_start_utc": d.get("target_interval_start_utc"),
            "predicted_speed": format_metric(d.get("prediction_mph"), "mph"),
            "actual_speed": format_metric(target_actual, "mph") if target_actual is not None else "unevaluated",
            "model_id": d.get("model_id") or "unavailable",
            "prediction_scope": d.get("prediction_scope") or "issued",
            "weather": weather_status_label(d),
            "emission_delay_seconds": format_metric(d.get("emission_delay_seconds"), "s"),
        })
    return rows


def build_onset_warning_rows(docs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    rows = []
    for d in serialize_for_export(docs):
        prob = d.get("onset_probability")
        actual_onset = d.get("actual_onset")
        rows.append({
            "detector_key": d.get("detector_key"),
            "issuance_time_utc": d.get("issuance_time_utc"),
            "target_interval_start_utc": d.get("target_interval_start_utc"),
            "onset_probability": format_onset_probability(prob),
            "decision_threshold": format_onset_probability(d.get("decision_threshold")),
            "warning": d.get("warning") if d.get("warning") is not None else "unavailable",
            "actual_onset": actual_onset if actual_onset is not None else "unevaluated",
            "model_id": d.get("model_id") or "unavailable",
            "weather": weather_status_label(d),
        })
    return rows


def build_system_health_rows(docs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    rows = []
    for d in serialize_for_export(docs):
        rows.append({
            "component": d.get("component"),
            "status": d.get("status") or "unknown",
            "replay_event_time_utc": d.get("replay_event_time_utc") or "unavailable",
            "observed_at_utc": d.get("observed_at_utc") or "unavailable",
            "kafka_lag": format_metric(d.get("kafka_lag")),
            "last_success_utc": d.get("last_success_utc") or "unavailable",
            "error_count": format_metric(d.get("error_count")),
            "details": d.get("details") or "",
        })
    return rows


def render_dashboard(repo: DashboardRepository, cfg: Dict[str, Any]) -> None:  # pragma: no cover
    if st is None:
        raise RuntimeError("streamlit is required to render the dashboard UI")

    st.set_page_config(page_title="FreewayPulse Dashboard", layout="wide")
    st.title("FreewayPulse — Historical Replay & Serving Dashboard")

    dataset_id = st.sidebar.text_input("Dataset Version", value=cfg["dataset_version"])
    eval_run = st.sidebar.text_input("Evaluation Run ID (blank = issued)", value=cfg.get("evaluation_run_id") or "")
    eval_run_id = eval_run.strip() or None
    page_limit = st.sidebar.slider("Page Limit", min_value=10, max_value=cfg["page_limit"], value=min(200, cfg["page_limit"]))

    status_docs = repo.system_status(dataset_id, limit=page_limit)
    replay_times = [d.get("replay_event_time_utc") for d in serialize_for_export(status_docs) if d.get("replay_event_time_utc")]
    replay_clock = max(replay_times) if replay_times else "unavailable"
    wall_clock = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    col1, col2, col3 = st.columns(3)
    col1.metric("Replay Clock (UTC)", replay_clock)
    col2.metric("Wall Clock (UTC)", wall_clock)
    col3.metric("Forecast Scope", f"evaluation:{eval_run_id}" if eval_run_id else "issued")

    tabs = st.tabs([
        "1. Conditions",
        "2. History",
        "3. Quality",
        "4. Speed Forecasts",
        "5. Onset Warnings",
        "6. System Health",
    ])

    with tabs[0]:
        st.subheader("Current Replay Conditions")
        cond_docs = repo.current_conditions(dataset_id, limit=page_limit)
        st.dataframe(build_condition_rows(cond_docs), use_container_width=True)

    with tabs[1]:
        st.subheader("Historical Trends")
        entity_key = st.text_input("Entity Key", value="portal:freeway:1")
        start_iso = st.text_input("Start UTC (ISO)", value="2026-11-02T00:00:00Z")
        end_iso = st.text_input("End UTC (ISO)", value="2026-11-03T00:00:00Z")
        hist_docs = repo.history(dataset_id, entity_key, start_iso, end_iso, limit=page_limit)
        st.dataframe(build_condition_rows(hist_docs), use_container_width=True)

    with tabs[2]:
        st.subheader("Data Quality & Coverage")
        qual_docs = repo.quality(dataset_id, limit=page_limit)
        st.dataframe(build_quality_rows(qual_docs), use_container_width=True)

    with tabs[3]:
        st.subheader("15-Minute Speed Forecasts (speed_15m)")
        speed_docs = repo.predictions(dataset_id, objective="speed_15m", evaluation_run_id=eval_run_id, limit=page_limit)
        st.dataframe(build_speed_forecast_rows(speed_docs), use_container_width=True)

    with tabs[4]:
        st.subheader("15-Minute Congestion Onset Warnings (onset_15m)")
        onset_docs = repo.predictions(dataset_id, objective="onset_15m", evaluation_run_id=eval_run_id, limit=page_limit)
        st.dataframe(build_onset_warning_rows(onset_docs), use_container_width=True)

    with tabs[5]:
        st.subheader("System Health & Lag")
        st.dataframe(build_system_health_rows(status_docs), use_container_width=True)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="I03 Streamlit Dashboard for FreewayPulse")
    parser.add_argument("--config", type=Path, default=None, help="Path to dashboard JSON configuration")
    return parser.parse_args(argv)


if __name__ == "__main__":  # pragma: no cover
    args = parse_args()
    config = load_dashboard_config(args.config)
    repository = DashboardRepository.from_env_or_config(config)
    render_dashboard(repository, config)
