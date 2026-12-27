"""Streamlit serving dashboard for FreewayPulse (Task I03).

Run via:
    streamlit run src/freewaypulse/dashboard/app.py -- --config <dashboard.json>
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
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

_STATE_ORDER = ("Free", "Moderate", "Congested", "Severe", "Unknown")
_STATE_COLORS = {
    "healthy": "#16a34a",
    "degraded": "#d97706",
    "unavailable": "#dc2626",
    "unknown": "#64748b",
}


def load_dashboard_config(config_path: Optional[Path] = None) -> Dict[str, Any]:
    """Load externalized dashboard configuration from JSON and environment variables."""
    raw: Dict[str, Any] = {}
    if config_path is not None:
        raw = json.loads(config_path.read_text(encoding="utf-8-sig"))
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


def format_entity_label(entity_key: Optional[str]) -> str:
    """Convert raw entity keys like 'portal:detector:100927' into readable labels."""
    if not entity_key:
        return "Unknown Location"
    parts = str(entity_key).split(":")
    if len(parts) == 3 and parts[0] == "portal":
        kind, ident = parts[1].lower(), parts[2]
        if kind == "detector":
            return f"Detector #{ident}"
        if kind in ("freeway", "station"):
            return f"Station #{ident}"
        return f"{kind.title()} #{ident}"
    return str(entity_key)


def _format_short_time(iso_ts: Any) -> str:
    if not iso_ts:
        return "unavailable"
    text = str(iso_ts)
    return text.replace("T", " ").replace("Z", " UTC")


def _format_compact_count(value: int) -> str:
    """Shorten large counts for KPI cards (e.g. 157429 -> '157.4k')."""
    if value >= 1_000_000:
        return f"{value / 1_000_000:.1f}M"
    if value >= 10_000:
        return f"{value / 1_000:.1f}k"
    return str(value)


def summarize_conditions(docs: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Compute corridor-level KPIs without replacing missing values with zero."""
    entities = {d.get("entity_key") for d in docs if d.get("entity_key")}
    speeds = [float(d["mean_speed_mph"]) for d in docs if d.get("mean_speed_mph") is not None]
    coverages = [float(d["coverage"]) for d in docs if d.get("coverage") is not None]
    state_counts: Dict[str, int] = {label: 0 for label in _STATE_ORDER}
    congested_count = 0
    batch_count = 0
    stream_count = 0
    pending_correction_count = 0

    for d in docs:
        state_raw = str(d.get("traffic_state") or "unknown").strip().lower()
        state_title = state_raw.title() if state_raw.title() in state_counts else "Unknown"
        state_counts[state_title] += 1
        if state_raw in {"congested", "severe"}:
            congested_count += 1
        layer = str(d.get("layer") or "").strip().lower()
        if layer == "batch":
            batch_count += 1
        elif layer == "stream":
            stream_count += 1
        if d.get("pending_correction"):
            pending_correction_count += 1

    return {
        "entity_count": len(entities),
        "window_count": len(docs),
        "avg_speed_mph": round(sum(speeds) / len(speeds), 1) if speeds else None,
        "congested_count": congested_count,
        "avg_coverage_pct": round((sum(coverages) / len(coverages)) * 100.0, 1) if coverages else None,
        "batch_count": batch_count,
        "stream_count": stream_count,
        "pending_correction_count": pending_correction_count,
        "state_counts": state_counts,
    }


def _sum_optional(docs: List[Dict[str, Any]], field: str) -> Optional[int]:
    vals = [int(d[field]) for d in docs if d.get(field) is not None]
    return sum(vals) if vals else None


def summarize_quality(docs: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Aggregate quality counters; preserve None when a metric is unmeasured everywhere."""
    return {
        "received": _sum_optional(docs, "received_record_count"),
        "usable_speed": _sum_optional(docs, "usable_speed_count"),
        "missing": _sum_optional(docs, "missing_record_count"),
        "incomplete_readings": _sum_optional(docs, "incomplete_readings_count"),
        "invalid_occupancy": _sum_optional(docs, "invalid_occupancy_count"),
        "conflicts": _sum_optional(docs, "conflicting_event_count"),
    }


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


def build_readable_condition_rows(docs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Human-friendly traffic condition rows for the primary UI table."""
    rows = []
    for d in serialize_for_export(docs):
        cov = d.get("coverage")
        cov_text = f"{cov * 100:.0f}%" if isinstance(cov, (int, float)) else "unavailable"
        state_raw = str(d.get("traffic_state") or "unknown").title()
        layer_raw = str(d.get("layer") or "unknown").title()
        review = "Pending correction" if d.get("pending_correction") else "OK"
        rows.append({
            "Location": format_entity_label(d.get("entity_key")),
            "Time (UTC)": _format_short_time(d.get("window_start_utc")),
            "Speed": format_metric(d.get("mean_speed_mph"), "mph"),
            "Occupancy": format_metric(d.get("mean_occupancy_pct"), "%"),
            "Coverage": cov_text,
            "Traffic State": state_raw,
            "Source Layer": layer_raw,
            "Review Flag": review,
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


def _discover_datasets(repo: DashboardRepository, default_dataset: str) -> List[str]:
    datasets: List[str] = []
    try:
        col = repo.db["traffic_windows"]
        if hasattr(col, "distinct"):
            datasets = [str(x) for x in col.distinct("dataset_id") if x]
    except Exception:
        datasets = []
    if default_dataset and default_dataset not in datasets:
        datasets.insert(0, default_dataset)
    return datasets or [default_dataset]


def _render_styles() -> None:  # pragma: no cover
    st.markdown(
        """
        <style>
        .fp-clock-bar {
            display: flex;
            flex-wrap: wrap;
            gap: 12px;
            margin: 4px 0 14px 0;
            font-size: 0.86rem;
        }
        .fp-pill {
            background: #f1f5f9;
            border: 1px solid #e2e8f0;
            border-radius: 999px;
            padding: 4px 12px;
            color: #334155;
        }
        .fp-card {
            border: 1px solid #e2e8f0;
            border-radius: 10px;
            padding: 12px 14px;
            background: #ffffff;
            margin-bottom: 10px;
        }
        .fp-badge {
            display: inline-block;
            color: #ffffff;
            font-size: 0.72rem;
            font-weight: 600;
            padding: 2px 8px;
            border-radius: 999px;
            text-transform: uppercase;
            letter-spacing: 0.03em;
        }
        div[data-testid="stMetric"] {
            background: #f8fafc;
            border: 1px solid #e2e8f0;
            border-radius: 10px;
            padding: 12px 14px;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def render_dashboard(repo: DashboardRepository, cfg: Dict[str, Any]) -> None:  # pragma: no cover
    if st is None:
        raise RuntimeError("streamlit is required to render the dashboard UI")

    st.set_page_config(page_title="FreewayPulse — Live Traffic Dashboard", layout="wide")
    _render_styles()

    st.title("FreewayPulse — Traffic Monitoring & 15-Min Forecast")
    st.caption(
        "Live Lambda serving view: PORTAL historical replay → Kafka → Spark Batch & Streaming → MongoDB. "
        "Missing or unmeasured sensor values always stay 'unavailable' (never replaced with 0)."
    )

    available_datasets = _discover_datasets(repo, cfg["dataset_version"])
    with st.sidebar:
        st.header("Filters")
        dataset_id = st.selectbox("Dataset", options=available_datasets, index=0)
        state_filter = st.selectbox("Traffic State", options=["All", *_STATE_ORDER], index=0)
        layer_filter = st.selectbox("Lambda Layer", options=["All", "Batch", "Stream"], index=0)
        with st.expander("Advanced / Audit Controls", expanded=False):
            eval_run = st.text_input(
                "Evaluation Run ID (blank = issued)",
                value=cfg.get("evaluation_run_id") or "",
            )
            page_limit = st.slider(
                "Query Page Limit",
                min_value=10,
                max_value=cfg["page_limit"],
                value=min(200, cfg["page_limit"]),
            )
    eval_run_id = eval_run.strip() or None

    try:
        status_docs = repo.system_status(dataset_id, limit=page_limit)
        cond_docs_all = repo.current_conditions(dataset_id, limit=page_limit)
        qual_docs = repo.quality(dataset_id, limit=page_limit)
    except Exception as exc:
        st.error(f"Could not connect to MongoDB database '{cfg['mongodb_database']}': {type(exc).__name__}")
        st.info("Verify that MongoDB is running and MONGODB_URI is configured for the dashboard service.")
        return

    filtered_cond = [
        d for d in cond_docs_all
        if (state_filter == "All" or str(d.get("traffic_state") or "unknown").title() == state_filter)
        and (layer_filter == "All" or str(d.get("layer") or "unknown").title() == layer_filter)
    ]

    summary = summarize_conditions(filtered_cond)
    replay_times = [
        d.get("replay_event_time_utc")
        for d in serialize_for_export(status_docs)
        if d.get("replay_event_time_utc")
    ]
    replay_clock = _format_short_time(max(replay_times)) if replay_times else "unavailable"
    wall_clock = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    scope_label = f"evaluation:{eval_run_id}" if eval_run_id else "issued (live replay)"

    st.markdown(
        f"""
        <div class="fp-clock-bar">
            <span class="fp-pill"><b>Replay Clock:</b> {replay_clock}</span>
            <span class="fp-pill"><b>Wall Clock:</b> {wall_clock}</span>
            <span class="fp-pill"><b>Forecast Scope:</b> {scope_label}</span>
        </div>
        """,
        unsafe_allow_html=True,
    )

    k1, k2, k3, k4 = st.columns(4)
    k1.metric(
        "Corridor Avg Speed",
        f"{summary['avg_speed_mph']} mph" if summary["avg_speed_mph"] is not None else "unavailable",
        help="Average over trusted usable speeds only (missing values excluded).",
    )
    k2.metric(
        "Congested Windows (<40 mph)",
        str(summary["congested_count"]),
        f"of {summary['window_count']} windows",
    )
    k3.metric(
        "Sensor Data Coverage",
        f"{summary['avg_coverage_pct']}%" if summary["avg_coverage_pct"] is not None else "unavailable",
        f"{summary['entity_count']} locations",
    )
    k4.metric(
        "Lambda Layer Split",
        f"{_format_compact_count(summary['batch_count'])} B / {_format_compact_count(summary['stream_count'])} S",
        f"{summary['pending_correction_count']} pending review" if summary["pending_correction_count"] else "Batch wins on overlap",
    )

    tabs = st.tabs([
        "1. Traffic Overview",
        "2. Speed & 15-Min Forecast",
        "3. Sensor Health & Quality",
        "4. System Health",
    ])

    # TAB 1: TRAFFIC OVERVIEW (WHERE)
    with tabs[0]:
        st.subheader("Where Is Traffic Slow?")
        st.caption(
            "Batch results override provisional Streaming results for the same (location, time) window "
            "so windows are never double-counted."
        )
        if not filtered_cond:
            st.info("No traffic windows match the current dataset and filters.")
        else:
            c_left, c_right = st.columns([1, 2])
            with c_left:
                st.markdown("**Windows by Traffic State**")
                state_chart_data = [
                    {"State": label, "Windows": summary["state_counts"][label]}
                    for label in _STATE_ORDER
                ]
                st.bar_chart(state_chart_data, x="State", y="Windows")
            with c_right:
                st.markdown("**Latest 5-Minute Traffic Windows**")
                st.dataframe(build_readable_condition_rows(filtered_cond), use_container_width=True, hide_index=True)

            with st.expander("Technical / Audit Details (Raw Schema, Revision & Run ID)", expanded=False):
                st.dataframe(build_condition_rows(filtered_cond), use_container_width=True, hide_index=True)

    # TAB 2: SPEED TREND & 15-MIN FORECAST (WHAT NEXT)
    with tabs[1]:
        st.subheader("Speed Trend & 15-Minute Forecast")
        entity_keys = sorted({str(d.get("entity_key")) for d in cond_docs_all if d.get("entity_key")})
        if entity_keys:
            label_map = {format_entity_label(k): k for k in entity_keys}
            chosen_label = st.selectbox("Select Location", options=list(label_map.keys()), index=0)
            selected_entity = label_map[chosen_label]

            iso_times = sorted(
                d.get("window_start_utc")
                for d in serialize_for_export(cond_docs_all)
                if d.get("entity_key") == selected_entity and d.get("window_start_utc")
            )
            if iso_times:
                start_iso = iso_times[0]
                end_dt = datetime.fromisoformat(iso_times[-1].replace("Z", "+00:00")) + timedelta(minutes=5)
                end_iso = end_dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                hist_docs = repo.history(dataset_id, selected_entity, start_iso, end_iso, limit=page_limit)
            else:
                hist_docs = []

            chart_rows = [
                {
                    "Time (UTC)": d.get("window_start_utc"),
                    "Speed (mph)": d.get("mean_speed_mph"),
                }
                for d in serialize_for_export(hist_docs)
                if d.get("mean_speed_mph") is not None
            ]
            if chart_rows:
                st.markdown(f"**Observed Speed Trend — {chosen_label}**")
                st.line_chart(chart_rows, x="Time (UTC)", y="Speed (mph)")
            else:
                st.info("No numeric speed observations available for this location (gaps stay blank, never 0).")
        else:
            st.info("No locations loaded yet for this dataset.")

        st.divider()
        f_col1, f_col2 = st.columns(2)
        speed_docs = repo.predictions(dataset_id, objective="speed_15m", evaluation_run_id=eval_run_id, limit=page_limit)
        onset_docs = repo.predictions(dataset_id, objective="onset_15m", evaluation_run_id=eval_run_id, limit=page_limit)

        with f_col1:
            st.markdown("**15-Minute Speed Forecasts (`speed_15m`)**")
            pred_chart = [
                {
                    "Target (UTC)": d.get("target_interval_start_utc"),
                    "Predicted (mph)": d.get("prediction_mph"),
                    "Actual (mph)": d.get("actual_speed_mph"),
                }
                for d in serialize_for_export(speed_docs)
                if d.get("prediction_mph") is not None
            ]
            if pred_chart:
                st.line_chart(pred_chart, x="Target (UTC)", y=["Predicted (mph)", "Actual (mph)"])
            readable_speed = [
                {
                    "Detector": format_entity_label(r["detector_key"]),
                    "Target (UTC)": _format_short_time(r["target_interval_start_utc"]),
                    "Predicted": r["predicted_speed"],
                    "Actual": r["actual_speed"],
                    "Weather": r["weather"],
                }
                for r in build_speed_forecast_rows(speed_docs)
            ]
            if readable_speed:
                st.dataframe(readable_speed, use_container_width=True, hide_index=True)
            else:
                st.info("No 15-minute speed forecasts published yet for this scope.")

        with f_col2:
            st.markdown("**Congestion Onset Warnings (`onset_15m`)**")
            onset_rows = build_onset_warning_rows(onset_docs)
            active_warnings = [r for r in onset_rows if r["warning"] is True]
            if onset_rows:
                if active_warnings:
                    st.warning(
                        f"**{len(active_warnings)} active congestion warning(s)** "
                        "(predicted chance of dropping below 40 mph within 15 min meets threshold)."
                    )
                else:
                    st.success("No active congestion onset warnings in the current forecast window.")
                readable_onset = [
                    {
                        "Detector": format_entity_label(r["detector_key"]),
                        "Target (UTC)": _format_short_time(r["target_interval_start_utc"]),
                        "Onset Chance": r["onset_probability"],
                        "Threshold": r["decision_threshold"],
                        "Alert": "WARNING" if r["warning"] is True else ("Clear" if r["warning"] is False else "unavailable"),
                    }
                    for r in onset_rows
                ]
                st.dataframe(readable_onset, use_container_width=True, hide_index=True)
            else:
                st.info("No onset warnings published yet for this scope.")

        with st.expander("Technical / Audit Details (Model ID, Issuance Time & Scope)", expanded=False):
            if speed_docs:
                st.dataframe(build_speed_forecast_rows(speed_docs), use_container_width=True, hide_index=True)
            if onset_docs:
                st.dataframe(build_onset_warning_rows(onset_docs), use_container_width=True, hide_index=True)

    # TAB 3: SENSOR HEALTH & QUALITY (HOW RELIABLE)
    with tabs[2]:
        st.subheader("How Reliable Are the Sensor Readings?")
        q_sum = summarize_quality(qual_docs)
        q1, q2, q3, q4 = st.columns(4)
        q1.metric("Received Records", format_metric(q_sum["received"]))
        q2.metric("Usable Speed Readings", format_metric(q_sum["usable_speed"]))
        q3.metric("Incomplete (<15 polls)", format_metric(q_sum["incomplete_readings"]))
        q4.metric("Conflicting Revisions", format_metric(q_sum["conflicts"]))

        defect_data = [
            {"Issue": "Missing Speed", "Count": q_sum["missing"] or 0},
            {"Issue": "Incomplete (<15)", "Count": q_sum["incomplete_readings"] or 0},
            {"Issue": "Invalid Occupancy", "Count": q_sum["invalid_occupancy"] or 0},
            {"Issue": "Conflicts", "Count": q_sum["conflicts"] or 0},
        ]
        if any(row["Count"] > 0 for row in defect_data):
            st.markdown("**Sensor Issues Breakdown**")
            st.bar_chart(defect_data, x="Issue", y="Count")
        st.caption(
            "Defective or missing values are flagged and excluded from speed averages rather than imputed as 0 mph."
        )
        if qual_docs:
            st.dataframe(build_quality_rows(qual_docs), use_container_width=True, hide_index=True)
        else:
            st.info("No quality audit rows found for this dataset.")

    # TAB 4: SYSTEM HEALTH (PIPELINE STATUS)
    with tabs[3]:
        st.subheader("Pipeline Component Health")
        st.caption("Tracks Kafka, Spark Streaming, and MongoDB health. Unmeasured lag renders as 'unavailable', never 0.")
        health_rows = build_system_health_rows(status_docs)
        if health_rows:
            cols = st.columns(min(3, len(health_rows)))
            for idx, item in enumerate(health_rows):
                status_key = str(item["status"]).lower()
                badge_color = _STATE_COLORS.get(status_key, "#64748b")
                with cols[idx % len(cols)]:
                    st.markdown(
                        f"""
                        <div class="fp-card">
                            <div style="display:flex;justify-content:space-between;align-items:center;">
                                <strong style="font-size:1.02rem;">{str(item['component']).upper()}</strong>
                                <span class="fp-badge" style="background:{badge_color};">{item['status']}</span>
                            </div>
                            <div style="margin-top:8px;font-size:0.86rem;color:#475569;">
                                <b>Kafka Lag:</b> {item['kafka_lag']}<br/>
                                <b>Errors:</b> {item['error_count']}<br/>
                                <b>Last Success:</b> {_format_short_time(item['last_success_utc'])}
                            </div>
                        </div>
                        """,
                        unsafe_allow_html=True,
                    )
            with st.expander("Full System Health Table", expanded=False):
                st.dataframe(health_rows, use_container_width=True, hide_index=True)
        else:
            st.info("No system status heartbeats reported yet for this dataset.")


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="I03 Streamlit Dashboard for FreewayPulse")
    parser.add_argument("--config", type=Path, default=None, help="Path to dashboard JSON configuration")
    return parser.parse_args(argv)


if __name__ == "__main__":  # pragma: no cover
    args = parse_args()
    config = load_dashboard_config(args.config)
    repository = DashboardRepository.from_env_or_config(config)
    render_dashboard(repository, config)
