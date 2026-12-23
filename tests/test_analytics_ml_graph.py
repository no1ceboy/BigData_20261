"""Tests for A02 features/labels, A03 ML models/v2 predictions, and A04 graph analysis."""

from freewaypulse.analytics.features import (
    FEATURE_VERSION_TRAFFIC,
    FEATURE_VERSION_WEATHER,
    build_feature_row,
    build_labels,
    persistence_speed_baseline,
)
from freewaypulse.analytics.graph import analyze_graph, shortest_directed_path
from freewaypulse.analytics.models import (
    build_v2_prediction_doc,
    evaluate_speed_predictions,
    fit_median_imputer,
    train_onset_rate_model,
    tune_onset_threshold,
)


def _silver_obs(detector_key, event_time_utc, speed, available_at_utc=None, replay_avail=None, conflict=False):
    return {
        "detector_key": detector_key,
        "event_time_utc": event_time_utc,
        "available_at_utc": available_at_utc,
        "replay_available_at_utc": replay_avail,
        "usable_speed_mph": speed,
        "usable_occupancy_pct": 5.0,
        "countreadings": 15,
        "expected_readings": 15,
        "revision_id": f"{detector_key}|{event_time_utc}|rev1",
        "quality_flags": ["conflicting_revision"] if conflict else [],
        "trusted_analytics_eligible": not conflict,
    }


def test_a02_causal_availability_and_onset_example_from_contract():
    det = "portal:detector:9001"
    # Example from ml-feature-contract.md at I = 08:10:00Z
    rows = [
        _silver_obs(det, "2026-11-02T07:55:00Z", 58.0),  # avail 08:05 <= 08:10
        _silver_obs(det, "2026-11-02T08:00:00Z", 55.0),  # anchor A=08:00, avail 08:10 <= 08:10
        _silver_obs(det, "2026-11-02T08:05:00Z", 50.0),  # pre-issuance [08:05,08:10), avail 08:15 -> NOT eligible at 08:10!
        _silver_obs(det, "2026-11-02T08:10:00Z", 48.0),
        _silver_obs(det, "2026-11-02T08:15:00Z", 35.0),
        _silver_obs(det, "2026-11-02T08:20:00Z", 30.0),
        _silver_obs(det, "2026-11-02T08:25:00Z", 28.0),  # speed target [08:25,08:30)
    ]
    feat = build_feature_row(det, "2026-11-02T08:10:00Z", rows)
    assert feat["feature_version"] == FEATURE_VERSION_TRAFFIC
    assert feat["speed_now"] == 55.0
    assert feat["speed_lag5"] == 58.0
    assert feat["speed_delta5"] == -3.0
    assert persistence_speed_baseline(feat) == 55.0

    labels = build_labels(det, "2026-11-02T08:10:00Z", rows)
    assert labels["speed_15m"]["speed_target_mph"] == 28.0
    assert labels["speed_15m"]["label_status"] == "valid"
    assert labels["onset_15m"]["onset_15m"] == 1
    assert labels["onset_15m"]["onset_interval_start_utc"] == "2026-11-02T08:15:00Z"


def test_a02_weather_as_of_and_missing_target_exclusion():
    det = "portal:detector:9001"
    rows = [_silver_obs(det, "2026-11-02T08:00:00Z", 55.0)]
    weather = [{"observed_at_utc": "2026-11-02T08:00:00Z", "temperature_c": 12.0, "conditions": "RA"}]
    feat = build_feature_row(det, "2026-11-02T08:10:00Z", rows, weather_rows=weather)
    assert feat["feature_version"] == FEATURE_VERSION_WEATHER
    assert feat["weather_rain_reported"] is True
    assert feat["weather_missing"] is False

    labels = build_labels(det, "2026-11-02T08:10:00Z", rows)
    assert labels["onset_15m"]["label_status"] == "incomplete_target"
    assert labels["onset_15m"]["onset_15m"] is None


def test_a03_imputer_threshold_tuning_and_v2_prediction_docs():
    medians = fit_median_imputer([{"a": 10.0, "b": None}, {"a": 20.0, "b": None}], ["a", "b"])
    assert medians == {"a": 15.0}  # all-null 'b' dropped

    thr, _ = tune_onset_threshold([(0.8, 1), (0.6, 1), (0.4, 0), (0.2, 0)])
    assert thr == 0.5

    single_class = train_onset_rate_model([{"detector_key": "d1", "onset_15m": 0}])
    assert single_class["blocked_classification"] is True

    speed_eval = evaluate_speed_predictions([(35.0, 40.0), (60.0, 58.0)])
    assert speed_eval["low_speed_count"] == 1
    assert speed_eval["low_speed_mae"] == 5.0

    feat = build_feature_row("portal:detector:9001", "2026-11-02T08:10:00Z", [])
    doc_speed = build_v2_prediction_doc(feat, "speed_15m", "speed-gbt-v1", "r1", prediction_mph=52.0)
    doc_onset = build_v2_prediction_doc(feat, "onset_15m", "onset-lr-v1", "r1", onset_probability=0.7, decision_threshold=0.5)
    assert doc_speed["prediction_schema_version"] == 2
    assert doc_onset["warning"] is True
    assert doc_speed["semantic_hash"] != doc_onset["semantic_hash"]


def test_a04_directed_graph_components_and_paths():
    vertices = [{"id": "S1"}, {"id": "S2"}, {"id": "S3"}, {"id": "ISO"}]
    edges = [
        {"src": "S1", "dst": "S2", "status": "synthetic"},
        {"src": "S2", "dst": "S3", "status": "synthetic"},
        {"src": "S3", "dst": "S1", "status": "synthetic"},  # cycle
        {"src": "S1", "dst": "ISO", "status": "unverified"},  # must be filtered out
    ]
    res = analyze_graph(vertices, edges, namespace="synthetic")
    assert res["verified_edge_count"] == 3
    assert res["isolated_vertices"] == ["ISO"]
    assert shortest_directed_path(edges[:3], "S1", "S3") == ["S1", "S2", "S3"]
    assert shortest_directed_path(edges[:3], "S1", "ISO") is None
