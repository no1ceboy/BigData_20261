"""Speed and congestion-onset model training, threshold tuning, and v2 inference (Task A03).

Uses Spark MLlib when available; provides deterministic pure-Python training/inference
for local fixture verification and environments without Spark installed.
"""

from __future__ import annotations

from datetime import datetime, timezone
import math
from statistics import median
from typing import Any, Dict, List, Optional, Sequence, Tuple

from freewaypulse.storage.identity import digest as canonical_digest

PREDICTION_SCHEMA_VERSION = 2
ONSET_THRESHOLDS = (0.3, 0.5, 0.7)


def _iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def fit_median_imputer(rows: Sequence[Dict[str, Any]], feature_cols: Sequence[str]) -> Dict[str, float]:
    """Fit training-only median imputer; drops all-null columns."""
    medians: Dict[str, float] = {}
    for col in feature_cols:
        vals = [float(r[col]) for r in rows if r.get(col) is not None and not isinstance(r.get(col), bool)]
        if vals:
            medians[col] = float(median(vals))
    return medians


def apply_median_imputer(row: Dict[str, Any], medians: Dict[str, float]) -> Dict[str, float]:
    return {
        col: (float(row[col]) if row.get(col) is not None else med)
        for col, med in medians.items()
    }


def evaluate_speed_predictions(pairs: Sequence[Tuple[float, float]]) -> Dict[str, Any]:
    """Compute MAE, RMSE, and low-speed (<40 mph) MAE over ``(actual, predicted)`` pairs."""
    if not pairs:
        return {"count": 0, "mae": None, "rmse": None, "low_speed_count": 0, "low_speed_mae": None}
    errs = [abs(a - p) for a, p in pairs]
    sq_errs = [(a - p) ** 2 for a, p in pairs]
    low_errs = [abs(a - p) for a, p in pairs if a < 40.0]
    return {
        "count": len(pairs),
        "mae": sum(errs) / len(errs),
        "rmse": math.sqrt(sum(sq_errs) / len(sq_errs)),
        "low_speed_count": len(low_errs),
        "low_speed_mae": (sum(low_errs) / len(low_errs)) if low_errs else None,
    }


def evaluate_onset_predictions(
    probs_and_labels: Sequence[Tuple[float, int]],
    threshold: float,
) -> Dict[str, Any]:
    """Compute precision, recall, F1, and false-warning rate at ``threshold``."""
    tp = fp = fn = tn = 0
    for prob, label in probs_and_labels:
        pred = 1 if prob >= threshold else 0
        if pred == 1 and label == 1:
            tp += 1
        elif pred == 1 and label == 0:
            fp += 1
        elif pred == 0 and label == 1:
            fn += 1
        else:
            tn += 1
    precision = tp / (tp + fp) if (tp + fp) > 0 else None
    recall = tp / (tp + fn) if (tp + fn) > 0 else None
    f1 = (2 * precision * recall / (precision + recall)) if (precision and recall and (precision + recall) > 0) else (0.0 if (precision == 0 or recall == 0) else None)
    false_per_100 = (100.0 * fp / len(probs_and_labels)) if probs_and_labels else None
    return {
        "threshold": threshold,
        "count": len(probs_and_labels),
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "false_warnings_per_100_ticks": false_per_100,
    }


def tune_onset_threshold(
    val_probs_and_labels: Sequence[Tuple[float, int]],
    candidates: Sequence[float] = ONSET_THRESHOLDS,
) -> Tuple[float, Dict[str, Any]]:
    """Select threshold maximizing F1, then minimizing false alarms, then higher threshold."""
    scored = []
    for thr in candidates:
        metrics = evaluate_onset_predictions(val_probs_and_labels, thr)
        f1_val = metrics["f1"] if metrics["f1"] is not None else -1.0
        scored.append((f1_val, -metrics["fp"], thr, metrics))
    scored.sort(reverse=True)
    _, _, best_thr, best_metrics = scored[0]
    return best_thr, best_metrics


def train_onset_rate_model(train_rows: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """Train detector/global historical onset rate baseline; guard single-class training."""
    labels = [int(r["onset_15m"]) for r in train_rows if r.get("onset_15m") is not None]
    classes = set(labels)
    if len(classes) < 2:
        return {
            "model_id": "onset-rate-blocked-v1",
            "blocked_classification": True,
            "reason": "single_class_in_training",
            "global_rate": (sum(labels) / len(labels)) if labels else 0.0,
            "by_detector": {},
        }
    by_det: Dict[str, List[int]] = {}
    for r in train_rows:
        if r.get("onset_15m") is not None:
            by_det.setdefault(r["detector_key"], []).append(int(r["onset_15m"]))
    return {
        "model_id": "onset-rate-v1",
        "blocked_classification": False,
        "global_rate": sum(labels) / len(labels),
        "by_detector": {k: sum(v) / len(v) for k, v in by_det.items()},
    }


def build_v2_prediction_doc(
    feature_row: Dict[str, Any],
    objective: str,
    model_id: str,
    run_id: str,
    prediction_mph: Optional[float] = None,
    onset_probability: Optional[float] = None,
    decision_threshold: Optional[float] = None,
    evaluation_run_id: Optional[str] = None,
    weather_fallback_used: bool = False,
    emission_delay_seconds: float = 0.0,
    generated_at_utc: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Create a schema-v2 MongoDB ``predictions`` document with F01 key & semantic hash."""
    if objective not in {"speed_15m", "onset_15m"}:
        raise ValueError(f"Unsupported objective: {objective}")
    if objective == "speed_15m" and not model_id.startswith("speed-"):
        raise ValueError("Speed model_id must be prefixed 'speed-'")
    if objective == "onset_15m" and not model_id.startswith("onset-"):
        raise ValueError("Onset model_id must be prefixed 'onset-'")

    scope = f"evaluation:{evaluation_run_id}" if evaluation_run_id else "issued"
    issuance_str = feature_row["issuance_time_utc"]
    issuance_dt = datetime.fromisoformat(issuance_str.replace("Z", "+00:00"))
    if objective == "speed_15m":
        if prediction_mph is None:
            raise ValueError("speed_15m requires prediction_mph")
        target_start = issuance_dt.timestamp() + 900
        target_end = issuance_dt.timestamp() + 1200
    else:
        if onset_probability is None or decision_threshold is None:
            raise ValueError("onset_15m requires onset_probability and decision_threshold")
        if not (0.0 <= onset_probability <= 1.0 and 0.0 <= decision_threshold <= 1.0):
            raise ValueError("onset_probability and decision_threshold must be in [0, 1]")
        target_start = issuance_dt.timestamp()
        target_end = issuance_dt.timestamp() + 900

    target_start_str = _iso_z(datetime.fromtimestamp(target_start, tz=timezone.utc))
    target_end_str = _iso_z(datetime.fromtimestamp(target_end, tz=timezone.utc))
    doc_id = (
        f"{feature_row['dataset_version']}|{feature_row['detector_key']}|"
        f"{issuance_str}|900|{model_id}|{feature_row['feature_version']}|{scope}"
    )

    doc: Dict[str, Any] = {
        "_id": doc_id,
        "prediction_schema_version": PREDICTION_SCHEMA_VERSION,
        "prediction_objective": objective,
        "dataset_version": feature_row["dataset_version"],
        "detector_key": feature_row["detector_key"],
        "issuance_time_utc": issuance_str,
        "target_interval_start_utc": target_start_str,
        "target_interval_end_utc": target_end_str,
        "horizon_seconds": 900,
        "model_id": model_id,
        "feature_version": feature_row["feature_version"],
        "availability_policy_version": feature_row["availability_policy_version"],
        "feature_snapshot_hash": feature_row["feature_snapshot_hash"],
        "quality_flags": sorted(set(feature_row.get("feature_quality_flags", []))),
        "prediction_scope": scope,
        "evaluation_run_id": evaluation_run_id,
        "weather_fallback_used": weather_fallback_used,
        "generated_at_utc": _iso_z(generated_at_utc or datetime.now(timezone.utc)),
        "emission_delay_seconds": emission_delay_seconds,
        "run_id": run_id,
    }
    if objective == "speed_15m":
        doc["prediction_mph"] = float(prediction_mph)
    else:
        doc["onset_probability"] = float(onset_probability)
        doc["decision_threshold"] = float(decision_threshold)
        doc["warning"] = bool(onset_probability >= decision_threshold)

    semantic_keys = {
        "prediction_schema_version", "prediction_objective", "dataset_version",
        "detector_key", "issuance_time_utc", "target_interval_start_utc",
        "target_interval_end_utc", "horizon_seconds", "model_id", "feature_version",
        "availability_policy_version", "feature_snapshot_hash", "quality_flags",
        "prediction_scope", "evaluation_run_id",
        "prediction_mph", "onset_probability", "warning", "decision_threshold",
    }
    doc["semantic_hash"] = canonical_digest({k: doc[k] for k in semantic_keys if k in doc})
    return doc
