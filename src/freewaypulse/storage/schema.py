"""Validate serving records; hashing excludes only declared audit fields."""
from datetime import timedelta
from .identity import component, digest, integer, number, require, utc, utc_text

TRAFFIC = {
    "mean_speed_mph": "double", "mean_occupancy_pct": "double", "expected_detector_count": "long",
    "received_detector_count": "long", "usable_speed_count": "long", "coverage": "double",
    "traffic_state": "string", "persistent_congestion": "boolean",
}
QUALITY = {k: "long" for k in ("expected_record_count", "received_record_count", "usable_speed_count",
           "missing_record_count", "invalid_occupancy_count", "suspicious_speed_count",
           "incomplete_readings_count", "conflicting_event_count")}
QUALITY["coverage"] = "double"
COMMON_PREDICTION = ("prediction_schema_version prediction_objective dataset_version detector_key issuance_time_utc "
    "target_interval_start_utc target_interval_end_utc horizon_seconds model_id feature_version "
    "availability_policy_version feature_snapshot_hash quality_flags prediction_scope evaluation_run_id").split()
TIME_FIELDS = {"window_start_utc", "window_end_utc", "issuance_time_utc", "target_interval_start_utc",
               "target_interval_end_utc", "generated_at_utc", "updated_at_utc"}
AUDIT = {"generated_at_utc", "emission_delay_seconds", "run_id", "updated_at_utc", "layer", "revision"}


def normalize(collection, row, dataset):
    row = dict(row)
    if collection == "predictions":
        require(set(COMMON_PREDICTION).issubset(row), "Missing common prediction fields")
        require(integer(row.get("prediction_schema_version"), "prediction_schema_version") == 2, "Expected prediction v2")
        require(row.get("dataset_version") == dataset, "Prediction dataset mismatch")
        for field in ("detector_key", "model_id", "feature_version", "availability_policy_version", "feature_snapshot_hash", "run_id"):
            component(row.get(field), field)
        issue = utc(row["issuance_time_utc"])
        require(issue.microsecond == 0 and int(issue.timestamp()) % 300 == 0, "Issuance must be on five-minute grid")
        require(integer(row.get("horizon_seconds"), "horizon") == 900, "Expected 900-second horizon")
        objective = row.get("prediction_objective")
        if objective == "speed_15m":
            require(row["model_id"].startswith("speed-"), "Speed model namespace required")
            require(not any(k in row for k in ("onset_probability", "warning", "decision_threshold")), "Mixed prediction objectives")
            row["prediction_mph"] = number(row.get("prediction_mph"), "prediction_mph", 0)
            target_start, target_end = issue + timedelta(minutes=15), issue + timedelta(minutes=20)
            objective_fields = ["prediction_mph"]
        else:
            require(objective == "onset_15m" and row["model_id"].startswith("onset-"), "Invalid onset objective/model")
            require("prediction_mph" not in row, "Mixed prediction objectives")
            for field in ("onset_probability", "decision_threshold"):
                row[field] = number(row.get(field), field, 0, 1)
            require(type(row.get("warning")) is bool and row["warning"] == (row["onset_probability"] >= row["decision_threshold"]), "Inconsistent warning")
            target_start, target_end = issue, issue + timedelta(minutes=15)
            objective_fields = ["onset_probability", "decision_threshold", "warning"]
        require(utc(row["target_interval_start_utc"]) == target_start and utc(row["target_interval_end_utc"]) == target_end, "Incorrect target interval")
        scope = row.get("prediction_scope")
        if scope == "issued":
            require(row.get("evaluation_run_id") is None, "Issued prediction cannot have an evaluation run")
        else:
            evaluation = component(row.get("evaluation_run_id"), "evaluation_run_id")
            require(scope == "evaluation:" + evaluation, "Invalid evaluation scope")
        require(isinstance(row.get("quality_flags"), list) and all(isinstance(v, str) for v in row["quality_flags"]), "Invalid quality flags")
        row["quality_flags"] = sorted(set(row["quality_flags"]))
        row["horizon_seconds"] = 900
        row["prediction_schema_version"] = 2
        require("emission_delay_seconds" in row, "Supply actual emission delay; do not manufacture zero")
        row["emission_delay_seconds"] = number(row["emission_delay_seconds"], "emission delay", 0)
        require("generated_at_utc" in row, "Prediction emission timestamp required")
        key = "|".join([dataset, row["detector_key"], utc_text(issue), "900", row["model_id"], row["feature_version"], scope])
        semantic = {k: row[k] for k in COMMON_PREDICTION + objective_fields}
    else:
        require(collection in ("traffic_windows", "quality_windows"), "Unknown serving collection")
        require(row.get("dataset_id", dataset) == dataset, "Aggregate dataset mismatch")
        row["dataset_id"] = dataset
        for field in ("entity_key", "policy_version"):
            component(row.get(field), field)
        start, end = utc(row["window_start_utc"]), utc(row["window_end_utc"])
        seconds = int((end - start).total_seconds())
        require(start.microsecond == end.microsecond == 0 and seconds > 0 and seconds % 300 == 0
                and int(start.timestamp()) % 300 == 0, "Invalid aggregate window")
        row["window_seconds"] = seconds
        row.setdefault("tombstone", False)
        require(type(row["tombstone"]) is bool, "Invalid tombstone")
        fields = TRAFFIC if collection == "traffic_windows" else QUALITY
        nullable_counts = {"expected_detector_count", "expected_record_count", "missing_record_count"}
        for field, kind in fields.items():
            require(field in row, "Missing aggregate field: " + field)
            if kind == "long":
                row[field] = None if field in nullable_counts and row[field] is None else integer(row[field], field)
            elif kind == "double":
                maximum = 1 if field == "coverage" else 100 if field == "mean_occupancy_pct" else None
                row[field] = number(row[field], field, 0, maximum, nullable=True)
            elif kind == "boolean":
                require(row[field] is None or type(row[field]) is bool, "Invalid boolean field")
            else:
                require(row[field] in {"FREE", "MODERATE", "CONGESTED", "SEVERE", "UNKNOWN"}, "Invalid traffic state")
        if row["tombstone"]:
            require(row.get("mean_speed_mph") is None and row.get("coverage") is None, "Tombstone must be unknown")
            if collection == "traffic_windows":
                require(row["traffic_state"] == "UNKNOWN", "Tombstone cannot carry a traffic claim")
        received = row["received_detector_count"] if collection == "traffic_windows" else row["received_record_count"]
        require(row["usable_speed_count"] <= received, "Usable count exceeds received count")
        expected_count = row["expected_detector_count"] if collection == "traffic_windows" else row["expected_record_count"]
        if expected_count is None:
            require(row["coverage"] is None, "Unknown membership requires unknown coverage")
            if collection == "quality_windows":
                require(row["missing_record_count"] is None, "Unknown expected count requires unknown missing count")
        if collection == "traffic_windows" and row["mean_speed_mph"] is None:
            require(row["usable_speed_count"] == 0 and row["traffic_state"] == "UNKNOWN", "Missing speed cannot carry a traffic claim")
        key = "|".join([dataset, row["entity_key"], utc_text(start), str(seconds), row["policy_version"]])
        semantic = {k: v for k, v in row.items() if k not in AUDIT | {"_id", "semantic_sha256"}}
    for field in TIME_FIELDS & row.keys():
        row[field] = utc(row[field])
    require(row.get("_id", key) == key, "Supplied key disagrees with deterministic key")
    row["_id"] = key
    for field in TIME_FIELDS & semantic.keys():
        semantic[field] = utc_text(row[field])
    # Reject unknown columns rather than dropping caller measurements during Parquet conversion.
    allowed = set(column_types(collection)) | {"_id", "semantic_sha256"}
    require(not (row.keys() - allowed), "Unknown serving fields: " + str(sorted(row.keys() - allowed)))
    return row, semantic


def semantic_hash(collection, row, dataset, lineage):
    normalized, semantic = normalize(collection, row, dataset)
    # Prediction equality excludes processing lineage, per F01; aggregates bind input lineage.
    return normalized, digest(semantic if collection == "predictions" else {"record": semantic, "lineage": lineage})


def column_types(collection):
    if collection == "predictions":
        fields = {k: "string" for k in COMMON_PREDICTION}
        fields.update({"prediction_schema_version": "long", "horizon_seconds": "long", "quality_flags": "array<string>",
                       "prediction_mph": "double", "onset_probability": "double", "warning": "boolean", "decision_threshold": "double",
                       "emission_delay_seconds": "double", "generated_at_utc": "timestamp", "run_id": "string"})
        for k in ("issuance_time_utc", "target_interval_start_utc", "target_interval_end_utc"):
            fields[k] = "timestamp"
    else:
        fields = {"dataset_id": "string", "entity_key": "string", "window_start_utc": "timestamp", "window_end_utc": "timestamp",
                  "window_seconds": "long", "policy_version": "string", "layer": "string", "revision": "long", "run_id": "string",
                  "updated_at_utc": "timestamp", "tombstone": "boolean"}
        fields.update(TRAFFIC if collection == "traffic_windows" else QUALITY)
    return {"_id": "string", **fields}
