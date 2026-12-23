"""Shared batch/stream feature builder, labels, and baselines (Task A02).

Implements ``docs/ml-feature-contract.md`` v2:
- Exact five-minute UTC grid slots relative to issuance ``I`` and anchor ``A = I - 10 min``.
- Strict causal eligibility: ``interval_end <= I``, ``available_at_utc <= I``,
  ``replay_available_at_utc <= I``, and ``trusted_analytics_eligible == True``.
- Separate objective-specific labels for ``speed_15m`` and ``onset_15m``.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import math
from statistics import mean
from typing import Any, Dict, List, Optional, Sequence
from zoneinfo import ZoneInfo

from freewaypulse.storage.identity import digest as canonical_digest

PACIFIC_TZ = ZoneInfo("America/Los_Angeles")
FEATURE_VERSION_TRAFFIC = "feature-v2-traffic"
FEATURE_VERSION_WEATHER = "feature-v2-weather"
AVAILABILITY_POLICY_VERSION = "availability-v1"


def _utc(value: datetime | str) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _pop_std(values: List[float]) -> Optional[float]:
    if len(values) < 2:
        return None
    mu = sum(values) / len(values)
    return math.sqrt(sum((v - mu) ** 2 for v in values) / len(values))


def _is_eligible_at_issuance(row: Dict[str, Any], issuance_dt: datetime) -> bool:
    event_end = _utc(row.get("interval_end_utc") or (_utc(row["event_time_utc"]) + timedelta(minutes=5)))
    avail = _utc(row.get("available_at_utc") or (event_end + timedelta(minutes=5)))
    replay_avail_raw = row.get("replay_available_at_utc")
    replay_avail = _utc(replay_avail_raw) if replay_avail_raw is not None else avail
    return event_end <= issuance_dt and avail <= issuance_dt and replay_avail <= issuance_dt


def _select_as_of_weather(
    weather_rows: Sequence[Dict[str, Any]],
    issuance_dt: datetime,
    stale_after_seconds: int = 3600,
) -> Optional[Dict[str, Any]]:
    eligible = []
    for w in weather_rows:
        obs = _utc(w["observed_at_utc"])
        avail = _utc(w.get("available_at_utc") or obs)
        if obs <= issuance_dt and avail <= issuance_dt:
            eligible.append((obs, w))
    if not eligible:
        return None
    eligible.sort(key=lambda item: item[0], reverse=True)
    obs, chosen = eligible[0]
    age = (issuance_dt - obs).total_seconds()
    return {**chosen, "_age_seconds": age, "_stale": age > stale_after_seconds}


def build_feature_row(
    detector_key: str,
    issuance_time_utc: datetime | str,
    silver_rows: Sequence[Dict[str, Any]],
    dataset_version: str = "synthetic-phase03",
    weather_rows: Optional[Sequence[Dict[str, Any]]] = None,
    weather_dataset_version: Optional[str] = None,
    mapping_version: Optional[str] = None,
    weather_policy_version: Optional[str] = None,
    historical_speed_mean: Optional[float] = None,
) -> Dict[str, Any]:
    """Build one causal v2 feature vector for ``(detector_key, issuance_time_utc)``."""
    I = _utc(issuance_time_utc)
    A = I - timedelta(minutes=10)

    # Index eligible rows for this detector by slot start time
    slot_rows: Dict[datetime, Dict[str, Any]] = {}
    all_eligible_rows: List[Dict[str, Any]] = []
    contributing_revisions: List[str] = []

    for row in silver_rows:
        if row.get("detector_key") != detector_key:
            continue
        if not _is_eligible_at_issuance(row, I):
            continue
        slot_dt = _utc(row["event_time_utc"])
        all_eligible_rows.append(row)
        if row.get("trusted_analytics_eligible", True):
            slot_rows[slot_dt] = row
        if row.get("revision_id"):
            contributing_revisions.append(str(row["revision_id"]))

    def usable_speed(offset_min: int) -> Optional[float]:
        r = slot_rows.get(A - timedelta(minutes=offset_min))
        return None if r is None else r.get("usable_speed_mph")

    def usable_occ(offset_min: int) -> Optional[float]:
        r = slot_rows.get(A - timedelta(minutes=offset_min))
        return None if r is None else r.get("usable_occupancy_pct")

    def window_speeds(minutes: int) -> List[float]:
        slots = minutes // 5
        vals = [usable_speed(i * 5) for i in range(slots)]
        return [v for v in vals if v is not None]

    def window_occs(minutes: int) -> List[float]:
        slots = minutes // 5
        vals = [usable_occ(i * 5) for i in range(slots)]
        return [v for v in vals if v is not None]

    s_now = usable_speed(0)
    s_lag5 = usable_speed(5)
    s_lag10 = usable_speed(10)
    s_lag15 = usable_speed(15)
    sp15 = window_speeds(15)
    sp30 = window_speeds(30)
    sp60 = window_speeds(60)

    o_now = usable_occ(0)
    o_lag15 = usable_occ(15)
    oc15 = window_occs(15)

    # 30-min quality fractions over 6 expected active slots
    w30_starts = {A - timedelta(minutes=i * 5) for i in range(6)}
    w30_events = [r for r in all_eligible_rows if _utc(r["event_time_utc"]) in w30_starts]
    invalid_cnt = sum(
        1 for r in w30_events
        if set(r.get("quality_flags", [])) & {"invalid_speed_negative", "suspicious_speed_high", "invalid_occupancy", "invalid_countreadings"}
    )
    incomplete_cnt = sum(1 for r in w30_events if "incomplete_readings" in r.get("quality_flags", []))
    conflict_cnt = sum(1 for r in w30_events if "conflicting_revision" in r.get("quality_flags", []))
    received_slots = {_utc(r["event_time_utc"]) for r in w30_events}
    missing_slots = len(w30_starts - received_slots)

    anchor_row = slot_rows.get(A)
    reading_fraction_now = None
    if anchor_row is not None:
        exp_r = anchor_row.get("expected_readings")
        cnt_r = anchor_row.get("countreadings")
        if exp_r and exp_r > 0 and cnt_r is not None and cnt_r >= 0:
            reading_fraction_now = cnt_r / float(exp_r)

    # time_since_usable_seconds within past 60 min
    usable_ends = [
        _utc(r.get("interval_end_utc") or (_utc(r["event_time_utc"]) + timedelta(minutes=5)))
        for r in slot_rows.values()
        if r.get("usable_speed_mph") is not None and _utc(r["event_time_utc"]) >= I - timedelta(minutes=60)
    ]
    time_since_usable = (I - max(usable_ends)).total_seconds() if usable_ends else None

    local_dt = I.astimezone(PACIFIC_TZ)
    frac_hour = local_dt.hour + local_dt.minute / 60.0 + local_dt.second / 3600.0
    hour_sin = math.sin(2.0 * math.pi * frac_hour / 24.0)
    hour_cos = math.cos(2.0 * math.pi * frac_hour / 24.0)

    # Weather features (optional)
    use_weather = weather_rows is not None
    w_match = _select_as_of_weather(weather_rows, I) if weather_rows else None
    if w_match is None or w_match["_stale"]:
        w_temp = w_wind = w_vis = w_precip = None
        w_trace = w_rain = w_snow = w_fog = None
        w_age = None if w_match is None else w_match["_age_seconds"]
        w_missing = True
        w_stale = False if w_match is None else True
        w_cond_missing = True
    else:
        w_temp = w_match.get("temperature_c")
        w_wind = w_match.get("wind_mps")
        w_vis = w_match.get("visibility_m")
        w_precip = w_match.get("precipitation_report_mm")
        w_trace = w_match.get("trace")
        cond = w_match.get("conditions")
        if cond is None:
            w_rain = w_snow = w_fog = None
            w_cond_missing = True
        else:
            cond_str = str(cond).upper()
            w_rain = ("RA" in cond_str) or ("DZ" in cond_str)
            w_snow = "SN" in cond_str
            w_fog = "FG" in cond_str
            w_cond_missing = False
        w_age = w_match["_age_seconds"]
        w_missing = False
        w_stale = False

    feature_version = FEATURE_VERSION_WEATHER if use_weather else FEATURE_VERSION_TRAFFIC
    features: Dict[str, Any] = {
        "speed_now": s_now,
        "speed_lag5": s_lag5,
        "speed_lag10": s_lag10,
        "speed_lag15": s_lag15,
        "speed_mean_15": mean(sp15) if sp15 else None,
        "speed_mean_30": mean(sp30) if sp30 else None,
        "speed_mean_60": mean(sp60) if sp60 else None,
        "speed_std_15": _pop_std(sp15),
        "speed_std_30": _pop_std(sp30),
        "speed_delta5": (s_now - s_lag5) if (s_now is not None and s_lag5 is not None) else None,
        "speed_delta15": (s_now - s_lag15) if (s_now is not None and s_lag15 is not None) else None,
        "occupancy_now": o_now,
        "occupancy_mean_15": mean(oc15) if oc15 else None,
        "occupancy_count_15": len(oc15),
        "occupancy_delta15": (o_now - o_lag15) if (o_now is not None and o_lag15 is not None) else None,
        "coverage_15": len(sp15) / 3.0,
        "coverage_30": len(sp30) / 6.0,
        "coverage_60": len(sp60) / 12.0,
        "reading_fraction_now": reading_fraction_now,
        "invalid_fraction_30": invalid_cnt / 6.0,
        "incomplete_fraction_30": incomplete_cnt / 6.0,
        "conflict_fraction_30": conflict_cnt / 6.0,
        "missing_fraction_30": missing_slots / 6.0,
        "time_since_usable_seconds": time_since_usable,
        "historical_speed_mean": historical_speed_mean,
        "hour_sin": hour_sin,
        "hour_cos": hour_cos,
        "weekday": local_dt.weekday(),
        "weather_temperature_c": w_temp,
        "weather_wind_mps": w_wind,
        "weather_visibility_m": w_vis,
        "weather_precipitation_report_mm": w_precip,
        "weather_trace": w_trace,
        "weather_age_seconds": w_age,
        "weather_missing": w_missing,
        "weather_stale": w_stale,
        "weather_conditions_missing": w_cond_missing,
        "weather_rain_reported": w_rain,
        "weather_snow_reported": w_snow,
        "weather_fog_reported": w_fog,
    }

    # Add <X>_missing boolean indicators for nullable numeric features
    missing_flags = {
        f"{k}_missing": (v is None)
        for k, v in features.items()
        if not k.endswith("_missing") and not isinstance(v, bool) and k not in {"hour_sin", "hour_cos", "weekday", "occupancy_count_15"}
    }
    features.update(missing_flags)

    snapshot_payload = {
        "feature_version": feature_version,
        "dataset_version": dataset_version,
        "detector_key": detector_key,
        "issuance_time_utc": _iso_z(I),
        "availability_policy_version": AVAILABILITY_POLICY_VERSION,
        "weather_dataset_version": weather_dataset_version,
        "mapping_version": mapping_version,
        "weather_policy_version": weather_policy_version,
        "features": {k: features[k] for k in sorted(features)},
        "contributing_revisions": sorted(set(contributing_revisions)),
    }
    snapshot_hash = canonical_digest(snapshot_payload)

    return {
        "dataset_version": dataset_version,
        "detector_key": detector_key,
        "issuance_time_utc": _iso_z(I),
        "feature_version": feature_version,
        "availability_policy_version": AVAILABILITY_POLICY_VERSION,
        "weather_dataset_version": weather_dataset_version,
        "mapping_version": mapping_version,
        "weather_policy_version": weather_policy_version,
        "feature_snapshot_hash": snapshot_hash,
        "feature_quality_flags": sorted({
            fl
            for r in all_eligible_rows
            for fl in r.get("quality_flags", [])
        }),
        **features,
    }


def build_labels(
    detector_key: str,
    issuance_time_utc: datetime | str,
    silver_rows: Sequence[Dict[str, Any]],
) -> Dict[str, Dict[str, Any]]:
    """Build separate ``speed_15m`` and ``onset_15m`` label rows for ``(detector_key, I)``."""
    I = _utc(issuance_time_utc)
    by_slot: Dict[datetime, Dict[str, Any]] = {}
    for row in silver_rows:
        if row.get("detector_key") == detector_key and row.get("trusted_analytics_eligible", True):
            by_slot[_utc(row["event_time_utc"])] = row

    def usable_at(dt: datetime) -> Optional[float]:
        r = by_slot.get(dt)
        return None if r is None else r.get("usable_speed_mph")

    # 1. Speed label: [I+15, I+20)
    speed_target_start = I + timedelta(minutes=15)
    speed_target_end = I + timedelta(minutes=20)
    speed_val = usable_at(speed_target_start)
    speed_row = by_slot.get(speed_target_start)
    speed_label = {
        "detector_key": detector_key,
        "issuance_time_utc": _iso_z(I),
        "prediction_objective": "speed_15m",
        "target_interval_start_utc": _iso_z(speed_target_start),
        "target_interval_end_utc": _iso_z(speed_target_end),
        "speed_target_mph": speed_val,
        "onset_15m": None,
        "label_status": "valid" if speed_val is not None else "incomplete_target",
        "label_available_at_utc": _iso_z(_utc(speed_row.get("available_at_utc") or (speed_target_end + timedelta(minutes=5)))) if speed_val is not None and speed_row else None,
    }

    # 2. Onset label: pre-issuance [I-5, I) >= 40, plus [I, I+5), [I+5, I+10), [I+10, I+15)
    pre_dt = I - timedelta(minutes=5)
    pre_speed = usable_at(pre_dt)
    future_dts = [I, I + timedelta(minutes=5), I + timedelta(minutes=10)]
    future_speeds = [usable_at(dt) for dt in future_dts]

    onset_val: Optional[int] = None
    onset_start = onset_end = onset_avail = None
    if pre_speed is None or any(s is None for s in future_speeds):
        onset_status = "incomplete_target"
    elif pre_speed < 40.0:
        onset_status = "already_congested_at_issuance"
    else:
        onset_status = "valid"
        low_idx = next((idx for idx, s in enumerate(future_speeds) if s is not None and s < 40.0), None)
        onset_val = 1 if low_idx is not None else 0
        if low_idx is not None:
            onset_start = _iso_z(future_dts[low_idx])
            onset_end = _iso_z(future_dts[low_idx] + timedelta(minutes=5))
        onset_avail = _iso_z(I + timedelta(minutes=20))

    onset_label = {
        "detector_key": detector_key,
        "issuance_time_utc": _iso_z(I),
        "prediction_objective": "onset_15m",
        "target_interval_start_utc": _iso_z(I),
        "target_interval_end_utc": _iso_z(I + timedelta(minutes=15)),
        "speed_target_mph": None,
        "onset_15m": onset_val,
        "label_status": onset_status,
        "onset_interval_start_utc": onset_start,
        "onset_interval_end_utc": onset_end,
        "label_available_at_utc": onset_avail,
    }

    return {"speed_15m": speed_label, "onset_15m": onset_label}


def persistence_speed_baseline(feature_row: Dict[str, Any]) -> Optional[float]:
    """Persistence baseline: predict ``speed_now``."""
    return feature_row.get("speed_now")
