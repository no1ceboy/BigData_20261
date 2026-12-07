"""D01: Bounded IEM ASOS weather feasibility pilot, station mapping, and gate evaluation.

Planned CLI interface (docs/implementation-handoff.md):
    python -m freewaypulse.data.weather --config <weather-pilot.json> --probe
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime, timedelta
import io
import json
import math
import os
from pathlib import Path
import sys
import time
from typing import Any
import urllib.parse

import pyarrow as pa
import pyarrow.parquet as pq

from freewaypulse.data.common import (
    atomic_write_bytes,
    atomic_write_json,
    build_evidence_manifest,
    format_utc_iso,
    http_get_with_retry,
    parse_utc_timestamp,
    sha256_bytes,
    sha256_file,
    sha256_portal_json_v1,
    utc_now,
)

EARTH_RADIUS_KM = 6371.0
MISSING_TOKENS = {"", "M", "m", "null", "NULL", "None", "none"}

TRAFFIC_WEATHER_MAP_SCHEMA = pa.schema(
    [
        ("detector_key", pa.string()),
        ("weather_station_key", pa.string()),
        ("distance_km", pa.float64()),
        ("valid_from_utc", pa.timestamp("us", tz="UTC")),
        ("valid_to_utc", pa.timestamp("us", tz="UTC")),
        ("mapping_version", pa.string()),
        ("mapping_status", pa.string()),
        ("evidence_ref", pa.string()),
    ]
)


def _expand_path(raw: str | Path) -> Path:
    return Path(os.path.expandvars(str(raw)))


def _atomic_write_parquet(table: pa.Table, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".partial")
    pq.write_table(table, tmp)
    tmp.replace(path)


def _intervals_overlap(
    a_start: datetime,
    a_end: datetime | None,
    b_start: datetime,
    b_end: datetime | None,
) -> bool:
    a_lt_b_end = True if b_end is None else a_start < b_end
    b_lt_a_end = True if a_end is None else b_start < a_end
    return a_lt_b_end and b_lt_a_end


def haversine_km(lon1: float, lat1: float, lon2: float, lat2: float) -> float:
    """Great-circle distance in kilometers using Earth radius 6371 km."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    return 2.0 * EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(a)))


def parse_or_asos_stations(
    geojson_payload: dict[str, Any],
    candidate_ids: list[str],
) -> dict[str, dict[str, Any]]:
    """Extract and validate candidate stations from IEM OR_ASOS GeoJSON."""
    wanted = {s.upper() for s in candidate_ids}
    stations: dict[str, dict[str, Any]] = {}
    for feat in geojson_payload.get("features", []):
        props = feat.get("properties") or {}
        sid = str(feat.get("id") or props.get("sid") or "").strip().upper()
        if sid not in wanted:
            continue
        coords = (feat.get("geometry") or {}).get("coordinates") or []
        if len(coords) < 2:
            raise ValueError(f"Weather station {sid} missing coordinates")
        lon, lat = float(coords[0]), float(coords[1])
        if not (-180.0 <= lon <= 180.0 and -90.0 <= lat <= 90.0):
            raise ValueError(f"Weather station {sid} coordinates out of bounds: ({lon}, {lat})")
        stations[sid] = {
            "sid": sid,
            "weather_station_key": f"iem:OR_ASOS:{sid}",
            "sname": props.get("sname"),
            "longitude": lon,
            "latitude": lat,
            "elevation": props.get("elevation"),
            "archive_begin": props.get("archive_begin"),
            "archive_end": props.get("archive_end"),
            "tzname": props.get("tzname"),
            "online": props.get("online"),
        }
    return stations


def build_traffic_weather_map(
    *,
    detectors_rows: list[dict[str, Any]],
    stations_rows: list[dict[str, Any]],
    weather_stations: dict[str, dict[str, Any]],
    mapping_version: str,
    max_distance_km: float = 50.0,
) -> tuple[pa.Table, dict[str, Any]]:
    """Map each detector to nearest candidate weather station within max_distance_km.

    Preserves distinct station effective intervals; ambiguous (>1 overlapping station
    intervals) or unverified/missing EPSG:4326 coordinates remain unmapped.
    """
    stations_by_key: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for s in stations_rows:
        stations_by_key[s["station_key"]].append(s)
    candidates = sorted(weather_stations.values(), key=lambda x: x["weather_station_key"])

    map_rows: list[dict[str, Any]] = []
    status_counts: Counter[str] = Counter()
    by_corridor_station: dict[str, Counter[str]] = defaultdict(Counter)
    distances_by_corridor: dict[str, list[float]] = defaultdict(list)

    for det in detectors_rows:
        det_key = det["detector_key"]
        st_key = det.get("station_key")
        det_from = det["effective_from_utc"]
        det_to = det.get("effective_to_utc")
        corridor = f"{det.get('highway') or 'UNKNOWN'} {det.get('direction') or 'UNKNOWN'}".strip()

        matching_stations: list[dict[str, Any]] = []
        if st_key and st_key in stations_by_key:
            matching_stations = [
                s
                for s in stations_by_key[st_key]
                if _intervals_overlap(det_from, det_to, s["effective_from_utc"], s.get("effective_to_utc"))
            ]
        st = matching_stations[0] if len(matching_stations) == 1 else None

        lon = st.get("longitude") if st else None
        lat = st.get("latitude") if st else None
        crs = st.get("crs") if st else None

        if (
            st is None
            or crs != "EPSG:4326"
            or lon is None
            or lat is None
            or not (-180.0 <= lon <= 180.0 and -90.0 <= lat <= 90.0)
        ):
            reason = (
                "unmapped:ambiguous_station_intervals"
                if len(matching_stations) > 1
                else "unmapped:missing_or_unverified_epsg4326_coordinates"
            )
            map_rows.append(
                {
                    "detector_key": det_key,
                    "weather_station_key": None,
                    "distance_km": None,
                    "valid_from_utc": det_from,
                    "valid_to_utc": det_to,
                    "mapping_version": mapping_version,
                    "mapping_status": "unmapped",
                    "evidence_ref": reason,
                }
            )
            status_counts["unmapped"] += 1
            by_corridor_station[corridor]["unmapped"] += 1
            continue

        ranked = sorted(
            (
                (haversine_km(lon, lat, ws["longitude"], ws["latitude"]), ws["weather_station_key"])
                for ws in candidates
            ),
            key=lambda item: (item[0], item[1]),
        )
        if ranked and ranked[0][0] <= max_distance_km:
            dist_km, ws_key = ranked[0]
            dist_km = round(dist_km, 4)
            map_rows.append(
                {
                    "detector_key": det_key,
                    "weather_station_key": ws_key,
                    "distance_km": dist_km,
                    "valid_from_utc": det_from,
                    "valid_to_utc": det_to,
                    "mapping_version": mapping_version,
                    "mapping_status": "proposed_nearest",
                    "evidence_ref": f"haversine_6371km:{st_key}->{ws_key}",
                }
            )
            status_counts["proposed_nearest"] += 1
            by_corridor_station[corridor][ws_key] += 1
            distances_by_corridor[corridor].append(dist_km)
        else:
            nearest_dist = round(ranked[0][0], 4) if ranked else None
            map_rows.append(
                {
                    "detector_key": det_key,
                    "weather_station_key": None,
                    "distance_km": nearest_dist,
                    "valid_from_utc": det_from,
                    "valid_to_utc": det_to,
                    "mapping_version": mapping_version,
                    "mapping_status": "unmapped_beyond_threshold",
                    "evidence_ref": f"exceeds_max_distance_{max_distance_km}km",
                }
            )
            status_counts["unmapped_beyond_threshold"] += 1
            by_corridor_station[corridor]["unmapped_beyond_threshold"] += 1

    table = pa.Table.from_pylist(map_rows, schema=TRAFFIC_WEATHER_MAP_SCHEMA)
    summary = {
        "mapping_version": mapping_version,
        "max_distance_km": max_distance_km,
        "total_detector_rows": len(map_rows),
        "status_counts": dict(status_counts),
        "by_corridor_station": {k: dict(v) for k, v in sorted(by_corridor_station.items())},
        "distance_km_summary_by_corridor": {
            k: {
                "min": round(min(v), 3),
                "median": round(sorted(v)[len(v) // 2], 3),
                "max": round(max(v), 3),
                "mapped_count": len(v),
            }
            for k, v in sorted(distances_by_corridor.items())
            if v
        },
    }
    return table, summary


def _parse_optional_float(raw_value: str | None) -> tuple[float | None, bool]:
    if raw_value is None:
        return None, True
    text = raw_value.strip()
    if text in MISSING_TOKENS:
        return None, True
    try:
        val = float(text)
        if math.isnan(val) or math.isinf(val):
            return None, True
        return val, False
    except ValueError:
        return None, True


def normalize_asos_csv_row(
    row: dict[str, str],
    *,
    dataset_version: str,
    metadata_version: str,
    raw_ref: str,
    retrieved_at_utc: str,
    availability_lag_minutes: int = 15,
) -> dict[str, Any]:
    """Normalize one IEM ASOS CSV row according to docs/weather-contract.md."""
    station = (row.get("station") or "").strip().upper()
    if not station:
        raise ValueError("Empty station in ASOS row")
    ws_key = f"iem:OR_ASOS:{station}"

    observed_dt = parse_utc_timestamp(row.get("valid"))
    if observed_dt is None:
        raise ValueError(f"Invalid valid timestamp in ASOS row: {row.get('valid')!r}")

    string_row = {str(k): ("" if v is None else str(v)) for k, v in row.items()}
    payload_sha256 = sha256_portal_json_v1(string_row)
    event_id = f"{ws_key}|{format_utc_iso(observed_dt)}"
    revision_id = f"{event_id}|{payload_sha256}"

    quality_flags: list[str] = []

    # tmpf -> temperature_c
    tmpf, tmp_missing = _parse_optional_float(row.get("tmpf"))
    temp_c: float | None = None
    if tmp_missing:
        quality_flags.append("missing_temperature")
    else:
        assert tmpf is not None
        cand_c = (tmpf - 32.0) * 5.0 / 9.0
        if cand_c < -90.0 or cand_c > 60.0:
            quality_flags.append("suspicious_temperature")
            temp_c = None
        else:
            temp_c = round(cand_c, 6)

    # sknt -> wind_mps
    sknt, wind_missing = _parse_optional_float(row.get("sknt"))
    wind_mps: float | None = None
    if wind_missing:
        quality_flags.append("missing_wind")
    else:
        assert sknt is not None
        cand_w = sknt * 0.5144444444
        if cand_w < 0.0:
            quality_flags.append("invalid_wind_negative")
            wind_mps = None
        elif cand_w > 100.0:
            quality_flags.append("suspicious_wind_high")
            wind_mps = None
        else:
            wind_mps = round(cand_w, 6)

    # vsby -> visibility_m
    vsby, vsby_missing = _parse_optional_float(row.get("vsby"))
    vis_m: float | None = None
    if vsby_missing:
        quality_flags.append("missing_visibility")
    else:
        assert vsby is not None
        cand_v = vsby * 1609.344
        if cand_v < 0.0:
            quality_flags.append("invalid_visibility_negative")
            vis_m = None
        elif cand_v > 100000.0:
            quality_flags.append("suspicious_visibility_high")
            vis_m = None
        else:
            vis_m = round(cand_v, 6)

    # p01i -> precipitation_report_mm + precipitation_trace
    p01i_raw = (row.get("p01i") or "").strip()
    precip_mm: float | None = None
    precip_trace = False
    if p01i_raw in MISSING_TOKENS:
        quality_flags.append("missing_precipitation")
    else:
        p_val, p_missing = _parse_optional_float(p01i_raw)
        if p_missing or p_val is None:
            quality_flags.append("missing_precipitation")
        elif abs(p_val - 0.0001) < 1e-9:
            precip_mm = None
            precip_trace = True
            quality_flags.append("precipitation_trace")
        elif p_val < 0.0:
            quality_flags.append("invalid_precipitation_negative")
            precip_mm = None
        else:
            precip_mm = round(p_val * 25.4, 6)

    # wxcodes -> condition_codes + conditions_missing
    wx_raw = (row.get("wxcodes") or "").strip()
    if wx_raw in MISSING_TOKENS:
        condition_codes: list[str] | None = None
        conditions_missing = True
    else:
        condition_codes = [tok for tok in wx_raw.split() if tok]
        conditions_missing = len(condition_codes) == 0

    lon, _ = _parse_optional_float(row.get("lon"))
    lat, _ = _parse_optional_float(row.get("lat"))
    if lon is not None and not (-180.0 <= lon <= 180.0):
        quality_flags.append("invalid_longitude")
        lon = None
    if lat is not None and not (-90.0 <= lat <= 90.0):
        quality_flags.append("invalid_latitude")
        lat = None

    avail_dt = observed_dt + timedelta(minutes=availability_lag_minutes)

    return {
        "schema_version": 1,
        "weather_event_id": event_id,
        "revision_id": revision_id,
        "payload_sha256": payload_sha256,
        "source": "iem_asos",
        "dataset_version": dataset_version,
        "weather_station_key": ws_key,
        "station_sid": station,
        "observed_at_utc": observed_dt,
        "measurement_start_utc": None,
        "measurement_end_utc": observed_dt,
        "interval_basis": "source_report",
        "temperature_c": temp_c,
        "wind_mps": wind_mps,
        "visibility_m": vis_m,
        "precipitation_report_mm": precip_mm,
        "precipitation_trace": precip_trace,
        "condition_codes": condition_codes,
        "conditions_missing": conditions_missing,
        "longitude": lon,
        "latitude": lat,
        "source_published_at_utc": None,
        "available_at_utc": avail_dt,
        "availability_basis": f"assumed_observation_plus_{availability_lag_minutes}min",
        "retrieved_at_utc": retrieved_at_utc,
        "raw_ref": raw_ref,
        "quality_flags": sorted(set(quality_flags)),
        "metadata_version": metadata_version,
    }


def _resolve_observation_cutoffs(
    obs: dict[str, Any],
    *,
    assumed_lag_minutes: int | None,
) -> tuple[datetime | None, datetime | None, str | None]:
    """Resolve canonical (available_at_utc, arrival_at_utc, rejection_reason).

    - Rejects verified publication before measurement_end_utc.
    - Preserves known source_published_at_utc or non-assumed available_at_utc during lag sensitivity.
    - Only varies assumed availability when assumed_lag_minutes is provided.
    """
    obs_t = obs["observed_at_utc"]
    meas_end = obs.get("measurement_end_utc") or obs_t
    pub_t = obs.get("source_published_at_utc")

    if pub_t is not None:
        if pub_t < meas_end:
            return None, None, "invalid_publication_before_measurement_end"
        avail_t = pub_t
    else:
        basis = str(obs.get("availability_basis") or "")
        stored_avail = obs.get("available_at_utc")
        if stored_avail is not None and not basis.startswith("assumed_"):
            if stored_avail < meas_end:
                return None, None, "invalid_availability_before_measurement_end"
            avail_t = stored_avail
        elif assumed_lag_minutes is not None:
            avail_t = obs_t + timedelta(minutes=assumed_lag_minutes)
        elif stored_avail is not None:
            avail_t = stored_avail
        else:
            avail_t = obs_t + timedelta(minutes=15)

    arrival_t = obs.get("replay_available_at_utc") or obs.get("arrival_at_utc") or avail_t
    return avail_t, arrival_t, None


def resolve_weather_revisions(
    observations: list[dict[str, Any]],
) -> tuple[dict[str, list[dict[str, Any]]], int, int]:
    """Static helper: deduplicate identical payloads and count equal-time conflicts."""
    grouped: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    exact_duplicates = 0
    for obs in observations:
        eid = obs["weather_event_id"]
        sha = obs["payload_sha256"]
        if sha in grouped[eid]:
            exact_duplicates += 1
        else:
            grouped[eid][sha] = obs

    by_station: dict[str, list[dict[str, Any]]] = defaultdict(list)
    conflicts = 0
    for eid, revs in grouped.items():
        if len(revs) > 1:
            conflicts += 1
            continue
        only_obs = next(iter(revs.values()))
        by_station[only_obs["weather_station_key"]].append(only_obs)

    for ws_key in by_station:
        by_station[ws_key].sort(key=lambda r: r["observed_at_utc"])

    return by_station, exact_duplicates, conflicts


def select_asof_weather(
    station_observations: list[dict[str, Any]],
    issuance_utc: datetime,
    *,
    availability_lag_minutes: int | None = 15,
    max_age_minutes: int = 120,
    decisions: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Point-in-time causal as-of weather join per docs/weather-contract.md.

    - Filters strictly by observed_at <= issuance, available_at <= issuance, arrival_at <= issuance.
    - Rejects verified publication before measurement_end_utc.
    - Resolves revisions using ONLY evidence available by issuance_utc so a later-arriving
      conflict cannot retroactively erase a previously eligible observation.
    - Respects decision_at_utc cutoffs for conflict resolution.
    """
    available_by_event: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    rejected_invalid_pub = 0
    exact_dups = 0

    for obs in station_observations:
        obs_t = obs["observed_at_utc"]
        avail_t, arrival_t, err = _resolve_observation_cutoffs(
            obs, assumed_lag_minutes=availability_lag_minutes
        )
        if err is not None:
            rejected_invalid_pub += 1
            continue
        assert avail_t is not None and arrival_t is not None
        if obs_t > issuance_utc or avail_t > issuance_utc or arrival_t > issuance_utc:
            continue
        # If row itself carries a pending resolution decision cutoff in the future, exclude until decided
        row_decision_t = obs.get("decision_at_utc")
        if row_decision_t is not None and row_decision_t > issuance_utc:
            continue

        eid = obs["weather_event_id"]
        sha = obs["payload_sha256"]
        if sha in available_by_event[eid]:
            exact_dups += 1
        else:
            available_by_event[eid][sha] = obs

    eligible: list[dict[str, Any]] = []
    unresolved_conflicts = 0

    for eid, revs in available_by_event.items():
        if len(revs) == 1:
            eligible.append(next(iter(revs.values())))
            continue
        # Multiple distinct payloads for the same weather_event_id are available at issuance_utc
        dec = (decisions or {}).get(eid)
        if dec is not None:
            dec_t = dec.get("decided_at_utc")
            sel_rev_id = dec.get("selected_revision_id")
            if dec_t is not None and dec_t <= issuance_utc and sel_rev_id:
                matched = [r for r in revs.values() if r.get("revision_id") == sel_rev_id]
                if len(matched) == 1:
                    eligible.append(matched[0])
                    continue
        unresolved_conflicts += 1

    if not eligible:
        return {
            "status": "weather_missing",
            "selected": None,
            "age_minutes": None,
            "future_join": False,
            "unresolved_conflicts": unresolved_conflicts,
            "rejected_invalid_publication": rejected_invalid_pub,
            "exact_duplicates": exact_dups,
        }

    selected = max(eligible, key=lambda r: r["observed_at_utc"])
    age_min = (issuance_utc - selected["observed_at_utc"]).total_seconds() / 60.0
    future_join = selected["observed_at_utc"] > issuance_utc
    if age_min > max_age_minutes:
        return {
            "status": "weather_stale",
            "selected": selected,
            "age_minutes": round(age_min, 2),
            "future_join": future_join,
            "unresolved_conflicts": unresolved_conflicts,
            "rejected_invalid_publication": rejected_invalid_pub,
            "exact_duplicates": exact_dups,
        }
    return {
        "status": "matched",
        "selected": selected,
        "age_minutes": round(age_min, 2),
        "future_join": future_join,
        "unresolved_conflicts": unresolved_conflicts,
        "rejected_invalid_publication": rejected_invalid_pub,
        "exact_duplicates": exact_dups,
    }


def evaluate_weather_pilot(
    *,
    observations: list[dict[str, Any]],
    slices: list[dict[str, Any]],
    cohort_stations: list[str],
    corridor_station_detector_counts: dict[str, dict[str, int]],
    expected_corridors: list[str] | None = None,
    expected_months: list[str] | None = None,
    availability_lag_minutes: int | None = 15,
    max_age_minutes: int = 120,
    gates: dict[str, float] | None = None,
    decisions: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Evaluate weather-contract gates strictly on declared cohort stations and windows.

    - Never silently passes missing or unsampled expected corridor/months.
    - Reports numerators/denominators separately for eligible detector issuances,
      overall corridor issuances (including unmapped detectors), and station-tick diagnostics.
    - Keeps exploratory station diagnostics separate from matched-observation G3/G4/conflict metrics.
    """
    gate_cfg = {
        "min_coverage": 0.90,
        "min_core_nonmissing": 0.95,
        "min_precip_nonmissing": 0.80,
        **(gates or {}),
    }

    cohort_set = set(cohort_stations)
    obs_by_station: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for obs in observations:
        if obs["weather_station_key"] in cohort_set:
            obs_by_station[obs["weather_station_key"]].append(obs)

    slice_months = sorted(
        {
            parse_utc_timestamp(sl["start_utc"]).strftime("%Y-%m")  # type: ignore[union-attr]
            for sl in slices
            if parse_utc_timestamp(sl.get("start_utc")) is not None
        }
    )
    months_to_eval = sorted(set(expected_months)) if expected_months else slice_months
    corridors_to_eval = (
        sorted(set(expected_corridors))
        if expected_corridors
        else sorted(corridor_station_detector_counts.keys())
    )

    per_station_month: dict[str, dict[str, Counter[str]]] = {
        ws_key: {m: Counter() for m in months_to_eval} for ws_key in sorted(cohort_set)
    }
    future_joins = 0
    total_matched_ticks = 0
    total_unresolved_conflict_events = 0
    total_rejected_invalid_pub = 0
    nonmissing_counts: Counter[str] = Counter()

    # Count static exact duplicates & unresolved conflicts strictly within the cohort observations
    _, cohort_exact_dups, cohort_static_conflicts = resolve_weather_revisions(
        [o for o in observations if o["weather_station_key"] in cohort_set]
    )

    for sl in slices:
        s_start = parse_utc_timestamp(sl["start_utc"])
        s_end = parse_utc_timestamp(sl["end_utc"])
        assert s_start is not None and s_end is not None
        month_key = s_start.strftime("%Y-%m")
        if month_key not in months_to_eval:
            continue

        sl_allowed_ws = {
            f"iem:OR_ASOS:{s.upper()}" for s in sl.get("stations", [])
        } & cohort_set
        if not sl.get("stations"):
            sl_allowed_ws = set(cohort_set)

        tick = s_start
        ticks: list[datetime] = []
        while tick < s_end:
            ticks.append(tick)
            tick += timedelta(minutes=5)

        for ws_key in sorted(sl_allowed_ws):
            obs_list = obs_by_station.get(ws_key, [])
            for t in ticks:
                res = select_asof_weather(
                    obs_list,
                    t,
                    availability_lag_minutes=availability_lag_minutes,
                    max_age_minutes=max_age_minutes,
                    decisions=decisions,
                )
                if res["future_join"]:
                    future_joins += 1
                if res["unresolved_conflicts"] > 0:
                    total_unresolved_conflict_events += res["unresolved_conflicts"]
                if res["rejected_invalid_publication"] > 0:
                    total_rejected_invalid_pub += res["rejected_invalid_publication"]

                per_station_month[ws_key][month_key]["total_ticks"] += 1
                per_station_month[ws_key][month_key][res["status"]] += 1
                if res["status"] == "matched" and res["selected"] is not None:
                    total_matched_ticks += 1
                    sel = res["selected"]
                    if sel["temperature_c"] is not None:
                        nonmissing_counts["temperature_c"] += 1
                    if sel["wind_mps"] is not None:
                        nonmissing_counts["wind_mps"] += 1
                    if sel["visibility_m"] is not None:
                        nonmissing_counts["visibility_m"] += 1
                    if sel["precipitation_report_mm"] is not None or sel["precipitation_trace"]:
                        nonmissing_counts["precipitation"] += 1

    # Exploratory station-tick diagnostic (strictly cohort stations only)
    station_tick_diagnostic: dict[str, dict[str, Any]] = {}
    for ws_key in sorted(cohort_set):
        station_tick_diagnostic[ws_key] = {}
        for m in months_to_eval:
            cnt = per_station_month[ws_key][m]
            tot = cnt["total_ticks"]
            matched = cnt["matched"]
            station_tick_diagnostic[ws_key][m] = {
                "total_ticks": tot,
                "matched": matched,
                "weather_stale": cnt["weather_stale"],
                "weather_missing": cnt["weather_missing"],
                "coverage": round(matched / tot, 4) if tot > 0 else None,
            }

    # Corridor/month G2 metrics: separate eligible-detector, overall-corridor, and station-tick diagnostics
    corridor_month_coverage: dict[str, dict[str, Any]] = {}
    unsampled_or_unmapped_corridor_months: list[str] = []

    eligible_min_cov: float | None = None
    overall_min_cov: float | None = None
    eligible_total_num = 0
    eligible_total_den = 0
    overall_total_num = 0
    overall_total_den = 0

    for corridor in corridors_to_eval:
        corridor_month_coverage[corridor] = {}
        st_counts = corridor_station_detector_counts.get(corridor, {})
        mapped_ws_counts = {
            k: int(v) for k, v in st_counts.items() if k in cohort_set and int(v) > 0
        }
        unmapped_det_count = int(st_counts.get("unmapped", 0)) + int(
            st_counts.get("unmapped_beyond_threshold", 0)
        )
        mapped_det_count = sum(mapped_ws_counts.values())

        for m in months_to_eval:
            month_slice_ticks = max(
                (per_station_month[wk][m]["total_ticks"] for wk in cohort_set),
                default=0,
            )

            # Eligible mapped detector-issuance numerator & denominator
            elig_num = 0
            elig_den = 0
            st_diag_num = 0
            st_diag_den = 0
            for wk, det_cnt in sorted(mapped_ws_counts.items()):
                ws_tot = per_station_month[wk][m]["total_ticks"]
                ws_mat = per_station_month[wk][m]["matched"]
                elig_num += det_cnt * ws_mat
                elig_den += det_cnt * ws_tot
                st_diag_num += ws_mat
                st_diag_den += ws_tot

            # Overall corridor detector-issuance (unmapped detectors contribute 0 matches, full denominator)
            ov_num = elig_num
            ov_den = elig_den + unmapped_det_count * month_slice_ticks

            elig_cov = round(elig_num / elig_den, 4) if elig_den > 0 else None
            ov_cov = round(ov_num / ov_den, 4) if ov_den > 0 else None
            st_diag_cov = round(st_diag_num / st_diag_den, 4) if st_diag_den > 0 else None

            if month_slice_ticks == 0 or elig_den == 0:
                unsampled_or_unmapped_corridor_months.append(f"{corridor}|{m}")

            eligible_total_num += elig_num
            eligible_total_den += elig_den
            overall_total_num += ov_num
            overall_total_den += ov_den

            if elig_cov is not None:
                eligible_min_cov = elig_cov if eligible_min_cov is None else min(eligible_min_cov, elig_cov)
            if ov_cov is not None:
                overall_min_cov = ov_cov if overall_min_cov is None else min(overall_min_cov, ov_cov)

            corridor_month_coverage[corridor][m] = {
                "mapped_detector_count": mapped_det_count,
                "unmapped_detector_count": unmapped_det_count,
                "mapped_station_detector_counts": mapped_ws_counts,
                "eligible_detector_issuances": {
                    "numerator": elig_num,
                    "denominator": elig_den,
                    "coverage": elig_cov,
                },
                "overall_corridor_issuances": {
                    "numerator": ov_num,
                    "denominator": ov_den,
                    "coverage": ov_cov,
                },
                "station_tick_diagnostic": {
                    "numerator": st_diag_num,
                    "denominator": st_diag_den,
                    "coverage": st_diag_cov,
                },
            }

    no_missing_cells = (
        len(corridors_to_eval) > 0
        and len(months_to_eval) > 0
        and len(unsampled_or_unmapped_corridor_months) == 0
    )
    g2_eligible_passed = (
        no_missing_cells
        and eligible_min_cov is not None
        and eligible_min_cov >= gate_cfg["min_coverage"]
    )
    g2_overall_passed = (
        no_missing_cells
        and overall_min_cov is not None
        and overall_min_cov >= gate_cfg["min_coverage"]
    )

    temp_rate = round(nonmissing_counts["temperature_c"] / total_matched_ticks, 4) if total_matched_ticks else 0.0
    wind_rate = round(nonmissing_counts["wind_mps"] / total_matched_ticks, 4) if total_matched_ticks else 0.0
    vis_rate = round(nonmissing_counts["visibility_m"] / total_matched_ticks, 4) if total_matched_ticks else 0.0
    precip_rate = round(nonmissing_counts["precipitation"] / total_matched_ticks, 4) if total_matched_ticks else 0.0

    gate_results = {
        "G2_issuance_coverage_ge_90pct": {
            "threshold": gate_cfg["min_coverage"],
            "denominator_interpretation": "pending_lead_agreement",
            "unsampled_or_unmapped_corridor_months": unsampled_or_unmapped_corridor_months,
            "eligible_detector_issuance": {
                "min_corridor_month_coverage": eligible_min_cov,
                "total_numerator": eligible_total_num,
                "total_denominator": eligible_total_den,
                "passed": g2_eligible_passed,
            },
            "overall_corridor_issuance": {
                "min_corridor_month_coverage": overall_min_cov,
                "total_numerator": overall_total_num,
                "total_denominator": overall_total_den,
                "passed": g2_overall_passed,
            },
            "actual_min_corridor_month": eligible_min_cov if no_missing_cells else 0.0,
            "passed": g2_eligible_passed,
            "note": (
                "Contract does not settle whether G2 denominator is mapped weather-eligible detectors "
                "or all corridor detectors including unmapped; both numerators/denominators are reported "
                "and final gate acceptance remains pending lead agreement."
            ),
        },
        "G3_core_fields_ge_95pct": {
            "threshold": gate_cfg["min_core_nonmissing"],
            "sample_count": total_matched_ticks,
            "actual": {
                "temperature_c": temp_rate,
                "wind_mps": wind_rate,
                "visibility_m": vis_rate,
            },
            "passed": total_matched_ticks > 0
            and min(temp_rate, wind_rate, vis_rate) >= gate_cfg["min_core_nonmissing"],
        },
        "G4_precip_ge_80pct": {
            "threshold": gate_cfg["min_precip_nonmissing"],
            "sample_count": total_matched_ticks,
            "actual": precip_rate,
            "passed": total_matched_ticks > 0 and precip_rate >= gate_cfg["min_precip_nonmissing"],
            "note": "If this gate fails, precipitation may be excluded while retaining core weather fields.",
        },
        "G5_no_future_or_unresolved_conflicts": {
            "future_joins": future_joins,
            "unresolved_conflicts_static": cohort_static_conflicts,
            "unresolved_conflict_tick_exposures": total_unresolved_conflict_events,
            "rejected_invalid_publication_exposures": total_rejected_invalid_pub,
            "passed": future_joins == 0 and cohort_static_conflicts == 0 and total_unresolved_conflict_events == 0,
        },
    }

    return {
        "availability_lag_minutes": availability_lag_minutes,
        "max_age_minutes": max_age_minutes,
        "cohort_stations": sorted(cohort_set),
        "total_cohort_observations": sum(len(v) for v in obs_by_station.values()),
        "exact_duplicates_deduplicated": cohort_exact_dups,
        "unresolved_conflicts": cohort_static_conflicts,
        "total_matched_ticks": total_matched_ticks,
        "station_tick_diagnostic": station_tick_diagnostic,
        "corridor_month_coverage": corridor_month_coverage,
        "field_nonmissing_rates": {
            "temperature_c": temp_rate,
            "wind_mps": wind_rate,
            "visibility_m": vis_rate,
            "precipitation": precip_rate,
        },
        "gates": gate_results,
    }


def _build_asos_url(stations: list[str], sts_utc: datetime, ets_utc: datetime) -> str:
    params: list[tuple[str, str]] = [("station", s) for s in stations]
    for field in ("tmpf", "sknt", "vsby", "p01i", "wxcodes"):
        params.append(("data", field))
    params.extend(
        [
            ("sts", format_utc_iso(sts_utc)),
            ("ets", format_utc_iso(ets_utc)),
            ("tz", "UTC"),
            ("format", "onlycomma"),
            ("latlon", "yes"),
            ("missing", "M"),
            ("trace", "0.0001"),
            ("report_type", "3"),
            ("report_type", "4"),
        ]
    )
    return "https://mesonet.agron.iastate.edu/cgi-bin/request/asos.py?" + urllib.parse.urlencode(params)


def run_weather_pilot(config: dict[str, Any], repo_root: Path, *, probe: bool = True) -> dict[str, Any]:
    started_at = format_utc_iso(utc_now())
    root = _expand_path(config["root_dir"])
    dataset_version = config["dataset_version"]
    weather_version = config["weather_version"]
    metadata_version = config["metadata_version"]
    reports_dir = _expand_path(config.get("reports_dir", repo_root / "reports" / "D01"))
    reports_dir.mkdir(parents=True, exist_ok=True)

    candidate_stations: list[str] = [s.upper() for s in config.get("candidate_stations", ["PDX", "TTD", "HIO"])]
    cohort_ws_keys = sorted(f"iem:OR_ASOS:{s}" for s in candidate_stations)
    max_distance_km = float(config.get("max_distance_km", 50.0))
    mode = config.get("mode", "local")
    input_hashes: dict[str, str] = {}
    request_records: list[dict[str, Any]] = []

    weather_meta_dir = root / dataset_version / "metadata" / "weather" / weather_version
    weather_meta_dir.mkdir(parents=True, exist_ok=True)
    manifests_dir = root / dataset_version / "manifests" / "weather"
    manifests_dir.mkdir(parents=True, exist_ok=True)

    # 1. Load or fetch IEM OR_ASOS station GeoJSON
    if mode == "live":
        station_url = config.get(
            "iem_station_metadata_url",
            "https://mesonet.agron.iastate.edu/geojson/network.py?network=OR_ASOS",
        )
        resp = http_get_with_retry(
            station_url,
            timeout_seconds=float(config.get("timeout_seconds", 30.0)),
            max_retries=int(config.get("max_retries", 3)),
        )
        raw_geojson = resp["body"]
        input_hashes["iem_or_asos_geojson"] = resp["sha256"]
        request_records.append(
            {
                "name": "or_asos_stations",
                "url": resp["url"],
                "status": resp["status"],
                "bytes": resp["bytes"],
                "sha256": resp["sha256"],
                "retrieved_at_utc": resp["retrieved_at_utc"],
                "elapsed_seconds": resp["elapsed_seconds"],
                "retries": resp["retries"],
            }
        )
        geojson_payload = json.loads(raw_geojson.decode("utf-8"))
    elif mode == "local":
        p = _expand_path(config["inputs"]["stations_geojson"])
        raw_geojson = p.read_bytes()
        input_hashes["iem_or_asos_geojson"] = sha256_bytes(raw_geojson)
        geojson_payload = json.loads(raw_geojson.decode("utf-8"))
    else:
        raise ValueError(f"Unsupported weather mode: {mode!r}")

    weather_stations = parse_or_asos_stations(geojson_payload, candidate_stations)
    stations_json_path = weather_meta_dir / "stations.json"
    atomic_write_json(
        stations_json_path,
        {
            "weather_version": weather_version,
            "source": "iem_asos",
            "network": "OR_ASOS",
            "disclaimer_url": "https://mesonet.agron.iastate.edu/disclaimer.php",
            "retrieved_at_utc": format_utc_iso(utc_now()),
            "stations": weather_stations,
        },
    )

    # 2. Load D01 traffic metadata and compute traffic-weather-map.parquet
    meta_dir = root / dataset_version / "metadata" / f"version={metadata_version}"
    det_path = _expand_path(config.get("detectors_parquet", meta_dir / "detectors.parquet"))
    sta_path = _expand_path(config.get("stations_parquet", meta_dir / "stations.parquet"))
    input_hashes["detectors.parquet"] = sha256_file(det_path)
    input_hashes["stations.parquet"] = sha256_file(sta_path)

    det_rows = pq.read_table(det_path).to_pylist()
    sta_rows = pq.read_table(sta_path).to_pylist()
    map_table, map_summary = build_traffic_weather_map(
        detectors_rows=det_rows,
        stations_rows=sta_rows,
        weather_stations=weather_stations,
        mapping_version=weather_version,
        max_distance_km=max_distance_km,
    )
    map_path = weather_meta_dir / "traffic-weather-map.parquet"
    _atomic_write_parquet(map_table, map_path)

    if not probe:
        return {
            "status": "mapping_only_probe_not_requested",
            "stations_json_path": str(stations_json_path),
            "map_path": str(map_path),
            "mapping_summary": map_summary,
            "acceptance_passed": True,
        }

    # 3. Execute bounded weather slices with strict candidate ∩ slice station and window filtering
    slices: list[dict[str, Any]] = config["pilot_slices"]
    cohort_observations: list[dict[str, Any]] = []
    min_interval = float(config.get("min_request_interval_seconds", 1.1))
    buffer_hours = int(config.get("preceding_buffer_hours", 2))
    acquisition_id = config.get("acquisition_id", f"pilot-{weather_version}")

    scope_exclusions: dict[str, Any] = {
        "excluded_non_cohort_station_rows": 0,
        "excluded_out_of_window_rows": 0,
        "excluded_by_station": Counter(),
    }

    for idx, sl in enumerate(slices):
        s_start = parse_utc_timestamp(sl["start_utc"])
        s_end = parse_utc_timestamp(sl["end_utc"])
        assert s_start is not None and s_end is not None
        sl_stations_raw = [s.upper() for s in sl.get("stations", candidate_stations)]
        allowed_stations = sorted(set(candidate_stations) & set(sl_stations_raw))
        query_start = s_start - timedelta(hours=buffer_hours)

        if mode == "live":
            if idx > 0 and min_interval > 0:
                time.sleep(min_interval)
            url = _build_asos_url(allowed_stations, query_start, s_end)
            resp = http_get_with_retry(
                url,
                timeout_seconds=float(config.get("timeout_seconds", 30.0)),
                max_retries=int(config.get("max_retries", 3)),
            )
            csv_bytes = resp["body"]
            retrieved = resp["retrieved_at_utc"]
            date_str = s_start.strftime("%Y-%m-%d")
            raw_path = (
                root
                / dataset_version
                / "raw"
                / "weather"
                / "source=iem_asos"
                / f"station={'_'.join(allowed_stations)}"
                / f"date={date_str}"
                / f"{acquisition_id}.csv"
            )
            atomic_write_bytes(raw_path, csv_bytes)
            input_hashes[f"slice_{idx}_{date_str}"] = resp["sha256"]
            request_records.append(
                {
                    "slice_index": idx,
                    "date_utc": date_str,
                    "stations": allowed_stations,
                    "url": resp["url"],
                    "status": resp["status"],
                    "bytes": resp["bytes"],
                    "sha256": resp["sha256"],
                    "retrieved_at_utc": retrieved,
                    "elapsed_seconds": resp["elapsed_seconds"],
                    "retries": resp["retries"],
                    "saved_path": str(raw_path),
                }
            )
            raw_ref = str(raw_path)
        else:
            csv_path = _expand_path(sl["csv_path"])
            csv_bytes = csv_path.read_bytes()
            retrieved = format_utc_iso(utc_now())
            input_hashes[f"slice_{idx}"] = sha256_bytes(csv_bytes)
            raw_ref = str(csv_path)

        allowed_set = set(allowed_stations)
        reader = csv.DictReader(io.StringIO(csv_bytes.decode("utf-8")))
        for row_idx, row in enumerate(reader, start=1):
            st_code = (row.get("station") or "").strip().upper()
            if st_code not in allowed_set:
                scope_exclusions["excluded_non_cohort_station_rows"] += 1
                scope_exclusions["excluded_by_station"][st_code or "EMPTY"] += 1
                continue
            obs = normalize_asos_csv_row(
                row,
                dataset_version=dataset_version,
                metadata_version=metadata_version,
                raw_ref=f"{raw_ref}#row={row_idx}",
                retrieved_at_utc=retrieved,
                availability_lag_minutes=15,
            )
            obs_t = obs["observed_at_utc"]
            if not (query_start <= obs_t < s_end):
                scope_exclusions["excluded_out_of_window_rows"] += 1
                continue
            cohort_observations.append(obs)

    scope_exclusions["excluded_by_station"] = dict(scope_exclusions["excluded_by_station"])

    expected_corridors = config.get("expected_corridors")
    expected_months = config.get("expected_months")

    # 4. Evaluate primary gate (15-min assumed availability lag) + 5/15/30-min sensitivity
    primary_eval = evaluate_weather_pilot(
        observations=cohort_observations,
        slices=slices,
        cohort_stations=cohort_ws_keys,
        corridor_station_detector_counts=map_summary["by_corridor_station"],
        expected_corridors=expected_corridors,
        expected_months=expected_months,
        availability_lag_minutes=15,
        max_age_minutes=120,
        gates=config.get("gates"),
    )
    lag_sensitivity = {}
    for lag_min in (5, 15, 30):
        ev = evaluate_weather_pilot(
            observations=cohort_observations,
            slices=slices,
            cohort_stations=cohort_ws_keys,
            corridor_station_detector_counts=map_summary["by_corridor_station"],
            expected_corridors=expected_corridors,
            expected_months=expected_months,
            availability_lag_minutes=lag_min,
            max_age_minutes=120,
            gates=config.get("gates"),
        )
        lag_sensitivity[f"{lag_min}min"] = {
            "eligible_min_corridor_month_coverage": ev["gates"]["G2_issuance_coverage_ge_90pct"][
                "eligible_detector_issuance"
            ]["min_corridor_month_coverage"],
            "overall_min_corridor_month_coverage": ev["gates"]["G2_issuance_coverage_ge_90pct"][
                "overall_corridor_issuance"
            ]["min_corridor_month_coverage"],
            "total_matched_ticks": ev["total_matched_ticks"],
            "G2_eligible_passed": ev["gates"]["G2_issuance_coverage_ge_90pct"]["passed"],
        }

    # Gate 1: valid weather station coordinates & mapped traffic locations
    g1_passed = (
        len(weather_stations) == len(candidate_stations)
        and map_summary["status_counts"].get("proposed_nearest", 0) > 0
    )
    all_gates = {
        "G1_valid_metadata_and_mapping": {
            "candidate_stations_validated": sorted(weather_stations.keys()),
            "mapped_detector_rows": map_summary["status_counts"].get("proposed_nearest", 0),
            "unmapped_detector_rows": map_summary["status_counts"].get("unmapped", 0),
            "unmapped_beyond_threshold_rows": map_summary["status_counts"].get(
                "unmapped_beyond_threshold", 0
            ),
            "passed": g1_passed,
        },
        **primary_eval["gates"],
    }

    core_passed = (
        all_gates["G1_valid_metadata_and_mapping"]["passed"]
        and all_gates["G2_issuance_coverage_ge_90pct"]["passed"]
        and all_gates["G3_core_fields_ge_95pct"]["passed"]
        and all_gates["G5_no_future_or_unresolved_conflicts"]["passed"]
    )
    precip_passed = all_gates["G4_precip_ge_80pct"]["passed"]

    if core_passed and precip_passed:
        decision_status = "PILOT_PASSED_RECOMMEND_GO_PENDING_LEAD_AGREEMENT"
        recommended_action = "RECOMMEND_WEATHER_INCLUSION_PENDING_G2_DENOMINATOR_APPROVAL"
        recommended_fields = [
            "temperature_c",
            "wind_mps",
            "visibility_m",
            "precipitation_report_mm",
            "precipitation_trace",
            "condition_codes",
        ]
    elif core_passed and not precip_passed:
        decision_status = "PILOT_PASSED_CORE_FIELDS_ONLY_PENDING_LEAD_AGREEMENT"
        recommended_action = "RECOMMEND_CORE_WEATHER_FIELDS_ONLY_PENDING_LEAD_APPROVAL"
        recommended_fields = ["temperature_c", "wind_mps", "visibility_m", "condition_codes"]
    else:
        decision_status = "PILOT_FAILED_RECOMMEND_TRAFFIC_ONLY_FALLBACK"
        recommended_action = "RECOMMEND_TRAFFIC_ONLY_FALLBACK_PENDING_LEAD_APPROVAL"
        recommended_fields = []

    weather_manifest = {
        "schema_version": 1,
        "dataset_version": dataset_version,
        "weather_version": weather_version,
        "metadata_version": metadata_version,
        "generated_at_utc": format_utc_iso(utc_now()),
        "source": "iem_asos",
        "disclaimer_url": "https://mesonet.agron.iastate.edu/disclaimer.php",
        "stations_json": {
            "path": str(stations_json_path),
            "sha256": sha256_file(stations_json_path),
        },
        "traffic_weather_map": {
            "path": str(map_path),
            "rows": map_table.num_rows,
            "sha256": sha256_file(map_path),
        },
        "pilot_requests": request_records,
        "total_cohort_observations": len(cohort_observations),
        "scope_exclusions": scope_exclusions,
    }
    weather_manifest_path = manifests_dir / f"{weather_version}.json"
    atomic_write_json(weather_manifest_path, weather_manifest)

    limitations = [
        "Bounded pilot covers sampled 24-hour slices (2 nonadjacent days per month), not full 6-month continuous acquisition; full coverage must be re-verified after D03 approval.",
        "IEM ASOS export provides no historical publication timestamp; availability_at_utc uses conservative assumption observed_at + 15 minutes (5/15/30-min sensitivity reported; known publication timestamps are preserved when supplied).",
        "Airport stations provide regional atmospheric context, not local pavement/roadway measurements; mapping requires lead review for corridor/terrain relevance.",
        "Detectors with null/unverified EPSG:4326 station membership remain unmapped (weather_station_key=null) and are never treated as implicitly eligible or automatic weather matches.",
        "The weather contract does not settle whether the G2 denominator is mapped weather-eligible detectors or all corridor detectors including unmapped; both calculations are reported and final acceptance requires lead agreement.",
        "Automatic traffic-only fallback recommendation is NOT an approved decision until signed by the project lead.",
        "IEM usage policy (https://mesonet.agron.iastate.edu/disclaimer.php) permits lawful reuse with attribution; recheck before redistribution.",
    ]

    decision_payload = {
        "task_id": "D01",
        "weather_version": weather_version,
        "metadata_version": metadata_version,
        "generated_at_utc": format_utc_iso(utc_now()),
        "decision_status": decision_status,
        "recommended_action": recommended_action,
        "approval_status": "pending_lead_decision",
        "lead_approval_required": True,
        "g2_denominator_pending_lead_agreement": True,
        "cohort_stations": sorted(weather_stations.keys()),
        "recommended_fields": recommended_fields,
        "scope_exclusions": scope_exclusions,
        "gates": all_gates,
        "mapping_summary": map_summary,
        "corridor_month_coverage": primary_eval["corridor_month_coverage"],
        "exploratory_station_tick_diagnostic": primary_eval["station_tick_diagnostic"],
        "field_nonmissing_rates": primary_eval["field_nonmissing_rates"],
        "availability_lag_sensitivity": lag_sensitivity,
        "pilot_sample_counts": {
            "slices": len(slices),
            "total_cohort_observations": len(cohort_observations),
            "exact_duplicates_deduplicated": primary_eval["exact_duplicates_deduplicated"],
            "unresolved_conflicts": primary_eval["unresolved_conflicts"],
            "total_matched_ticks": primary_eval["total_matched_ticks"],
        },
        "weather_manifest_path": str(weather_manifest_path),
        "limitations": limitations,
    }
    decision_filename = config.get("decision_filename", "weather-decision.json")
    decision_path = reports_dir / decision_filename
    atomic_write_json(decision_path, decision_payload)

    checks = [
        {
            "check_id": gid,
            "expected": gdata.get("threshold", "true"),
            "actual": gdata.get("actual", gdata.get("actual_min_corridor_month", gdata.get("passed"))),
            "passed": bool(gdata["passed"]),
        }
        for gid, gdata in all_gates.items()
    ]
    g2 = all_gates["G2_issuance_coverage_ge_90pct"]
    metrics = [
        {
            "name": "g2_eligible_detector_min_corridor_month_coverage",
            "value": g2["eligible_detector_issuance"]["min_corridor_month_coverage"],
            "unit": "ratio",
            "sample_count": g2["eligible_detector_issuance"]["total_denominator"],
        },
        {
            "name": "g2_overall_corridor_min_corridor_month_coverage",
            "value": g2["overall_corridor_issuance"]["min_corridor_month_coverage"],
            "unit": "ratio",
            "sample_count": g2["overall_corridor_issuance"]["total_denominator"],
        },
        {
            "name": "temperature_nonmissing_rate",
            "value": primary_eval["field_nonmissing_rates"]["temperature_c"],
            "unit": "ratio",
            "sample_count": primary_eval["total_matched_ticks"],
        },
        {
            "name": "wind_nonmissing_rate",
            "value": primary_eval["field_nonmissing_rates"]["wind_mps"],
            "unit": "ratio",
            "sample_count": primary_eval["total_matched_ticks"],
        },
        {
            "name": "visibility_nonmissing_rate",
            "value": primary_eval["field_nonmissing_rates"]["visibility_m"],
            "unit": "ratio",
            "sample_count": primary_eval["total_matched_ticks"],
        },
        {
            "name": "precipitation_nonmissing_rate",
            "value": primary_eval["field_nonmissing_rates"]["precipitation"],
            "unit": "ratio",
            "sample_count": primary_eval["total_matched_ticks"],
        },
    ]
    results_filename = config.get("results_filename", "results.json")
    results_path = reports_dir / results_filename
    atomic_write_json(results_path, {"task_id": "D01", "checks": checks, "metrics": metrics})

    run_id = config.get("run_id", f"d01-weather-{weather_version}")
    manifest_filename = config.get("manifest_filename", "manifest.json")
    manifest = build_evidence_manifest(
        task_id="D01",
        run_id=run_id,
        repo_root=repo_root,
        command=" ".join(sys.argv),
        started_at_utc=started_at,
        input_hashes=input_hashes,
        config=config,
        status="passed_pending_lead_agreement" if core_passed else "failed_acceptance_gates",
        output_refs=[
            str(stations_json_path),
            str(map_path),
            str(weather_manifest_path),
            str(decision_path),
            str(results_path),
        ],
        limitations=limitations,
    )
    atomic_write_json(reports_dir / manifest_filename, manifest)

    return {
        "decision_status": decision_status,
        "recommended_action": recommended_action,
        "approval_status": "pending_lead_decision",
        "acceptance_passed": core_passed,
        "decision_path": str(decision_path),
        "weather_manifest_path": str(weather_manifest_path),
        "map_path": str(map_path),
        "gates": all_gates,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="D01: Bounded IEM ASOS weather feasibility pilot and station mapping."
    )
    parser.add_argument("--config", required=True, help="Path to JSON configuration file.")
    parser.add_argument(
        "--probe",
        action="store_true",
        help="Execute bounded weather feasibility probe and evaluate gates (omit for mapping-only).",
    )
    args = parser.parse_args(argv)

    config_path = _expand_path(args.config)
    config = json.loads(config_path.read_text(encoding="utf-8"))
    required_keys = ["root_dir", "dataset_version", "weather_version", "metadata_version"]
    if args.probe:
        required_keys.append("pilot_slices")
    for key in required_keys:
        if key not in config:
            print(f"Missing required config key: {key}", file=sys.stderr)
            return 2

    repo_root = Path(__file__).resolve().parents[3]
    result = run_weather_pilot(config, repo_root, probe=args.probe)
    print(json.dumps(result, indent=2))
    return 0 if result.get("acceptance_passed", False) else 1


if __name__ == "__main__":
    raise SystemExit(main())
