"""D01: Version raw PORTAL traffic metadata and build effective-dated membership tables.

Planned CLI interface (docs/implementation-handoff.md):
    python -m freewaypulse.data.metadata --config <metadata.json>
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime
import json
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
    utc_now,
)

DIRECTION_ALIASES = {
    "NORTH": "NB",
    "NB": "NB",
    "N": "NB",
    "SOUTH": "SB",
    "SB": "SB",
    "S": "SB",
    "EAST": "EB",
    "EB": "EB",
    "E": "EB",
    "WEST": "WB",
    "WB": "WB",
    "W": "WB",
}

DETECTORS_SCHEMA = pa.schema(
    [
        ("detector_key", pa.string()),
        ("station_key", pa.string()),
        ("highway", pa.string()),
        ("direction", pa.string()),
        ("lane", pa.int32()),
        ("effective_from_utc", pa.timestamp("us", tz="UTC")),
        ("effective_to_utc", pa.timestamp("us", tz="UTC")),
        ("classification_status", pa.string()),
        ("evidence_ref", pa.string()),
        ("expected_readings", pa.int64()),
        ("metadata_version", pa.string()),
    ]
)

STATIONS_SCHEMA = pa.schema(
    [
        ("station_key", pa.string()),
        ("highway", pa.string()),
        ("direction", pa.string()),
        ("milepost", pa.float64()),
        ("longitude", pa.float64()),
        ("latitude", pa.float64()),
        ("crs", pa.string()),
        ("effective_from_utc", pa.timestamp("us", tz="UTC")),
        ("effective_to_utc", pa.timestamp("us", tz="UTC")),
        ("evidence_ref", pa.string()),
        ("metadata_version", pa.string()),
    ]
)

EDGES_SCHEMA = pa.schema(
    [
        ("src", pa.string()),
        ("dst", pa.string()),
        ("effective_from_utc", pa.timestamp("us", tz="UTC")),
        ("effective_to_utc", pa.timestamp("us", tz="UTC")),
        ("status", pa.string()),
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


def _norm_direction(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip().upper()
    if not text:
        return None
    return DIRECTION_ALIASES.get(text, text)


def _parse_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        num = float(value)
        if num != num or num in (float("inf"), float("-inf")):
            return None
        return num
    except (ValueError, TypeError):
        return None


def _parse_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (ValueError, TypeError):
        return None


def _is_date_only(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    text = value.strip()
    return len(text) == 10 and text[4] == "-" and text[7] == "-"


def _parse_active_interval(
    raw_det: dict[str, Any],
    default_start: datetime,
    default_end: datetime | None,
) -> tuple[datetime, datetime | None, str | None, bool]:
    """Parse PORTAL active_dates or explicit effective_from_utc / effective_to_utc.

    Returns (start_utc, end_utc, interval_error, used_date_only_utc_assumption).
    Only half-open '[)' bounds are accepted; unsupported bounds (e.g. '[]', '(]')
    are flagged via interval_error rather than silently converted. Date-only strings
    are parsed at 00:00:00Z without assuming a local timezone and flagged via
    used_date_only_utc_assumption.
    """
    if "effective_from_utc" in raw_det:
        raw_start = raw_det.get("effective_from_utc")
        raw_end = raw_det.get("effective_to_utc")
        date_only = _is_date_only(raw_start) or _is_date_only(raw_end)
        start = parse_utc_timestamp(raw_start) or default_start
        end = parse_utc_timestamp(raw_end)
        err = "invalid_effective_interval" if (end is not None and end <= start) else None
        return start, end, err, date_only

    active = raw_det.get("active_dates")
    if isinstance(active, dict):
        bounds = active.get("bounds")
        raw_start = active.get("lower")
        raw_end = active.get("upper")
        date_only = _is_date_only(raw_start) or _is_date_only(raw_end)
        start = parse_utc_timestamp(raw_start) or default_start
        end = parse_utc_timestamp(raw_end)
        if bounds is not None and str(bounds) != "[)":
            return start, end, f"unsupported_active_dates_bounds:{bounds}", date_only
        err = "invalid_effective_interval" if (end is not None and end <= start) else None
        return start, end, err, date_only

    if isinstance(active, str) and active.strip():
        text = active.strip()
        if text.startswith("{"):
            parsed = json.loads(text)
            bounds = parsed.get("bounds")
            raw_start = parsed.get("lower")
            raw_end = parsed.get("upper")
            date_only = _is_date_only(raw_start) or _is_date_only(raw_end)
            start = parse_utc_timestamp(raw_start) or default_start
            end = parse_utc_timestamp(raw_end)
            if bounds is not None and str(bounds) != "[)":
                return start, end, f"unsupported_active_dates_bounds:{bounds}", date_only
            err = "invalid_effective_interval" if (end is not None and end <= start) else None
            return start, end, err, date_only
        if len(text) >= 2 and text[0] in "[(" and text[-1] in "])":
            bounds = text[0] + text[-1]
            inner = text[1:-1]
            parts = [p.strip().strip("'\"") for p in inner.split(",")]
            raw_start = parts[0] if parts and parts[0] else None
            raw_end = parts[1] if len(parts) > 1 and parts[1] else None
            date_only = _is_date_only(raw_start) or _is_date_only(raw_end)
            start = parse_utc_timestamp(raw_start) or default_start
            end = parse_utc_timestamp(raw_end) if raw_end else None
            if bounds != "[)":
                return start, end, f"unsupported_active_dates_bounds:{bounds}", date_only
            err = "invalid_effective_interval" if (end is not None and end <= start) else None
            return start, end, err, date_only
        return default_start, default_end, "unrecognized_active_dates_format", False

    if isinstance(active, list) and active:
        raw_start = active[0]
        raw_end = active[1] if len(active) > 1 else None
        date_only = _is_date_only(raw_start) or _is_date_only(raw_end)
        start = parse_utc_timestamp(raw_start) or default_start
        end = parse_utc_timestamp(raw_end) if raw_end is not None else None
        err = "invalid_effective_interval" if (end is not None and end <= start) else None
        return start, end, err, date_only

    raw_start = raw_det.get("start_date")
    raw_end = raw_det.get("end_date")
    date_only = _is_date_only(raw_start) or _is_date_only(raw_end)
    start = parse_utc_timestamp(raw_start) or default_start
    end = parse_utc_timestamp(raw_end) or default_end
    err = "invalid_effective_interval" if (end is not None and end <= start) else None
    return start, end, err, date_only


def _intervals_overlap(
    a_start: datetime,
    a_end: datetime | None,
    b_start: datetime,
    b_end: datetime | None,
) -> bool:
    """Half-open interval [start, end) overlap check (None end = +infinity)."""
    a_lt_b_end = True if b_end is None else a_start < b_end
    b_lt_a_end = True if a_end is None else b_start < a_end
    return a_lt_b_end and b_lt_a_end


def _interval_covers(
    outer_start: datetime,
    outer_end: datetime | None,
    inner_start: datetime,
    inner_end: datetime | None,
) -> bool:
    """Return True iff half-open [outer_start, outer_end) fully covers [inner_start, inner_end)."""
    if outer_start > inner_start:
        return False
    if outer_end is None:
        return True
    if inner_end is None:
        return False
    return outer_end >= inner_end


def _detect_stationlist_crs(stationlist_payload: dict[str, Any]) -> str | None:
    crs = stationlist_payload.get("crs")
    if isinstance(crs, dict):
        props = crs.get("properties") or {}
        name = str(props.get("name", ""))
        if "4326" in name or "CRS84" in name.upper():
            return "EPSG:4326"
    if stationlist_payload.get("declared_crs") == "EPSG:4326":
        return "EPSG:4326"
    return None


def _qualify_station_key(reference_id: str | None, station_id: Any, map_type: str | None) -> str | None:
    if reference_id:
        ref = str(reference_id).strip().lower()
        if ref.startswith("freeway_"):
            return f"portal:freeway:{ref.split('_', 1)[1]}"
        if ref.startswith("ramp_"):
            return f"portal:ramp:{ref.split('_', 1)[1]}"
        if ref.startswith("portal:freeway:") or ref.startswith("portal:ramp:"):
            return ref
    if station_id is not None and map_type:
        mt = str(map_type).strip().lower()
        if "ramp" in mt:
            return f"portal:ramp:{station_id}"
        return f"portal:freeway:{station_id}"
    return None


def _match_source_view_evidence(
    evidence_entries: Any,
    *,
    detector_key: str,
    raw_detector_id: str,
    candidate_station_key: str,
    det_from: datetime,
    det_to: datetime | None,
) -> dict[str, Any] | None:
    """Find genuine detector-, station-, and effective-interval-specific source-view evidence.

    Do not extrapolate sampled chart evidence outside its verified effective interval.
    """
    if not evidence_entries:
        return None
    if isinstance(evidence_entries, dict):
        entry = evidence_entries.get(detector_key) or evidence_entries.get(raw_detector_id)
        entries = entry if isinstance(entry, list) else ([entry] if isinstance(entry, dict) else [])
    elif isinstance(evidence_entries, list):
        entries = [
            e
            for e in evidence_entries
            if isinstance(e, dict)
            and (e.get("detector_key") == detector_key or str(e.get("detector_id", "")) == raw_detector_id)
        ]
    else:
        return None

    for item in entries:
        if item.get("station_key") != candidate_station_key:
            continue
        ev_from = parse_utc_timestamp(item.get("effective_from_utc"))
        if ev_from is None:
            continue
        ev_to = parse_utc_timestamp(item.get("effective_to_utc"))
        if ev_to is not None and ev_to <= ev_from:
            continue
        if _interval_covers(ev_from, ev_to, det_from, det_to):
            return item
    return None


def _load_or_fetch_sources(
    config: dict[str, Any],
    raw_dir: Path,
) -> tuple[dict[str, Any], dict[str, str], list[dict[str, Any]]]:
    """Load local fixture/saved metadata files or execute bounded live GET requests."""
    mode = config.get("mode", "local")
    sources: dict[str, Any] = {}
    input_hashes: dict[str, str] = {}
    request_records: list[dict[str, Any]] = []

    if mode == "live":
        base_url = config.get("portal_base_url", "https://new.portal.its.pdx.edu").rstrip("/")
        start_date = config["start_date"]
        end_date = config["end_date"]
        min_interval = float(config.get("min_request_interval_seconds", 1.0))
        timeout = float(config.get("timeout_seconds", 30.0))
        max_retries = int(config.get("max_retries", 3))

        endpoints = {
            "highways": f"{base_url}/highways/api/highwaymetadata?format=json",
            "stations": f"{base_url}/highways/api/stationmetadata?{urllib.parse.urlencode({'start_date': start_date, 'end_date': end_date, 'format': 'json'})}",
            "detectors": f"{base_url}/highways/api/detectormetadata?{urllib.parse.urlencode({'start_date': start_date, 'end_date': end_date, 'format': 'json'})}",
            "stationlist": f"{base_url}/stations/stationlist/{start_date}/{end_date}",
        }
        for idx, (name, url) in enumerate(endpoints.items()):
            if idx > 0 and min_interval > 0:
                time.sleep(min_interval)
            resp = http_get_with_retry(url, timeout_seconds=timeout, max_retries=max_retries)
            out_path = raw_dir / f"{name}.json"
            atomic_write_bytes(out_path, resp["body"])
            input_hashes[f"raw/{name}.json"] = resp["sha256"]
            sources[name] = json.loads(resp["body"].decode("utf-8"))
            request_records.append(
                {
                    "name": name,
                    "url": resp["url"],
                    "status": resp["status"],
                    "bytes": resp["bytes"],
                    "sha256": resp["sha256"],
                    "retrieved_at_utc": resp["retrieved_at_utc"],
                    "elapsed_seconds": resp["elapsed_seconds"],
                    "retries": resp["retries"],
                    "saved_path": str(out_path),
                }
            )
    elif mode == "local":
        paths = config["inputs"]
        for name in ("highways", "stations", "detectors", "stationlist"):
            p = _expand_path(paths[name])
            raw_bytes = p.read_bytes()
            digest = sha256_bytes(raw_bytes)
            saved = raw_dir / f"{name}.json"
            atomic_write_bytes(saved, raw_bytes)
            input_hashes[f"raw/{name}.json"] = digest
            sources[name] = json.loads(raw_bytes.decode("utf-8"))
            request_records.append(
                {
                    "name": name,
                    "source_path": str(p),
                    "bytes": len(raw_bytes),
                    "sha256": digest,
                    "saved_path": str(saved),
                }
            )
    else:
        raise ValueError(f"Unsupported mode: {mode!r} (expected 'local' or 'live')")

    source_view_path = config.get("source_view_evidence_path")
    if source_view_path:
        svp = _expand_path(source_view_path)
        if not svp.exists():
            raise FileNotFoundError(f"Configured source_view_evidence_path does not exist: {svp}")
        raw_bytes = svp.read_bytes()
        input_hashes["source_view_evidence"] = sha256_bytes(raw_bytes)
        sources["source_view_evidence"] = json.loads(raw_bytes.decode("utf-8"))
    else:
        sources["source_view_evidence"] = {}

    return sources, input_hashes, request_records


def build_metadata_tables(
    *,
    sources: dict[str, Any],
    metadata_version: str,
    default_effective_from: datetime,
    default_effective_to: datetime | None,
    target_highway_ids: list[int] | None = None,
    is_synthetic: bool = False,
) -> tuple[pa.Table, pa.Table, pa.Table, dict[str, Any]]:
    """Build qualified effective-dated detectors, stations, and edges Parquet tables."""
    highways_raw = sources["highways"]
    stations_raw = sources["stations"]
    detectors_raw = sources["detectors"]
    stationlist_raw = sources["stationlist"]
    source_view_evidence = sources.get("source_view_evidence") or {}

    highways_by_id: dict[int, dict[str, Any]] = {}
    for h in highways_raw:
        hid = _parse_int(h.get("highwayid"))
        if hid is not None:
            highways_by_id[hid] = {
                "highwayid": hid,
                "highway": str(h.get("highwayname", "")).strip(),
                "direction": _norm_direction(h.get("direction")),
            }

    # Index stationmetadata (projected geometry CRS is undeclared; NEVER populate EPSG:4326 lon/lat from it)
    station_meta_by_id: dict[int, dict[str, Any]] = {}
    undeclared_geometry_count = 0
    station_features = (
        stations_raw.get("features", []) if isinstance(stations_raw, dict) else stations_raw
    )
    for feat in station_features:
        props = feat.get("properties", feat) if isinstance(feat, dict) else {}
        sid = _parse_int(props.get("stationid"))
        if sid is not None:
            station_meta_by_id[sid] = props
        geom = feat.get("geometry") if isinstance(feat, dict) else None
        if geom and geom.get("coordinates"):
            undeclared_geometry_count += 1

    # Index stationlist GeoJSON preserving distinct effective-dated intervals per station_key
    declared_crs = _detect_stationlist_crs(stationlist_raw) if isinstance(stationlist_raw, dict) else None
    sl_features = (
        stationlist_raw.get("features", [])
        if isinstance(stationlist_raw, dict)
        else stationlist_raw
    )

    stations_by_key: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_numeric_station_id: dict[int, list[dict[str, Any]]] = defaultdict(list)
    station_date_only_count = 0
    station_invalid_interval_count = 0

    for feat in sl_features:
        props = feat.get("properties", feat) if isinstance(feat, dict) else {}
        geom = feat.get("geometry") if isinstance(feat, dict) else None
        sid = _parse_int(props.get("stationid"))
        ref_id = props.get("reference_id")
        map_type = props.get("type")
        station_key = _qualify_station_key(ref_id, sid, map_type)
        if not station_key:
            continue

        # Only populate longitude/latitude when CRS is explicitly declared EPSG:4326
        lon: float | None = None
        lat: float | None = None
        crs_value: str | None = None
        if declared_crs == "EPSG:4326":
            coords = (geom or {}).get("coordinates") if isinstance(geom, dict) else None
            if isinstance(coords, list) and len(coords) >= 2:
                lon = _parse_float(coords[0])
                lat = _parse_float(coords[1])
            else:
                lon = _parse_float(props.get("lon"))
                lat = _parse_float(props.get("lat"))
            if lon is not None and lat is not None and -180.0 <= lon <= 180.0 and -90.0 <= lat <= 90.0:
                crs_value = "EPSG:4326"
            else:
                lon, lat, crs_value = None, None, None

        hw_name = str(props.get("highway") or "").strip()
        hw_dir = _norm_direction(props.get("direction"))
        milepost = _parse_float(props.get("milepost"))
        if milepost is None and sid in station_meta_by_id:
            milepost = _parse_float(station_meta_by_id[sid].get("milepost"))

        raw_st_from = props.get("effective_from_utc", props.get("start_date"))
        raw_st_to = props.get("effective_to_utc", props.get("end_date"))
        if _is_date_only(raw_st_from) or _is_date_only(raw_st_to):
            station_date_only_count += 1
        st_from = parse_utc_timestamp(raw_st_from) or default_effective_from
        st_to = (
            parse_utc_timestamp(raw_st_to)
            if ("effective_to_utc" in props or "end_date" in props)
            else default_effective_to
        )
        if st_to is not None and st_to <= st_from:
            station_invalid_interval_count += 1
            continue

        entry = {
            "station_key": station_key,
            "numeric_station_id": sid,
            "reference_id": ref_id,
            "map_type": map_type,
            "highway": hw_name,
            "direction": hw_dir or "",
            "milepost": milepost,
            "longitude": lon,
            "latitude": lat,
            "crs": crs_value,
            "effective_from_utc": st_from,
            "effective_to_utc": st_to,
            "evidence_ref": f"portal:stationlist:{ref_id or station_key}",
            "metadata_version": metadata_version,
        }
        # Preserve distinct intervals for the same station_key; deduplicate identical interval rows
        existing_same = [
            e
            for e in stations_by_key[station_key]
            if e["effective_from_utc"] == st_from and e["effective_to_utc"] == st_to
        ]
        if not existing_same:
            stations_by_key[station_key].append(entry)
            if sid is not None:
                by_numeric_station_id[sid].append(entry)

    colliding_station_ids = {
        sid
        for sid, entries in by_numeric_station_id.items()
        if any(e["station_key"].startswith("portal:freeway:") for e in entries)
        and any(e["station_key"].startswith("portal:ramp:") for e in entries)
    }

    # Build detector records and check for overlapping effective intervals per detector_key
    detector_rows_raw: list[dict[str, Any]] = []
    intervals_by_detector: dict[str, list[tuple[int, datetime, datetime | None]]] = defaultdict(list)
    detector_date_only_count = 0

    for raw_det in detectors_raw:
        hid = _parse_int(raw_det.get("highwayid"))
        if target_highway_ids is not None and hid not in target_highway_ids:
            continue

        det_id = raw_det.get("detectorid", raw_det.get("detector_id"))
        if det_id is None:
            continue
        detector_key = (
            str(det_id) if str(det_id).startswith("portal:detector:") else f"portal:detector:{det_id}"
        )
        sid = _parse_int(raw_det.get("stationid", raw_det.get("station_id")))
        hw_info = highways_by_id.get(hid, {}) if hid is not None else {}
        hw_name = hw_info.get("highway") or raw_det.get("highway")
        hw_dir = hw_info.get("direction") or _norm_direction(raw_det.get("direction"))
        lane = _parse_int(raw_det.get("lanenumber", raw_det.get("lane")))
        eff_from, eff_to, interval_error, used_date_only = _parse_active_interval(
            raw_det, default_effective_from, default_effective_to
        )
        if used_date_only:
            detector_date_only_count += 1
        expected_readings = _parse_int(raw_det.get("verified_expected_readings"))

        idx = len(detector_rows_raw)
        if interval_error is None:
            intervals_by_detector[detector_key].append((idx, eff_from, eff_to))
        detector_rows_raw.append(
            {
                "detector_key": detector_key,
                "raw_detector_id": str(det_id),
                "numeric_station_id": sid,
                "explicit_station_key": raw_det.get("station_key"),
                "explicit_verification_basis": raw_det.get("verification_basis"),
                "highway_id": hid,
                "highway": hw_name,
                "direction": hw_dir,
                "lane": lane,
                "effective_from_utc": eff_from,
                "effective_to_utc": eff_to,
                "interval_error": interval_error,
                "expected_readings": expected_readings,
            }
        )

    # Detect overlapping intervals per detector_key
    overlapping_indices: set[int] = set()
    for det_key, ivals in intervals_by_detector.items():
        if len(ivals) < 2:
            continue
        for i in range(len(ivals)):
            idx_a, s_a, e_a = ivals[i]
            for j in range(i + 1, len(ivals)):
                idx_b, s_b, e_b = ivals[j]
                if _intervals_overlap(s_a, e_a, s_b, e_b):
                    overlapping_indices.add(idx_a)
                    overlapping_indices.add(idx_b)

    # Resolve qualified station membership per detector row
    final_detectors: list[dict[str, Any]] = []
    by_corridor_status: dict[str, Counter[str]] = defaultdict(Counter)
    ambiguity_counts: Counter[str] = Counter()
    map_only_candidates: list[dict[str, Any]] = []

    for idx, row in enumerate(detector_rows_raw):
        det_key = row["detector_key"]
        sid = row["numeric_station_id"]
        hw_name = row["highway"]
        hw_dir = row["direction"]
        eff_from = row["effective_from_utc"]
        eff_to = row["effective_to_utc"]
        corridor_label = f"{hw_name or 'UNKNOWN'} {hw_dir or 'UNKNOWN'}".strip()

        station_key: str | None = None
        classification_status = "uncertain"
        evidence_ref = "portal:detectormetadata:unmatched"

        if row["interval_error"]:
            station_key = None
            classification_status = "uncertain"
            evidence_ref = f"rejected:{row['interval_error']}"
            ambiguity_counts[row["interval_error"].split(":", 1)[0]] += 1
        elif idx in overlapping_indices:
            station_key = None
            classification_status = "uncertain"
            evidence_ref = "rejected:overlapping_effective_intervals"
            ambiguity_counts["overlapping_effective_intervals"] += 1
        elif row["explicit_station_key"] and (is_synthetic or row["explicit_verification_basis"]):
            station_key = str(row["explicit_station_key"])
            classification_status = "synthetic" if is_synthetic else "verified"
            evidence_ref = (
                "synthetic:fixture"
                if is_synthetic
                else f"verified:{row['explicit_verification_basis']}:{station_key}"
            )
        elif sid is not None:
            # Resolve candidates consistently by effective-interval overlap
            interval_candidates = [
                c
                for c in by_numeric_station_id.get(sid, [])
                if _intervals_overlap(eff_from, eff_to, c["effective_from_utc"], c["effective_to_utc"])
            ]
            freeway_matches = [
                c
                for c in interval_candidates
                if c["station_key"].startswith("portal:freeway:")
                and (not hw_name or c["highway"] == hw_name)
                and (not hw_dir or not c["direction"] or c["direction"] == hw_dir)
            ]
            ramp_matches = [
                c for c in interval_candidates if c["station_key"].startswith("portal:ramp:")
            ]

            if len(freeway_matches) == 1:
                cand = freeway_matches[0]
                sv_match = _match_source_view_evidence(
                    source_view_evidence,
                    detector_key=det_key,
                    raw_detector_id=row["raw_detector_id"],
                    candidate_station_key=cand["station_key"],
                    det_from=eff_from,
                    det_to=eff_to,
                )
                if sv_match is not None:
                    station_key = cand["station_key"]
                    classification_status = "source_view_matched"
                    evidence_ref = str(sv_match.get("evidence_ref", f"source_view:{station_key}"))
                elif is_synthetic and not ramp_matches:
                    station_key = cand["station_key"]
                    classification_status = "synthetic"
                    evidence_ref = cand["evidence_ref"]
                elif ramp_matches:
                    station_key = None
                    classification_status = "uncertain"
                    evidence_ref = f"ambiguous:ramp_freeway_collision:station_{sid}"
                    ambiguity_counts["ramp_freeway_id_collision"] += 1
                    map_only_candidates.append(
                        {
                            "detector_key": det_key,
                            "candidate_station_key": cand["station_key"],
                            "highway": hw_name,
                            "direction": hw_dir,
                            "effective_from_utc": format_utc_iso(eff_from),
                            "effective_to_utc": format_utc_iso(eff_to) if eff_to else None,
                            "ramp_collision": True,
                            "candidate_evidence_ref": cand["evidence_ref"],
                        }
                    )
                else:
                    # Map-only candidate without genuine detector+station+interval source-view evidence:
                    # emit uncertain with null station_key and retain candidate evidence separately.
                    station_key = None
                    classification_status = "uncertain"
                    evidence_ref = f"unverified_map_candidate:{cand['station_key']}"
                    ambiguity_counts["unverified_map_only_candidate"] += 1
                    map_only_candidates.append(
                        {
                            "detector_key": det_key,
                            "candidate_station_key": cand["station_key"],
                            "highway": hw_name,
                            "direction": hw_dir,
                            "effective_from_utc": format_utc_iso(eff_from),
                            "effective_to_utc": format_utc_iso(eff_to) if eff_to else None,
                            "ramp_collision": False,
                            "candidate_evidence_ref": cand["evidence_ref"],
                        }
                    )
            elif len(freeway_matches) > 1:
                station_key = None
                classification_status = "uncertain"
                evidence_ref = f"ambiguous:multiple_freeway_interval_matches:station_{sid}"
                ambiguity_counts["multiple_freeway_matches"] += 1
            else:
                station_key = None
                classification_status = "uncertain"
                evidence_ref = f"unmapped:station_{sid}"
                ambiguity_counts["unmapped_station"] += 1
        else:
            station_key = None
            classification_status = "uncertain"
            evidence_ref = "unmapped:missing_station_id"
            ambiguity_counts["missing_station_id"] += 1

        by_corridor_status[corridor_label][classification_status] += 1
        by_corridor_status[corridor_label]["total_detector_rows"] += 1
        if station_key is not None:
            by_corridor_status[corridor_label]["resolved_station_membership"] += 1
        else:
            by_corridor_status[corridor_label]["null_station_membership"] += 1

        final_detectors.append(
            {
                "detector_key": det_key,
                "station_key": station_key,
                "highway": hw_name,
                "direction": hw_dir,
                "lane": row["lane"],
                "effective_from_utc": eff_from,
                "effective_to_utc": eff_to,
                "classification_status": classification_status,
                "evidence_ref": evidence_ref,
                "expected_readings": row["expected_readings"],
                "metadata_version": metadata_version,
            }
        )

    final_stations = [
        {k: entry[k] for k in STATIONS_SCHEMA.names}
        for _, entries in sorted(stations_by_key.items())
        for entry in sorted(entries, key=lambda e: e["effective_from_utc"])
    ]

    det_table = pa.Table.from_pylist(final_detectors, schema=DETECTORS_SCHEMA)
    sta_table = pa.Table.from_pylist(final_stations, schema=STATIONS_SCHEMA)
    # Physical graph topology is unverified in PORTAL metadata; never invent edges.
    edges_table = pa.Table.from_pylist([], schema=EDGES_SCHEMA)

    stations_with_epsg4326 = sum(1 for s in final_stations if s["crs"] == "EPSG:4326")
    freeway_station_count = sum(1 for s in final_stations if s["station_key"].startswith("portal:freeway:"))
    ramp_station_count = sum(1 for s in final_stations if s["station_key"].startswith("portal:ramp:"))

    eligibility = {
        "metadata_version": metadata_version,
        "generated_at_utc": format_utc_iso(utc_now()),
        "total_detector_rows": len(final_detectors),
        "unique_detectors": len({d["detector_key"] for d in final_detectors}),
        "total_station_interval_rows": len(final_stations),
        "unique_stations": len(stations_by_key),
        "freeway_station_rows": freeway_station_count,
        "ramp_station_rows": ramp_station_count,
        "colliding_numeric_station_ids": sorted(colliding_station_ids),
        "colliding_numeric_station_id_count": len(colliding_station_ids),
        "stations_with_declared_epsg4326": stations_with_epsg4326,
        "stationmetadata_undeclared_geometry_count": undeclared_geometry_count,
        "verified_edges_count": 0,
        "date_only_timezone_ambiguity_counts": {
            "detector_rows": detector_date_only_count,
            "station_rows": station_date_only_count,
        },
        "station_invalid_interval_rows_excluded": station_invalid_interval_count,
        "ambiguity_counts": dict(ambiguity_counts),
        "map_only_candidate_count": len(map_only_candidates),
        "map_only_candidates": map_only_candidates,
        "by_highway_direction": {k: dict(v) for k, v in sorted(by_corridor_status.items())},
        "unresolved_conditions": [
            "source_view_matched is reserved strictly for detector-, station-, and effective-interval-specific source-view evidence; map-only candidates without such evidence emit classification_status=uncertain with station_key=null and are retained separately in map_only_candidates.",
            "PORTAL detectormetadata does not expose an explicit detectorclass; sampled Phase 00B chart checks are not extrapolated to other dates or corridors.",
            "PORTAL stationmetadata projected geometry CRS is undeclared and excluded from EPSG:4326 lon/lat; only stationlist declared EPSG:4326 coordinates are used.",
            "Date-only active_dates/start_date/end_date values lack source timezone offsets and are parsed at 00:00:00Z without assuming local timezone conversion; boundary ambiguity remains unresolved.",
            "Directed road-network topology edges are not verified by current PORTAL metadata; edges.parquet is intentionally empty until verified.",
            "expected_readings remains null unless verified by source/device metadata; volume units remain unresolved.",
            "PORTAL API formal rate limits and redistribution/terms-of-use rights are not machine-published; bulk D03 acquisition remains approval-gated.",
        ],
    }

    return det_table, sta_table, edges_table, eligibility


def run_metadata_pipeline(config: dict[str, Any], repo_root: Path) -> dict[str, Any]:
    started_at = format_utc_iso(utc_now())
    root = _expand_path(config["root_dir"])
    dataset_version = config["dataset_version"]
    metadata_version = config["metadata_version"]
    reports_dir = _expand_path(config.get("reports_dir", repo_root / "reports" / "D01"))

    raw_dir = root / dataset_version / "raw" / "metadata" / f"version={metadata_version}"
    meta_dir = root / dataset_version / "metadata" / f"version={metadata_version}"
    meta_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)

    sources, input_hashes, request_records = _load_or_fetch_sources(config, raw_dir)

    default_from = parse_utc_timestamp(config.get("effective_from_utc", "2026-06-01T00:00:00Z"))
    assert default_from is not None
    default_to = parse_utc_timestamp(config.get("effective_to_utc"))
    target_highway_ids = config.get("target_highway_ids")
    is_synthetic = bool(config.get("synthetic", False))

    det_table, sta_table, edges_table, eligibility = build_metadata_tables(
        sources=sources,
        metadata_version=metadata_version,
        default_effective_from=default_from,
        default_effective_to=default_to,
        target_highway_ids=target_highway_ids,
        is_synthetic=is_synthetic,
    )

    det_path = meta_dir / "detectors.parquet"
    sta_path = meta_dir / "stations.parquet"
    edges_path = meta_dir / "edges.parquet"
    _atomic_write_parquet(det_table, det_path)
    _atomic_write_parquet(sta_table, sta_path)
    _atomic_write_parquet(edges_table, edges_path)

    meta_manifest = {
        "schema_version": 1,
        "dataset_version": dataset_version,
        "metadata_version": metadata_version,
        "generated_at_utc": format_utc_iso(utc_now()),
        "mode": config.get("mode", "local"),
        "source_requests": request_records,
        "tables": {
            "detectors.parquet": {
                "path": str(det_path),
                "rows": det_table.num_rows,
                "sha256": sha256_file(det_path),
            },
            "stations.parquet": {
                "path": str(sta_path),
                "rows": sta_table.num_rows,
                "sha256": sha256_file(sta_path),
            },
            "edges.parquet": {
                "path": str(edges_path),
                "rows": edges_table.num_rows,
                "sha256": sha256_file(edges_path),
            },
        },
        "source_access_basis": {
            "provider": "Portland State University ITS PORTAL (https://new.portal.its.pdx.edu/)",
            "bounded_pilot_only": True,
            "bulk_acquisition_authorized": False,
            "notes": "Public read-only HTTPS GET endpoints; formal rate-limit and redistribution policy unverified.",
        },
        "unresolved_conditions": eligibility["unresolved_conditions"],
    }
    meta_manifest_path = meta_dir / "manifest.json"
    atomic_write_json(meta_manifest_path, meta_manifest)

    eligibility["metadata_manifest_path"] = str(meta_manifest_path)
    eligibility["source_requests"] = request_records
    eligibility_path = reports_dir / "eligibility.json"
    atomic_write_json(eligibility_path, eligibility)

    run_id = config.get("run_id", f"d01-metadata-{metadata_version}")
    evidence_manifest = build_evidence_manifest(
        task_id="D01",
        run_id=run_id,
        repo_root=repo_root,
        command=" ".join(sys.argv),
        started_at_utc=started_at,
        input_hashes=input_hashes,
        config=config,
        status="passed",
        output_refs=[
            str(meta_manifest_path),
            str(det_path),
            str(sta_path),
            str(edges_path),
            str(eligibility_path),
        ],
        limitations=eligibility["unresolved_conditions"],
    )
    atomic_write_json(reports_dir / "metadata-manifest.json", evidence_manifest)

    return {
        "metadata_manifest_path": str(meta_manifest_path),
        "eligibility_path": str(eligibility_path),
        "detectors_rows": det_table.num_rows,
        "stations_rows": sta_table.num_rows,
        "edges_rows": edges_table.num_rows,
        "eligibility": eligibility,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="D01: Version PORTAL metadata and build effective-dated Parquet membership tables."
    )
    parser.add_argument("--config", required=True, help="Path to JSON configuration file.")
    args = parser.parse_args(argv)

    config_path = _expand_path(args.config)
    config = json.loads(config_path.read_text(encoding="utf-8"))
    for key in ("root_dir", "dataset_version", "metadata_version"):
        if key not in config:
            print(f"Missing required config key: {key}", file=sys.stderr)
            return 2

    repo_root = Path(__file__).resolve().parents[3]
    result = run_metadata_pipeline(config, repo_root)
    print(
        json.dumps(
            {
                "status": "ok",
                "metadata_manifest_path": result["metadata_manifest_path"],
                "eligibility_path": result["eligibility_path"],
                "detectors_rows": result["detectors_rows"],
                "stations_rows": result["stations_rows"],
                "edges_rows": result["edges_rows"],
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
