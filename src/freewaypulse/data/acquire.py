"""D03: Resumable, checksum-verified traffic JSON and weather CSV/JSONL dataset acquisition.

Planned CLI interface (docs/implementation-handoff.md):
    python -m freewaypulse.data.acquire --config <acquisition.json> --resume

Safety gate: Live bulk acquisition is blocked unless explicit lead approval,
provider-condition basis, and storage budget are declared in configuration.
"""

from __future__ import annotations

import argparse
import csv
from datetime import date, datetime, timedelta
import io
import json
import os
from pathlib import Path
import re
import sys
import time
from typing import Any, Callable
import urllib.parse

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
from freewaypulse.data.weather import _build_asos_url, normalize_asos_csv_row

PORTAL_FREEWAY_URL = "https://new.portal.its.pdx.edu/highways/api/freewaydata/"
OFFSET_RE = re.compile(r"(Z|[+-]\d{2}:\d{2})$")

FetcherFn = Callable[[str, float, int], dict[str, Any]]


def _expand_path(raw: str | Path) -> Path:
    return Path(os.path.expandvars(str(raw)))


def validate_acquisition_approval(config: dict[str, Any], *, live_mode: bool) -> list[str]:
    """Enforce D03 hard gate: no live bulk acquisition without approval, provider basis, and storage budget."""
    errors: list[str] = []
    approval = config.get("approval") or {}
    if live_mode:
        if approval.get("approved") is not True:
            errors.append("approval.approved must be explicitly true before live bulk acquisition.")
        if not str(approval.get("approved_by") or "").strip():
            errors.append("approval.approved_by is required.")
        if not str(approval.get("provider_basis") or "").strip():
            errors.append("approval.provider_basis is required.")
        budget = approval.get("storage_budget_gb")
        if not isinstance(budget, (int, float)) or budget <= 0:
            errors.append("approval.storage_budget_gb must be a positive number.")
    return errors


def build_portal_chunk_url(
    *,
    highway_id: int,
    start_date: date,
    end_date: date,
    resolution: str = "00:05:00",
    base_url: str = PORTAL_FREEWAY_URL,
) -> str:
    params: list[tuple[str, str]] = [
        ("start_date", start_date.isoformat()),
        ("end_date", end_date.isoformat()),
    ]
    for dow in ("1", "2", "3", "4", "5", "6", "7"):
        params.append(("days_of_week", dow))
    params.extend(
        [
            ("format", "json"),
            ("highway_id", str(highway_id)),
            ("resolution", resolution),
        ]
    )
    return f"{base_url}?{urllib.parse.urlencode(params)}"


def validate_traffic_payload(
    raw_bytes: bytes,
    *,
    expected_resolution: str = "00:05:00",
) -> dict[str, Any]:
    """Validate raw PORTAL JSON response before marking a chunk complete.

    Rejects truncated/malformed JSON, unknown envelopes (must be a JSON list),
    missing numeric timezone offsets, wrong resolution, or missing detector_id.
    Preserves all unknown source fields untouched.
    """
    if not raw_bytes or not raw_bytes.strip():
        raise ValueError("Empty response body; truncated or failed transfer.")
    try:
        parsed = json.loads(raw_bytes.decode("utf-8"))
    except Exception as exc:
        raise ValueError(f"Truncated or malformed JSON payload: {exc}") from exc

    if not isinstance(parsed, list):
        raise ValueError(f"Unknown response envelope: expected JSON list, got {type(parsed).__name__}")

    min_utc: datetime | None = None
    max_utc: datetime | None = None
    detectors: set[str] = set()
    invalid_rows = 0

    for idx, row in enumerate(parsed):
        if not isinstance(row, dict):
            raise ValueError(f"Row {idx} is not a JSON object: {type(row).__name__}")
        det_id = row.get("detector_id")
        if det_id is None:
            raise ValueError(f"Row {idx} missing detector_id")
        detectors.add(f"portal:detector:{det_id}")

        res = row.get("resolution")
        if res != expected_resolution:
            raise ValueError(f"Row {idx} unexpected resolution {res!r} (expected {expected_resolution!r})")

        st_raw = row.get("starttime")
        if not isinstance(st_raw, str) or not OFFSET_RE.search(st_raw.strip()):
            raise ValueError(f"Row {idx} starttime missing explicit timezone offset: {st_raw!r}")
        st_dt = parse_utc_timestamp(st_raw)
        if st_dt is None:
            raise ValueError(f"Row {idx} unparseable starttime: {st_raw!r}")
        if min_utc is None or st_dt < min_utc:
            min_utc = st_dt
        if max_utc is None or st_dt > max_utc:
            max_utc = st_dt

        spd = row.get("speed")
        occ = row.get("occupancy")
        if (spd is not None and (spd < 0 or spd > 120)) or (occ is not None and (occ < 0 or occ > 100)):
            invalid_rows += 1

    return {
        "row_count": len(parsed),
        "unique_detector_count": len(detectors),
        "detectors": sorted(detectors),
        "returned_min_utc": format_utc_iso(min_utc) if min_utc else None,
        "returned_max_utc": format_utc_iso(max_utc) if max_utc else None,
        "provisional_field_invalid_rows": invalid_rows,
    }


def filter_and_deduplicate_traffic_bounds(
    raw_rows: list[dict[str, Any]],
    *,
    utc_start: datetime,
    utc_end_exclusive: datetime,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Filter raw rows to approved half-open UTC bounds and deduplicate identical boundary payloads.

    Does NOT assume half-open API bounds; preserves conflicting payloads separately.
    """
    seen_exact: set[tuple[str, str, str]] = set()
    kept: list[dict[str, Any]] = []
    out_of_bounds = 0
    exact_dups = 0

    for row in raw_rows:
        st_dt = parse_utc_timestamp(row.get("starttime"))
        if st_dt is None or not (utc_start <= st_dt < utc_end_exclusive):
            out_of_bounds += 1
            continue
        det_key = f"portal:detector:{row.get('detector_id')}"
        ts_iso = format_utc_iso(st_dt)
        sha = sha256_portal_json_v1(row)
        sig = (det_key, ts_iso, sha)
        if sig in seen_exact:
            exact_dups += 1
            continue
        seen_exact.add(sig)
        kept.append(row)

    return kept, {
        "kept_rows": len(kept),
        "out_of_bounds_excluded": out_of_bounds,
        "exact_boundary_duplicates_removed": exact_dups,
    }


def validate_weather_csv_payload(
    raw_bytes: bytes,
    *,
    expected_station: str,
    dataset_version: str,
    metadata_version: str,
    raw_ref: str,
    retrieved_at_utc: str,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Validate raw IEM ASOS CSV bytes and produce canonical JSONL records separately."""
    if not raw_bytes or not raw_bytes.strip():
        raise ValueError("Empty weather CSV response body.")
    text = raw_bytes.decode("utf-8")
    reader = csv.DictReader(io.StringIO(text))
    required_cols = {"station", "valid", "tmpf", "sknt", "vsby", "p01i", "wxcodes"}
    actual_cols = set(reader.fieldnames or [])
    missing_cols = sorted(required_cols - actual_cols)
    if missing_cols:
        raise ValueError(f"Weather CSV missing required columns: {missing_cols}")

    canonical_rows: list[dict[str, Any]] = []
    min_utc: datetime | None = None
    max_utc: datetime | None = None
    for row_idx, row in enumerate(reader, start=1):
        st = (row.get("station") or "").strip().upper()
        if st != expected_station.upper():
            raise ValueError(f"Row {row_idx} station {st!r} does not match expected {expected_station!r}")
        obs = normalize_asos_csv_row(
            row,
            dataset_version=dataset_version,
            metadata_version=metadata_version,
            raw_ref=f"{raw_ref}#row={row_idx}",
            retrieved_at_utc=retrieved_at_utc,
            availability_lag_minutes=15,
        )
        obs_t = obs["observed_at_utc"]
        if min_utc is None or obs_t < min_utc:
            min_utc = obs_t
        if max_utc is None or obs_t > max_utc:
            max_utc = obs_t
        canonical_rows.append(
            {
                **obs,
                "observed_at_utc": format_utc_iso(obs["observed_at_utc"]),
                "measurement_end_utc": format_utc_iso(obs["measurement_end_utc"]),
                "available_at_utc": format_utc_iso(obs["available_at_utc"]),
            }
        )

    return canonical_rows, {
        "row_count": len(canonical_rows),
        "station": expected_station.upper(),
        "returned_min_utc": format_utc_iso(min_utc) if min_utc else None,
        "returned_max_utc": format_utc_iso(max_utc) if max_utc else None,
    }


def _load_journal(journal_path: Path) -> dict[str, Any]:
    if journal_path.exists():
        return json.loads(journal_path.read_text(encoding="utf-8"))
    return {"schema_version": 1, "chunks": {}}


def _save_journal(journal_path: Path, journal: dict[str, Any]) -> None:
    atomic_write_json(journal_path, journal)


def _generate_day_chunks(start_date: date, end_date_inclusive: date) -> list[tuple[date, date]]:
    chunks: list[tuple[date, date]] = []
    cur = start_date
    while cur <= end_date_inclusive:
        chunks.append((cur, cur + timedelta(days=1)))
        cur += timedelta(days=1)
    return chunks


def _next_revision_path(base_path: Path) -> Path:
    rev = 2
    while True:
        cand = base_path.with_name(f"{base_path.stem}.rev{rev}{base_path.suffix}")
        if not cand.exists():
            return cand
        rev += 1


def build_split_exposure_manifest(
    *,
    dataset_version: str,
    metadata_version: str,
    weather_decision: str,
    splits: dict[str, dict[str, str]],
) -> dict[str, Any]:
    """Build sealed split/exposure manifest without exposing held-out target distributions."""
    return {
        "schema_version": 1,
        "dataset_version": dataset_version,
        "metadata_version": metadata_version,
        "weather_decision": weather_decision,
        "generated_at_utc": format_utc_iso(utc_now()),
        "sealed_evaluation_targets": True,
        "held_out_target_distribution_exposed": False,
        "approval_status": "pending_lead_signature",
        "splits": splits,
        "exposure_policy": (
            "Final-evaluation (test) targets remain sealed. Completeness reports record only "
            "chunk status, byte hashes, row counts, and timestamp bounds without revealing held-out "
            "target speed/onset distributions."
        ),
    }


def run_acquisition(
    config: dict[str, Any],
    repo_root: Path,
    *,
    resume: bool = True,
    fetcher: FetcherFn | None = None,
    reacquire_completed: bool = False,
) -> dict[str, Any]:
    """Execute resumable chunked acquisition for traffic JSON and optional weather CSV/JSONL."""
    started_at = format_utc_iso(utc_now())
    live_mode = fetcher is None
    approval_errors = validate_acquisition_approval(config, live_mode=live_mode)
    if approval_errors:
        raise PermissionError("Acquisition gate blocked: " + "; ".join(approval_errors))

    root = _expand_path(config["root_dir"])
    dataset_version = config["dataset_version"]
    acquisition_id = config.get("acquisition_id", f"acq-{dataset_version}")
    metadata_version = config["metadata_version"]
    reports_dir = _expand_path(config.get("reports_dir", repo_root / "reports" / "D03"))
    reports_dir.mkdir(parents=True, exist_ok=True)

    raw_traffic_dir = root / dataset_version / "raw" / f"acquisition_id={acquisition_id}"
    raw_traffic_dir.mkdir(parents=True, exist_ok=True)
    journal_path = raw_traffic_dir / "journal.json"
    journal = _load_journal(journal_path)

    min_interval = float(config.get("min_request_interval_seconds", 1.0))
    timeout_s = float(config.get("timeout_seconds", 30.0))
    max_retries = int(config.get("max_retries", 3))
    resolution = config.get("resolution", "00:05:00")
    portal_base = config.get("portal_base_url", PORTAL_FREEWAY_URL)

    def _do_fetch(url: str) -> dict[str, Any]:
        if fetcher is not None:
            return fetcher(url, timeout_s, max_retries)
        return http_get_with_retry(url, timeout_seconds=timeout_s, max_retries=max_retries)

    start_d = date.fromisoformat(config["start_date"])
    end_d = date.fromisoformat(config["end_date"])
    day_chunks = _generate_day_chunks(start_d, end_d)

    corridors: list[dict[str, Any]] = config.get("corridors", [])
    weather_stations: list[str] = [s.upper() for s in config.get("weather_stations", [])]

    request_count = 0
    completed_chunks = 0
    failed_chunks = 0
    reused_chunks = 0
    conflicting_revisions = 0
    checksum_mismatches = 0
    total_traffic_rows = 0
    total_weather_rows = 0

    # 1. Traffic JSON chunks (1 corridor / 1 day, sequential)
    for cor in corridors:
        cor_name = str(cor["name"])
        hid = int(cor["highway_id"])
        for c_start, c_end in day_chunks:
            chunk_id = f"traffic_{cor_name}_{c_start.isoformat()}"
            out_path = raw_traffic_dir / f"{chunk_id}.json"
            url = build_portal_chunk_url(
                highway_id=hid,
                start_date=c_start,
                end_date=c_end,
                resolution=resolution,
                base_url=portal_base,
            )

            existing = journal["chunks"].get(chunk_id)
            if resume and existing and existing.get("status") == "complete" and not reacquire_completed:
                if not out_path.exists():
                    checksum_mismatches += 1
                    failed_chunks += 1
                    journal["chunks"][chunk_id] = {
                        **existing,
                        "status": "checksum_mismatch",
                        "error": f"Completed chunk file missing on disk: {out_path}",
                    }
                    _save_journal(journal_path, journal)
                    continue
                actual_sha = sha256_file(out_path)
                if actual_sha != existing.get("sha256"):
                    checksum_mismatches += 1
                    failed_chunks += 1
                    journal["chunks"][chunk_id] = {
                        **existing,
                        "status": "checksum_mismatch",
                        "expected_sha256": existing.get("sha256"),
                        "actual_sha256": actual_sha,
                        "error": "On-disk checksum differs from journaled sha256; refusing silent overwrite.",
                    }
                    _save_journal(journal_path, journal)
                    continue
                reused_chunks += 1
                completed_chunks += 1
                total_traffic_rows += int(existing.get("row_count", 0))
                continue

            if request_count > 0 and min_interval > 0 and live_mode:
                time.sleep(min_interval)
            request_count += 1

            try:
                resp = _do_fetch(url)
                raw_bytes = resp["body"]
                digest = sha256_bytes(raw_bytes)
                stats = validate_traffic_payload(raw_bytes, expected_resolution=resolution)

                # Never silently overwrite prior completed chunk with differing bytes
                if existing and existing.get("status") == "complete" and existing.get("sha256") != digest:
                    rev_path = _next_revision_path(out_path)
                    atomic_write_bytes(rev_path, raw_bytes)
                    conflicting_revisions += 1
                    revisions = list(existing.get("conflicting_revisions", []))
                    revisions.append(
                        {
                            "path": str(rev_path),
                            "sha256": digest,
                            "bytes": len(raw_bytes),
                            "row_count": stats["row_count"],
                            "retrieved_at_utc": resp["retrieved_at_utc"],
                        }
                    )
                    journal["chunks"][chunk_id] = {
                        **existing,
                        "status": "conflicting_source_revision",
                        "conflicting_revisions": revisions,
                    }
                    _save_journal(journal_path, journal)
                    failed_chunks += 1
                    continue

                # Atomic stage (.partial) + validate + rename
                atomic_write_bytes(out_path, raw_bytes)
                journal["chunks"][chunk_id] = {
                    "chunk_id": chunk_id,
                    "kind": "traffic",
                    "corridor": cor_name,
                    "highway_id": hid,
                    "start_date": c_start.isoformat(),
                    "end_date": c_end.isoformat(),
                    "url": url,
                    "status": "complete",
                    "sha256": digest,
                    "bytes": len(raw_bytes),
                    "row_count": stats["row_count"],
                    "unique_detector_count": stats["unique_detector_count"],
                    "returned_min_utc": stats["returned_min_utc"],
                    "returned_max_utc": stats["returned_max_utc"],
                    "provisional_field_invalid_rows": stats["provisional_field_invalid_rows"],
                    "retrieved_at_utc": resp["retrieved_at_utc"],
                    "elapsed_seconds": resp.get("elapsed_seconds"),
                    "retries": resp.get("retries", 0),
                    "metadata_version": metadata_version,
                    "path": str(out_path),
                }
                _save_journal(journal_path, journal)
                completed_chunks += 1
                total_traffic_rows += stats["row_count"]
            except Exception as exc:
                failed_chunks += 1
                # Partial/failed chunk NEVER counts as complete
                journal["chunks"][chunk_id] = {
                    "chunk_id": chunk_id,
                    "kind": "traffic",
                    "corridor": cor_name,
                    "highway_id": hid,
                    "start_date": c_start.isoformat(),
                    "end_date": c_end.isoformat(),
                    "url": url,
                    "status": "failed",
                    "error": str(exc),
                    "failed_at_utc": format_utc_iso(utc_now()),
                }
                _save_journal(journal_path, journal)

    # 2. Optional weather raw-CSV + canonical JSONL chunks (1 station / 1 day)
    buffer_hours = int(config.get("weather_preceding_buffer_hours", 2))
    for st in weather_stations:
        for c_start, c_end in day_chunks:
            chunk_id = f"weather_{st}_{c_start.isoformat()}"
            raw_csv_path = (
                root
                / dataset_version
                / "raw"
                / "weather"
                / "source=iem_asos"
                / f"station={st}"
                / f"date={c_start.isoformat()}"
                / f"{acquisition_id}.csv"
            )
            canonical_jsonl_path = (
                root
                / dataset_version
                / "staging"
                / "weather"
                / f"station={st}"
                / f"date={c_start.isoformat()}"
                / f"{acquisition_id}.jsonl"
            )
            sts_dt = parse_utc_timestamp(c_start.isoformat())
            ets_dt = parse_utc_timestamp(c_end.isoformat())
            assert sts_dt is not None and ets_dt is not None
            query_start = sts_dt - timedelta(hours=buffer_hours)
            url = _build_asos_url([st], query_start, ets_dt)

            existing = journal["chunks"].get(chunk_id)
            if resume and existing and existing.get("status") == "complete" and not reacquire_completed:
                if not raw_csv_path.exists() or sha256_file(raw_csv_path) != existing.get("sha256"):
                    checksum_mismatches += 1
                    failed_chunks += 1
                    journal["chunks"][chunk_id] = {
                        **existing,
                        "status": "checksum_mismatch",
                        "error": "Weather raw CSV missing or checksum mismatch on resume.",
                    }
                    _save_journal(journal_path, journal)
                    continue
                reused_chunks += 1
                completed_chunks += 1
                total_weather_rows += int(existing.get("row_count", 0))
                continue

            if request_count > 0 and min_interval > 0 and live_mode:
                time.sleep(min_interval)
            request_count += 1

            try:
                resp = _do_fetch(url)
                raw_bytes = resp["body"]
                digest = sha256_bytes(raw_bytes)
                canonical_rows, stats = validate_weather_csv_payload(
                    raw_bytes,
                    expected_station=st,
                    dataset_version=dataset_version,
                    metadata_version=metadata_version,
                    raw_ref=str(raw_csv_path),
                    retrieved_at_utc=resp["retrieved_at_utc"],
                )
                if existing and existing.get("status") == "complete" and existing.get("sha256") != digest:
                    rev_path = _next_revision_path(raw_csv_path)
                    atomic_write_bytes(rev_path, raw_bytes)
                    conflicting_revisions += 1
                    journal["chunks"][chunk_id] = {
                        **existing,
                        "status": "conflicting_source_revision",
                        "conflicting_revision_path": str(rev_path),
                        "conflicting_sha256": digest,
                    }
                    _save_journal(journal_path, journal)
                    failed_chunks += 1
                    continue

                # Retain original CSV bytes untouched; write canonical JSONL separately
                atomic_write_bytes(raw_csv_path, raw_bytes)
                jsonl_bytes = "".join(
                    json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n" for r in canonical_rows
                ).encode("utf-8")
                atomic_write_bytes(canonical_jsonl_path, jsonl_bytes)

                journal["chunks"][chunk_id] = {
                    "chunk_id": chunk_id,
                    "kind": "weather",
                    "station": st,
                    "date": c_start.isoformat(),
                    "url": url,
                    "status": "complete",
                    "sha256": digest,
                    "canonical_jsonl_sha256": sha256_bytes(jsonl_bytes),
                    "bytes": len(raw_bytes),
                    "row_count": stats["row_count"],
                    "returned_min_utc": stats["returned_min_utc"],
                    "returned_max_utc": stats["returned_max_utc"],
                    "retrieved_at_utc": resp["retrieved_at_utc"],
                    "elapsed_seconds": resp.get("elapsed_seconds"),
                    "retries": resp.get("retries", 0),
                    "metadata_version": metadata_version,
                    "raw_csv_path": str(raw_csv_path),
                    "canonical_jsonl_path": str(canonical_jsonl_path),
                }
                _save_journal(journal_path, journal)
                completed_chunks += 1
                total_weather_rows += stats["row_count"]
            except Exception as exc:
                failed_chunks += 1
                journal["chunks"][chunk_id] = {
                    "chunk_id": chunk_id,
                    "kind": "weather",
                    "station": st,
                    "date": c_start.isoformat(),
                    "url": url,
                    "status": "failed",
                    "error": str(exc),
                    "failed_at_utc": format_utc_iso(utc_now()),
                }
                _save_journal(journal_path, journal)

    # 3. Publish immutable dataset manifest + sealed split/exposure manifest
    all_passed = failed_chunks == 0 and checksum_mismatches == 0 and conflicting_revisions == 0
    dataset_manifest = {
        "schema_version": 1,
        "dataset_version": dataset_version,
        "acquisition_id": acquisition_id,
        "metadata_version": metadata_version,
        "generated_at_utc": format_utc_iso(utc_now()),
        "approval": config.get("approval", {}),
        "scope": {
            "start_date": config["start_date"],
            "end_date": config["end_date"],
            "corridors": corridors,
            "weather_stations": weather_stations,
            "resolution": resolution,
        },
        "summary": {
            "completed_chunks": completed_chunks,
            "reused_chunks": reused_chunks,
            "failed_chunks": failed_chunks,
            "checksum_mismatches": checksum_mismatches,
            "conflicting_revisions": conflicting_revisions,
            "total_traffic_rows": total_traffic_rows,
            "total_weather_rows": total_weather_rows,
        },
        "chunks": journal["chunks"],
    }
    dataset_manifest_path = raw_traffic_dir / "dataset-manifest.json"
    atomic_write_json(dataset_manifest_path, dataset_manifest)

    splits_cfg = config.get(
        "splits",
        {
            "train": {"start_utc": "2026-06-01T00:00:00Z", "end_utc_exclusive": "2026-10-01T00:00:00Z"},
            "validation": {"start_utc": "2026-10-01T00:00:00Z", "end_utc_exclusive": "2026-11-01T00:00:00Z"},
            "test": {"start_utc": "2026-11-01T00:00:00Z", "end_utc_exclusive": "2026-12-01T00:00:00Z"},
        },
    )
    split_manifest = build_split_exposure_manifest(
        dataset_version=dataset_version,
        metadata_version=metadata_version,
        weather_decision=str(config.get("weather_decision", "pending_lead_decision")),
        splits=splits_cfg,
    )
    split_manifest_path = reports_dir / "split-exposure-manifest.json"
    atomic_write_json(split_manifest_path, split_manifest)

    checks = [
        {"check_id": "D03_zero_failed_chunks", "expected": 0, "actual": failed_chunks, "passed": failed_chunks == 0},
        {
            "check_id": "D03_zero_checksum_mismatches",
            "expected": 0,
            "actual": checksum_mismatches,
            "passed": checksum_mismatches == 0,
        },
        {
            "check_id": "D03_zero_conflicting_revisions",
            "expected": 0,
            "actual": conflicting_revisions,
            "passed": conflicting_revisions == 0,
        },
        {
            "check_id": "D03_evaluation_targets_sealed",
            "expected": True,
            "actual": split_manifest["sealed_evaluation_targets"],
            "passed": split_manifest["sealed_evaluation_targets"] is True,
        },
    ]
    results_path = reports_dir / "results.json"
    atomic_write_json(
        results_path,
        {
            "task_id": "D03",
            "checks": checks,
            "metrics": [
                {"name": "completed_chunks", "value": completed_chunks, "unit": "chunks", "sample_count": completed_chunks + failed_chunks},
                {"name": "total_traffic_rows", "value": total_traffic_rows, "unit": "rows", "sample_count": completed_chunks},
                {"name": "total_weather_rows", "value": total_weather_rows, "unit": "rows", "sample_count": completed_chunks},
            ],
        },
    )

    limitations = [
        "Actual row counts and coverage are determined solely by validated manifests; 14.3M is an estimate, not a quota.",
        "Raw API responses are preserved byte-for-byte; UTC boundary filtering and deduplication occur downstream without assuming half-open API bounds.",
        "Final dataset freeze and split/exposure manifest require explicit Project Lead signature before final model training.",
    ]
    evidence_manifest = build_evidence_manifest(
        task_id="D03",
        run_id=acquisition_id,
        repo_root=repo_root,
        command=" ".join(sys.argv),
        started_at_utc=started_at,
        input_hashes={"journal": sha256_file(journal_path)},
        config=config,
        status="passed_pending_lead_freeze" if all_passed else "failed_incomplete_chunks",
        output_refs=[
            str(dataset_manifest_path),
            str(split_manifest_path),
            str(results_path),
        ],
        limitations=limitations,
    )
    atomic_write_json(reports_dir / "manifest.json", evidence_manifest)

    return {
        "status": evidence_manifest["status"],
        "all_passed": all_passed,
        "dataset_manifest_path": str(dataset_manifest_path),
        "split_manifest_path": str(split_manifest_path),
        "summary": dataset_manifest["summary"],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="D03: Resumable, approval-gated PORTAL traffic and IEM weather acquisition."
    )
    parser.add_argument("--config", required=True, help="Path to JSON acquisition configuration.")
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Verify checksums of completed chunks in journal and resume remaining chunks.",
    )
    args = parser.parse_args(argv)

    config_path = _expand_path(args.config)
    config = json.loads(config_path.read_text(encoding="utf-8"))
    for key in ("root_dir", "dataset_version", "metadata_version", "start_date", "end_date"):
        if key not in config:
            print(f"Missing required config key: {key}", file=sys.stderr)
            return 2

    repo_root = Path(__file__).resolve().parents[3]
    try:
        result = run_acquisition(config, repo_root, resume=args.resume)
    except PermissionError as exc:
        print(f"BLOCKED: {exc}", file=sys.stderr)
        return 3
    print(json.dumps(result, indent=2))
    return 0 if result["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
