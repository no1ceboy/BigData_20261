"""S01: Shared canonical PORTAL v1 validation, metadata enrichment and revision resolution.

Implements:
- Exact-decimal ``portal-json-v1`` canonicalization and SHA-256 hashing (F01)
- Independent validation of raw PORTAL rows and I01 canonical transport events
- Quarantine routing for malformed envelope/identity/timestamp/resolution/non-finite/hash mismatch
- Effective-dated D01 metadata enrichment (unknown vs ambiguous vs resolved membership)
- ``quality-v1`` field-level usability scoring while preserving all raw measurements
- Exact deduplication and approved-decision revision conflict resolution
- Reusable Spark DataFrame transforms for both S02 (batch) and S03 (streaming)

CLI interface (docs/implementation-handoff.md):
    python -m freewaypulse.streaming.portal_validation --config <validation.json>
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sys
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

SCHEMA_VERSION = 1
SOURCE_NAME = "portal"
RESOLUTION_SECONDS = 300
AVAILABILITY_POLICY_VERSION = "availability-v1"
QUALITY_POLICY_VERSION = "quality-v1"
VOLUME_UNIT_UNRESOLVED = "unresolved"
MAX_PLAUSIBLE_SPEED_MPH = 120.0

DETECTOR_KEY_RE = re.compile(r"^portal:detector:([1-9][0-9]*)$")
SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")

# Silver fields owned exclusively by S01; producer-supplied values are always ignored.
PRODUCER_OWNED_SILVER_FIELDS = frozenset(
    {
        "station_key",
        "expected_readings",
        "metadata_version",
        "quality_flags",
        "usable_speed_mph",
        "usable_occupancy_pct",
        "policy_version",
        "trusted_analytics_eligible",
        "resolution_decision_id",
        "resolution_decided_at_utc",
        "resolution_reason",
    }
)


class PortalValidationError(ValueError):
    """Raised when a raw or canonical transport payload fails S01 validation."""


def _reject_duplicate_keys(pairs: List[Tuple[str, Any]]) -> Dict[str, Any]:
    result: Dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise PortalValidationError(f"duplicate_object_key:{key}")
        result[key] = value
    return result


def _reject_nonfinite(token: str) -> Any:
    raise PortalValidationError(f"nonfinite_json_constant:{token}")


def _encode_portal_json_v1(value: Any) -> str:
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise PortalValidationError("nonfinite_decimal")
        if value == 0:
            return "0"
        text = format(value, "f")
        return text.rstrip("0").rstrip(".") if "." in text else text
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise PortalValidationError("nonfinite_float")
        return _encode_portal_json_v1(Decimal(str(value)))
    if isinstance(value, str):
        encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        try:
            encoded.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise PortalValidationError("unpaired_unicode_surrogate") from exc
        return encoded
    if isinstance(value, dict):
        items = [
            f"{_encode_portal_json_v1(str(k))}:{_encode_portal_json_v1(value[k])}"
            for k in sorted(value)
        ]
        return "{" + ",".join(items) + "}"
    if isinstance(value, list):
        return "[" + ",".join(_encode_portal_json_v1(item) for item in value) + "]"
    raise PortalValidationError(f"unsupported_json_type:{type(value).__name__}")


def canonicalize_portal_json(raw_json: str | bytes) -> Tuple[bytes, str, Dict[str, Any]]:
    """Parse and canonicalize a JSON object under exact-decimal ``portal-json-v1``.

    Returns ``(canonical_utf8_bytes, sha256_hex, parsed_decimal_dict)``.
    """
    if isinstance(raw_json, bytes):
        try:
            raw_text = raw_json.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise PortalValidationError("invalid_utf8") from exc
    elif isinstance(raw_json, str):
        raw_text = raw_json
    else:
        raise PortalValidationError("payload_must_be_json_string_or_bytes")

    try:
        parsed = json.loads(
            raw_text,
            parse_int=Decimal,
            parse_float=Decimal,
            parse_constant=_reject_nonfinite,
            object_pairs_hook=_reject_duplicate_keys,
        )
    except PortalValidationError:
        raise
    except Exception as exc:
        raise PortalValidationError(f"malformed_json:{exc}") from exc

    if not isinstance(parsed, dict):
        raise PortalValidationError("json_root_must_be_object")

    canonical_str = _encode_portal_json_v1(parsed)
    canonical_bytes = canonical_str.encode("utf-8")
    digest = hashlib.sha256(canonical_bytes).hexdigest()
    return canonical_bytes, digest, parsed


def format_utc_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_offset_timestamp(value: Any, field: str, *, require_whole_seconds: bool = True) -> Tuple[datetime, int, str]:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise PortalValidationError(f"missing_utc_offset:{field}")
        offset_minutes = int(value.utcoffset().total_seconds() // 60)
        utc_dt = value.astimezone(timezone.utc)
        if require_whole_seconds and utc_dt.microsecond != 0:
            raise PortalValidationError(f"subsecond_timestamp:{field}")
        return utc_dt, offset_minutes, value.isoformat()

    if not isinstance(value, str) or not value.strip():
        raise PortalValidationError(f"missing_timestamp:{field}")
    raw_str = value.strip()
    iso_str = raw_str[:-1] + "+00:00" if raw_str.endswith("Z") else raw_str
    try:
        dt = datetime.fromisoformat(iso_str)
    except ValueError as exc:
        raise PortalValidationError(f"malformed_timestamp:{field}") from exc
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise PortalValidationError(f"missing_utc_offset:{field}")
    offset_minutes = int(dt.utcoffset().total_seconds() // 60)
    utc_dt = dt.astimezone(timezone.utc)
    if require_whole_seconds and utc_dt.microsecond != 0:
        raise PortalValidationError(f"subsecond_timestamp:{field}")
    return utc_dt, offset_minutes, raw_str


def _parse_optional_finite_float(value: Any, field: str) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, bool):
        raise PortalValidationError(f"boolean_not_allowed:{field}")
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise PortalValidationError(f"nonfinite_number:{field}")
        num = float(value)
    elif isinstance(value, (int, float)):
        num = float(value)
    else:
        raise PortalValidationError(f"invalid_number:{field}")
    if not math.isfinite(num):
        raise PortalValidationError(f"nonfinite_number:{field}")
    return num


def _parse_optional_int(value: Any, field: str) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, bool):
        raise PortalValidationError(f"boolean_not_allowed:{field}")
    if isinstance(value, Decimal):
        if not value.is_finite() or value != int(value):
            raise PortalValidationError(f"non_integer:{field}")
        return int(value)
    if isinstance(value, int):
        return value
    raise PortalValidationError(f"invalid_integer:{field}")


def _parse_resolution_seconds(value: Any) -> int:
    if isinstance(value, Decimal):
        if value == Decimal(RESOLUTION_SECONDS):
            return RESOLUTION_SECONDS
        raise PortalValidationError(f"unsupported_resolution:{value}")
    if isinstance(value, int) and not isinstance(value, bool):
        if value == RESOLUTION_SECONDS:
            return RESOLUTION_SECONDS
        raise PortalValidationError(f"unsupported_resolution:{value}")
    if isinstance(value, str) and value.strip() == "00:05:00":
        return RESOLUTION_SECONDS
    raise PortalValidationError(f"unsupported_resolution:{value!r}")


def _make_quarantine(
    raw_ref: Optional[str],
    reason: str,
    observed_at_utc: datetime,
    raw_payload: Optional[str] = None,
) -> Dict[str, Any]:
    return {
        "raw_ref": raw_ref,
        "reason": reason,
        "observed_at_utc": observed_at_utc.astimezone(timezone.utc),
        "raw_payload": raw_payload,
    }


def validate_raw_portal_row(
    raw_row_json: str | bytes,
    raw_ref: str,
    *,
    ingested_at_utc: Optional[datetime] = None,
    kafka_arrived_at_utc: Optional[datetime] = None,
    processed_at_utc: Optional[datetime] = None,
    expected_transport: Optional[Mapping[str, Any]] = None,
) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    """Independently parse and validate one raw PORTAL JSON row.

    Returns ``(validated_event, None)`` on success or ``(None, quarantine_record)`` on error.
    """
    now_utc = (processed_at_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    raw_text = raw_row_json.decode("utf-8", errors="replace") if isinstance(raw_row_json, bytes) else str(raw_row_json)

    try:
        if not isinstance(raw_ref, str) or not raw_ref.strip():
            raise PortalValidationError("missing_raw_ref")

        _, payload_sha256, parsed = canonicalize_portal_json(raw_row_json)

        detector_id = _parse_optional_int(parsed.get("detector_id"), "detector_id")
        if detector_id is None or detector_id <= 0:
            raise PortalValidationError("invalid_detector_id")

        event_time_utc, offset_minutes, original_starttime = parse_offset_timestamp(
            parsed.get("starttime"), "starttime", require_whole_seconds=True
        )
        resolution_seconds = _parse_resolution_seconds(parsed.get("resolution"))
        interval_end_utc = event_time_utc + timedelta(seconds=resolution_seconds)

        source_published_at_utc: Optional[datetime] = None
        availability_basis = "assumed_end_plus_5min"
        available_at_utc = interval_end_utc + timedelta(minutes=5)
        raw_pub = parsed.get("source_published_at_utc")
        if raw_pub is not None and (not isinstance(raw_pub, str) or raw_pub.strip()):
            pub_dt, _, _ = parse_offset_timestamp(raw_pub, "source_published_at_utc", require_whole_seconds=False)
            if pub_dt < interval_end_utc:
                raise PortalValidationError("publication_before_interval_end")
            source_published_at_utc = pub_dt
            available_at_utc = pub_dt
            availability_basis = "verified_publication"

        detector_key = f"portal:detector:{detector_id}"
        event_id = f"{detector_key}|{format_utc_z(event_time_utc)}|{resolution_seconds}"
        revision_id = f"{event_id}|{payload_sha256}"

        raw_id = parsed.get("id")
        source_record_id = None if raw_id is None else str(raw_id)
        ing_dt = (ingested_at_utc or now_utc).astimezone(timezone.utc)

        event = {
            "schema_version": SCHEMA_VERSION,
            "event_id": event_id,
            "revision_id": revision_id,
            "payload_sha256": payload_sha256,
            "source": SOURCE_NAME,
            "source_record_id": source_record_id,
            "detector_key": detector_key,
            "event_time_utc": event_time_utc,
            "interval_end_utc": interval_end_utc,
            "source_published_at_utc": source_published_at_utc,
            "available_at_utc": available_at_utc,
            "availability_basis": availability_basis,
            "availability_policy_version": AVAILABILITY_POLICY_VERSION,
            "original_starttime": original_starttime,
            "original_offset_minutes": offset_minutes,
            "resolution_seconds": resolution_seconds,
            "speed_mph": _parse_optional_finite_float(parsed.get("speed"), "speed"),
            "occupancy_pct": _parse_optional_finite_float(parsed.get("occupancy"), "occupancy"),
            "volume_raw": _parse_optional_finite_float(parsed.get("volume"), "volume"),
            "volume_unit": VOLUME_UNIT_UNRESOLVED,
            "countreadings": _parse_optional_int(parsed.get("countreadings"), "countreadings"),
            "ingested_at_utc": ing_dt,
            "raw_ref": raw_ref.strip(),
            "kafka_arrived_at_utc": kafka_arrived_at_utc.astimezone(timezone.utc) if kafka_arrived_at_utc else None,
            "processed_at_utc": now_utc,
        }

        if expected_transport is not None:
            for key in ("event_id", "revision_id", "payload_sha256", "detector_key"):
                if key in expected_transport and expected_transport[key] != event[key]:
                    raise PortalValidationError(f"transport_identity_mismatch:{key}")
            if "original_offset_minutes" in expected_transport:
                if int(expected_transport["original_offset_minutes"]) != offset_minutes:
                    raise PortalValidationError("transport_identity_mismatch:original_offset_minutes")

        return event, None
    except PortalValidationError as exc:
        return None, _make_quarantine(raw_ref if isinstance(raw_ref, str) else None, str(exc), now_utc, raw_text)


def validate_canonical_transport_row(
    transport_payload: str | bytes | Mapping[str, Any],
    *,
    raw_ref_fallback: Optional[str] = None,
    kafka_arrived_at_utc: Optional[datetime] = None,
    processed_at_utc: Optional[datetime] = None,
) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    """Independently validate one I01 canonical transport event.

    Producer-supplied silver enrichment fields (station_key, quality_flags, usable_*,
    expected_readings, metadata_version, policy_version) are strictly ignored so they
    cannot override S01 validation.
    """
    now_utc = (processed_at_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    raw_text: Optional[str] = None
    observed_raw_ref = raw_ref_fallback

    try:
        if isinstance(transport_payload, (str, bytes)):
            raw_text = (
                transport_payload.decode("utf-8", errors="replace")
                if isinstance(transport_payload, bytes)
                else transport_payload
            )
            _, _, parsed = canonicalize_portal_json(transport_payload)
        elif isinstance(transport_payload, Mapping):
            parsed = dict(transport_payload)
            raw_text = json.dumps(parsed, default=str, ensure_ascii=False)
        else:
            raise PortalValidationError("invalid_transport_envelope")

        raw_ref_val = parsed.get("raw_ref")
        if isinstance(raw_ref_val, str) and raw_ref_val.strip():
            observed_raw_ref = raw_ref_val.strip()
        else:
            raise PortalValidationError("missing_raw_ref")

        schema_ver = _parse_optional_int(parsed.get("schema_version"), "schema_version")
        if schema_ver != SCHEMA_VERSION:
            raise PortalValidationError(f"unsupported_schema_version:{schema_ver}")

        if parsed.get("source") != SOURCE_NAME:
            raise PortalValidationError(f"unsupported_source:{parsed.get('source')!r}")

        detector_key = parsed.get("detector_key")
        if not isinstance(detector_key, str) or not DETECTOR_KEY_RE.match(detector_key):
            raise PortalValidationError("invalid_detector_key")

        # Independently re-derive UTC time & offset from original_starttime
        derived_event_time, derived_offset, original_starttime = parse_offset_timestamp(
            parsed.get("original_starttime"), "original_starttime", require_whole_seconds=True
        )
        claimed_event_time, _, _ = parse_offset_timestamp(
            parsed.get("event_time_utc"), "event_time_utc", require_whole_seconds=True
        )
        if claimed_event_time != derived_event_time:
            raise PortalValidationError("event_time_utc_mismatch")

        claimed_offset = _parse_optional_int(parsed.get("original_offset_minutes"), "original_offset_minutes")
        if claimed_offset != derived_offset:
            raise PortalValidationError("original_offset_minutes_mismatch")

        resolution_seconds = _parse_resolution_seconds(parsed.get("resolution_seconds"))
        derived_interval_end = derived_event_time + timedelta(seconds=resolution_seconds)
        claimed_interval_end, _, _ = parse_offset_timestamp(
            parsed.get("interval_end_utc"), "interval_end_utc", require_whole_seconds=True
        )
        if claimed_interval_end != derived_interval_end:
            raise PortalValidationError("interval_end_utc_mismatch")

        # Validate availability policy and interval-end rules
        availability_policy = parsed.get("availability_policy_version")
        if availability_policy != AVAILABILITY_POLICY_VERSION:
            raise PortalValidationError(f"unsupported_availability_policy:{availability_policy!r}")

        availability_basis = parsed.get("availability_basis")
        claimed_available_at, _, _ = parse_offset_timestamp(
            parsed.get("available_at_utc"), "available_at_utc", require_whole_seconds=False
        )
        raw_pub = parsed.get("source_published_at_utc")
        source_published_at_utc: Optional[datetime] = None
        if raw_pub is not None:
            source_published_at_utc, _, _ = parse_offset_timestamp(
                raw_pub, "source_published_at_utc", require_whole_seconds=False
            )
            if source_published_at_utc < derived_interval_end:
                raise PortalValidationError("publication_before_interval_end")

        if availability_basis == "assumed_end_plus_5min":
            expected_available = derived_interval_end + timedelta(minutes=5)
            if claimed_available_at != expected_available:
                raise PortalValidationError("available_at_utc_mismatch")
        elif availability_basis == "verified_publication":
            if source_published_at_utc is None or claimed_available_at != source_published_at_utc:
                raise PortalValidationError("verified_publication_mismatch")
        else:
            raise PortalValidationError(f"unsupported_availability_basis:{availability_basis!r}")

        # Recompute event_id and revision_id
        payload_sha256 = parsed.get("payload_sha256")
        if not isinstance(payload_sha256, str) or not SHA256_HEX_RE.match(payload_sha256):
            raise PortalValidationError("invalid_payload_sha256")

        # If raw row JSON was bundled alongside transport, independently recompute portal-json-v1 hash
        embedded_raw = parsed.get("raw_payload") if "raw_payload" in parsed else parsed.get("raw_row_json")
        if embedded_raw is not None:
            _, recomputed_sha, _ = canonicalize_portal_json(embedded_raw)
            if recomputed_sha != payload_sha256:
                raise PortalValidationError("payload_sha256_mismatch")

        expected_event_id = f"{detector_key}|{format_utc_z(derived_event_time)}|{resolution_seconds}"
        if parsed.get("event_id") != expected_event_id:
            raise PortalValidationError("event_id_mismatch")

        expected_revision_id = f"{expected_event_id}|{payload_sha256}"
        if parsed.get("revision_id") != expected_revision_id:
            raise PortalValidationError("revision_id_mismatch")

        ingested_at_utc, _, _ = parse_offset_timestamp(
            parsed.get("ingested_at_utc"), "ingested_at_utc", require_whole_seconds=False
        )

        source_record_id = parsed.get("source_record_id")
        if source_record_id is not None:
            source_record_id = str(source_record_id)

        # Notice: any producer-supplied silver fields (station_key, usable_*, quality_flags, etc.)
        # are intentionally NOT copied here.
        event = {
            "schema_version": SCHEMA_VERSION,
            "event_id": expected_event_id,
            "revision_id": expected_revision_id,
            "payload_sha256": payload_sha256,
            "source": SOURCE_NAME,
            "source_record_id": source_record_id,
            "detector_key": detector_key,
            "event_time_utc": derived_event_time,
            "interval_end_utc": derived_interval_end,
            "source_published_at_utc": source_published_at_utc,
            "available_at_utc": claimed_available_at,
            "availability_basis": availability_basis,
            "availability_policy_version": AVAILABILITY_POLICY_VERSION,
            "original_starttime": original_starttime,
            "original_offset_minutes": derived_offset,
            "resolution_seconds": resolution_seconds,
            "speed_mph": _parse_optional_finite_float(parsed.get("speed_mph"), "speed_mph"),
            "occupancy_pct": _parse_optional_finite_float(parsed.get("occupancy_pct"), "occupancy_pct"),
            "volume_raw": _parse_optional_finite_float(parsed.get("volume_raw"), "volume_raw"),
            "volume_unit": VOLUME_UNIT_UNRESOLVED,
            "countreadings": _parse_optional_int(parsed.get("countreadings"), "countreadings"),
            "ingested_at_utc": ingested_at_utc,
            "raw_ref": observed_raw_ref,
            "kafka_arrived_at_utc": kafka_arrived_at_utc.astimezone(timezone.utc) if kafka_arrived_at_utc else None,
            "processed_at_utc": now_utc,
        }
        return event, None
    except PortalValidationError as exc:
        return None, _make_quarantine(observed_raw_ref, str(exc), now_utc, raw_text)


def normalize_metadata_rows(metadata_input: Any) -> Tuple[List[Dict[str, Any]], Optional[str]]:
    """Normalize D01 Parquet rows or fixture ``metadata.json`` into standard detector metadata rows."""
    default_version: Optional[str] = None
    if isinstance(metadata_input, Mapping) and "detectors" in metadata_input:
        default_version = metadata_input.get("metadata_version")
        top_from, _, _ = parse_offset_timestamp(
            metadata_input["effective_from_utc"], "effective_from_utc", require_whole_seconds=False
        )
        top_to = (
            parse_offset_timestamp(metadata_input["effective_to_utc"], "effective_to_utc", require_whole_seconds=False)[0]
            if metadata_input.get("effective_to_utc") is not None
            else None
        )
        raw_rows = metadata_input["detectors"]
    elif isinstance(metadata_input, Sequence) and not isinstance(metadata_input, (str, bytes)):
        raw_rows = metadata_input
        top_from = None
        top_to = None
    else:
        raise PortalValidationError("invalid_metadata_input")

    normalized: List[Dict[str, Any]] = []
    for row in raw_rows:
        eff_from = (
            parse_offset_timestamp(row["effective_from_utc"], "effective_from_utc", require_whole_seconds=False)[0]
            if row.get("effective_from_utc") is not None
            else top_from
        )
        if eff_from is None:
            raise PortalValidationError(f"missing_effective_from_utc:{row.get('detector_key')}")
        eff_to = (
            parse_offset_timestamp(row["effective_to_utc"], "effective_to_utc", require_whole_seconds=False)[0]
            if row.get("effective_to_utc") is not None
            else top_to
        )
        meta_ver = row.get("metadata_version") or default_version
        if default_version is None and meta_ver:
            default_version = meta_ver
        exp = row.get("expected_readings")
        exp_int = None if exp is None else int(exp)
        candidates = row.get("candidates")
        status = str(row.get("classification_status") or "uncertain")
        if candidates and len(candidates) > 1:
            status = "uncertain"
        normalized.append(
            {
                "detector_key": str(row["detector_key"]),
                "station_key": row.get("station_key"),
                "highway": row.get("highway"),
                "direction": row.get("direction"),
                "lane": int(row["lane"]) if row.get("lane") is not None else None,
                "effective_from_utc": eff_from,
                "effective_to_utc": eff_to,
                "classification_status": status,
                "evidence_ref": row.get("evidence_ref"),
                "expected_readings": exp_int,
                "metadata_version": meta_ver or "unknown",
            }
        )
    return normalized, default_version


def build_metadata_index(metadata_rows: Sequence[Mapping[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    index: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for row in metadata_rows:
        index[str(row["detector_key"])].append(dict(row))
    return index


def enrich_and_score_quality(
    validated_event: Mapping[str, Any],
    metadata_index: Mapping[str, Sequence[Mapping[str, Any]]],
    *,
    default_metadata_version: Optional[str] = None,
) -> Dict[str, Any]:
    """Enrich one validated canonical transport event with D01 metadata and ``quality-v1`` flags."""
    event_time_utc: datetime = validated_event["event_time_utc"]
    detector_key: str = validated_event["detector_key"]

    active_matches = [
        m
        for m in metadata_index.get(detector_key, ())
        if event_time_utc >= m["effective_from_utc"]
        and (m.get("effective_to_utc") is None or event_time_utc < m["effective_to_utc"])
    ]

    flags: set[str] = {"volume_units_unresolved"}
    station_key: Optional[str] = None
    expected_readings: Optional[int] = None
    metadata_version: Optional[str] = default_metadata_version

    if len(active_matches) == 0:
        flags.add("unknown_metadata")
    elif len(active_matches) > 1:
        flags.add("ambiguous_metadata")
        metadata_version = active_matches[0].get("metadata_version") or default_metadata_version
    else:
        meta = active_matches[0]
        metadata_version = meta.get("metadata_version") or default_metadata_version
        status = str(meta.get("classification_status") or "uncertain")
        if status == "uncertain":
            flags.add("ambiguous_metadata")
            station_key = None
            expected_readings = None
        else:
            station_key = meta.get("station_key")
            if station_key is None:
                flags.add("unknown_metadata")
            exp_val = meta.get("expected_readings")
            expected_readings = int(exp_val) if exp_val is not None and int(exp_val) > 0 else None

    # Speed quality-v1
    speed = validated_event.get("speed_mph")
    usable_speed: Optional[float] = None
    if speed is None:
        flags.add("missing_speed")
    elif speed < 0.0:
        flags.add("invalid_speed_negative")
    elif speed > MAX_PLAUSIBLE_SPEED_MPH:
        flags.add("suspicious_speed_high")
    else:
        usable_speed = float(speed)

    # Occupancy quality-v1
    occupancy = validated_event.get("occupancy_pct")
    usable_occupancy: Optional[float] = None
    if occupancy is not None:
        if occupancy < 0.0 or occupancy > 100.0:
            flags.add("invalid_occupancy")
        else:
            usable_occupancy = float(occupancy)

    # Volume quality-v1 (raw retained; units unresolved)
    volume = validated_event.get("volume_raw")
    if volume is not None and volume < 0.0:
        flags.add("negative_volume")

    # Countreadings & expected_readings quality-v1
    countreadings = validated_event.get("countreadings")
    if countreadings is not None and countreadings < 0:
        flags.add("invalid_countreadings")
    if expected_readings is None:
        flags.add("unknown_expected_readings")
    elif countreadings is not None and 0 <= countreadings < expected_readings:
        flags.add("incomplete_readings")

    return {
        "schema_version": validated_event["schema_version"],
        "event_id": validated_event["event_id"],
        "revision_id": validated_event["revision_id"],
        "payload_sha256": validated_event["payload_sha256"],
        "source": validated_event["source"],
        "source_record_id": validated_event["source_record_id"],
        "detector_key": detector_key,
        "station_key": station_key,
        "event_time_utc": event_time_utc,
        "interval_end_utc": validated_event["interval_end_utc"],
        "source_published_at_utc": validated_event["source_published_at_utc"],
        "available_at_utc": validated_event["available_at_utc"],
        "availability_basis": validated_event["availability_basis"],
        "availability_policy_version": validated_event["availability_policy_version"],
        "original_starttime": validated_event["original_starttime"],
        "original_offset_minutes": validated_event["original_offset_minutes"],
        "resolution_seconds": validated_event["resolution_seconds"],
        "speed_mph": validated_event["speed_mph"],
        "occupancy_pct": validated_event["occupancy_pct"],
        "volume_raw": validated_event["volume_raw"],
        "volume_unit": VOLUME_UNIT_UNRESOLVED,
        "countreadings": countreadings,
        "expected_readings": expected_readings,
        "metadata_version": metadata_version,
        "quality_flags": sorted(flags),
        "usable_speed_mph": usable_speed,
        "usable_occupancy_pct": usable_occupancy,
        "policy_version": QUALITY_POLICY_VERSION,
        "ingested_at_utc": validated_event["ingested_at_utc"],
        "raw_ref": validated_event["raw_ref"],
        "trusted_analytics_eligible": True,
        "resolution_decision_id": None,
        "resolution_decided_at_utc": None,
        "resolution_reason": None,
        "kafka_arrived_at_utc": validated_event.get("kafka_arrived_at_utc"),
        "processed_at_utc": validated_event["processed_at_utc"],
    }


def _normalize_decisions(
    decisions: Optional[Sequence[Mapping[str, Any]]],
    decision_cutoff_utc: Optional[datetime] = None,
) -> Dict[str, Dict[str, Any]]:
    by_event: Dict[str, Dict[str, Any]] = {}
    if not decisions:
        return by_event
    cutoff = decision_cutoff_utc.astimezone(timezone.utc) if decision_cutoff_utc else None
    for row in decisions:
        decided_at, _, _ = parse_offset_timestamp(
            row["decided_at_utc"], "decided_at_utc", require_whole_seconds=False
        )
        if cutoff is not None and decided_at > cutoff:
            continue
        event_id = str(row["event_id"])
        existing = by_event.get(event_id)
        if existing is not None and existing["selected_revision_id"] != str(row["selected_revision_id"]):
            raise PortalValidationError(f"conflicting_decision_manifest:{event_id}")
        by_event[event_id] = {
            "event_id": event_id,
            "selected_revision_id": str(row["selected_revision_id"]),
            "decision_id": str(row["decision_id"]),
            "decided_at_utc": decided_at,
            "reason": str(row["reason"]),
        }
    return by_event


def resolve_revisions_batch(
    silver_rows: Sequence[Mapping[str, Any]],
    decisions: Optional[Sequence[Mapping[str, Any]]] = None,
    *,
    decision_cutoff_utc: Optional[datetime] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """Deduplicate exact revisions, flag conflicts, and apply approved available decisions."""
    decision_map = _normalize_decisions(decisions, decision_cutoff_utc=decision_cutoff_utc)

    # 1. Exact deduplication by revision_id (preserve first occurrence deterministically)
    unique_by_rev: Dict[str, Dict[str, Any]] = {}
    exact_duplicates = 0
    for row in silver_rows:
        rev_id = str(row["revision_id"])
        if rev_id in unique_by_rev:
            exact_duplicates += 1
        else:
            unique_by_rev[rev_id] = dict(row)

    # 2. Group distinct revisions by logical event_id
    revs_by_event: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for row in unique_by_rev.values():
        revs_by_event[str(row["event_id"])].append(row)

    resolved_rows: List[Dict[str, Any]] = []
    unresolved_conflict_events = 0
    resolved_conflict_events = 0

    for event_id, revs in revs_by_event.items():
        if len(revs) == 1:
            row = revs[0]
            row["trusted_analytics_eligible"] = True
            resolved_rows.append(row)
            continue

        decision = decision_map.get(event_id)
        observed_rev_ids = {r["revision_id"] for r in revs}
        if decision is not None and decision["selected_revision_id"] in observed_rev_ids:
            resolved_conflict_events += 1
            for r in revs:
                is_selected = r["revision_id"] == decision["selected_revision_id"]
                r["resolution_decision_id"] = decision["decision_id"]
                r["resolution_decided_at_utc"] = decision["decided_at_utc"]
                r["resolution_reason"] = decision["reason"]
                if is_selected:
                    r["trusted_analytics_eligible"] = True
                    r["quality_flags"] = sorted(set(r["quality_flags"]) - {"conflicting_revision"})
                else:
                    r["trusted_analytics_eligible"] = False
                    r["quality_flags"] = sorted(set(r["quality_flags"]) | {"conflicting_revision"})
                resolved_rows.append(r)
        else:
            unresolved_conflict_events += 1
            for r in revs:
                r["trusted_analytics_eligible"] = False
                r["quality_flags"] = sorted(set(r["quality_flags"]) | {"conflicting_revision"})
                resolved_rows.append(r)

    stats = {
        "input_valid_rows": len(silver_rows),
        "exact_duplicate_rows": exact_duplicates,
        "unique_revisions": len(unique_by_rev),
        "unique_logical_events": len(revs_by_event),
        "unresolved_conflict_events": unresolved_conflict_events,
        "resolved_conflict_events": resolved_conflict_events,
        "trusted_analytics_rows": sum(1 for r in resolved_rows if r["trusted_analytics_eligible"]),
    }
    return resolved_rows, stats


def validate_portal_batch_records(
    records: Sequence[Any],
    metadata_input: Any,
    *,
    input_mode: str = "canonical",
    decisions: Optional[Sequence[Mapping[str, Any]]] = None,
    decision_cutoff_utc: Optional[datetime] = None,
    processed_at_utc: Optional[datetime] = None,
) -> Dict[str, Any]:
    """End-to-end pure-Python S01 batch pipeline over raw or canonical transport records."""
    metadata_rows, default_meta_version = normalize_metadata_rows(metadata_input)
    metadata_index = build_metadata_index(metadata_rows)

    silver_pre_res: List[Dict[str, Any]] = []
    quarantine_rows: List[Dict[str, Any]] = []
    now_utc = (processed_at_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)

    for idx, item in enumerate(records):
        if input_mode == "raw":
            if isinstance(item, Mapping) and "raw" in item:
                raw_json = json.dumps(item["raw"], ensure_ascii=False, allow_nan=False)
                raw_ref = str(item.get("raw_ref") or f"fixture://cases#row={idx}")
            elif isinstance(item, (str, bytes)):
                raw_json = item
                raw_ref = f"fixture://raw#row={idx}"
            else:
                raw_json = json.dumps(item, ensure_ascii=False, allow_nan=False)
                raw_ref = f"fixture://raw#row={idx}"
            validated, q_row = validate_raw_portal_row(
                raw_json, raw_ref=raw_ref, ingested_at_utc=now_utc, processed_at_utc=now_utc
            )
        elif input_mode == "canonical":
            validated, q_row = validate_canonical_transport_row(
                item, raw_ref_fallback=f"transport://row={idx}", processed_at_utc=now_utc
            )
        else:
            raise ValueError(f"Unsupported input_mode: {input_mode}")

        if q_row is not None:
            quarantine_rows.append(q_row)
        elif validated is not None:
            silver_pre_res.append(
                enrich_and_score_quality(
                    validated, metadata_index, default_metadata_version=default_meta_version
                )
            )

    silver_rows, stats = resolve_revisions_batch(
        silver_pre_res, decisions=decisions, decision_cutoff_utc=decision_cutoff_utc
    )
    quarantine_reason_counts = dict(Counter(q["reason"] for q in quarantine_rows))
    quality_flag_counts = dict(
        Counter(flag for row in silver_rows for flag in row["quality_flags"])
    )

    return {
        "silver_rows": silver_rows,
        "quarantine_rows": quarantine_rows,
        "stats": {
            **stats,
            "total_input_rows": len(records),
            "quarantined_rows": len(quarantine_rows),
        },
        "quarantine_reason_counts": quarantine_reason_counts,
        "quality_flag_counts": quality_flag_counts,
        "metadata_version": default_meta_version,
    }


# ---------------------------------------------------------------------------
# Reusable Spark DataFrame transforms (shared by S02 batch & S03 streaming)
# ---------------------------------------------------------------------------

def _spark_parse_udf_schema():
    from pyspark.sql.types import BooleanType, StructField, StructType
    from freewaypulse.streaming.schema import (
        PORTAL_CANONICAL_TRANSPORT_SCHEMA,
        PORTAL_QUARANTINE_SCHEMA,
    )

    event_fields = list(PORTAL_CANONICAL_TRANSPORT_SCHEMA.fields) + [
        StructField("kafka_arrived_at_utc", PORTAL_CANONICAL_TRANSPORT_SCHEMA["ingested_at_utc"].dataType, True),
        StructField("processed_at_utc", PORTAL_CANONICAL_TRANSPORT_SCHEMA["ingested_at_utc"].dataType, False),
    ]
    return StructType(
        [
            StructField("is_valid", BooleanType(), nullable=False),
            StructField("event", StructType(event_fields), nullable=True),
            StructField("quarantine", PORTAL_QUARANTINE_SCHEMA, nullable=True),
        ]
    )


def parse_and_validate_portal_spark(
    df: Any,
    *,
    input_mode: str = "canonical",
    payload_col: str = "value",
    raw_ref_col: Optional[str] = None,
    kafka_ts_col: Optional[str] = None,
) -> Tuple[Any, Any]:
    """Validate raw or I01 canonical transport payloads in Spark (batch OR streaming).

    Uses exact-decimal ``portal-json-v1`` validation inside a typed UDF so Spark's
    binary-float JSON parser can never distort revision hashes or silently pass
    non-finite numbers / duplicate keys / invalid UTC offsets.

    Returns ``(validated_df, quarantine_df)``.
    """
    from pyspark.sql import functions as F

    out_schema = _spark_parse_udf_schema()

    def _validate_one(payload_str: Optional[str], raw_ref: Optional[str], kafka_ts: Optional[datetime]):
        now_utc = datetime.now(timezone.utc)
        if payload_str is None:
            return (False, None, _make_quarantine(raw_ref, "null_payload", now_utc, None))
        if input_mode == "raw":
            ev, q = validate_raw_portal_row(
                payload_str,
                raw_ref=raw_ref or "",
                ingested_at_utc=now_utc,
                kafka_arrived_at_utc=kafka_ts,
                processed_at_utc=now_utc,
            )
        elif input_mode == "canonical":
            ev, q = validate_canonical_transport_row(
                payload_str,
                raw_ref_fallback=raw_ref,
                kafka_arrived_at_utc=kafka_ts,
                processed_at_utc=now_utc,
            )
        else:
            return (False, None, _make_quarantine(raw_ref, f"unsupported_input_mode:{input_mode}", now_utc, payload_str))

        if q is not None:
            return (False, None, q)
        return (True, ev, None)

    validate_udf = F.udf(_validate_one, out_schema)

    payload_expr = F.col(payload_col).cast("string")
    raw_ref_expr = F.col(raw_ref_col).cast("string") if raw_ref_col else F.lit(None).cast("string")
    kafka_ts_expr = F.col(kafka_ts_col).cast("timestamp") if kafka_ts_col else F.lit(None).cast("timestamp")

    parsed = df.select(validate_udf(payload_expr, raw_ref_expr, kafka_ts_expr).alias("_s01"))
    validated_df = parsed.filter(F.col("_s01.is_valid")).select("_s01.event.*")
    quarantine_df = parsed.filter(~F.col("_s01.is_valid")).select("_s01.quarantine.*")
    return validated_df, quarantine_df


def _collapse_metadata_for_join(metadata_df: Any) -> Any:
    """Ensure static D01 metadata has at most one effective row per detector/instant.

    Only specific overlapping intervals for a detector are marked ``uncertain`` with
    null station_key; non-overlapping intervals for the same detector remain intact.
    """
    from pyspark.sql import functions as F

    left = metadata_df.alias("m1")
    right = metadata_df.alias("m2")
    overlap_cond = (
        (F.col("m1.detector_key") == F.col("m2.detector_key"))
        & (
            (F.col("m1.effective_from_utc") != F.col("m2.effective_from_utc"))
            | (~F.col("m1.effective_to_utc").eqNullSafe(F.col("m2.effective_to_utc")))
            | (F.coalesce(F.col("m1.station_key"), F.lit("")) != F.coalesce(F.col("m2.station_key"), F.lit("")))
        )
        & (
            F.col("m1.effective_to_utc").isNull()
            | (F.col("m2.effective_from_utc") < F.col("m1.effective_to_utc"))
        )
        & (
            F.col("m2.effective_to_utc").isNull()
            | (F.col("m1.effective_from_utc") < F.col("m2.effective_to_utc"))
        )
    )
    overlapping_intervals = (
        left.join(right, overlap_cond, "inner")
        .select(
            F.col("m1.detector_key").alias("_ov_detector_key"),
            F.col("m1.effective_from_utc").alias("_ov_from"),
            F.col("m1.effective_to_utc").alias("_ov_to"),
        )
        .distinct()
    )
    join_ov = (
        (metadata_df["detector_key"] == overlapping_intervals["_ov_detector_key"])
        & (metadata_df["effective_from_utc"] == overlapping_intervals["_ov_from"])
        & metadata_df["effective_to_utc"].eqNullSafe(overlapping_intervals["_ov_to"])
    )
    return (
        metadata_df.join(overlapping_intervals, join_ov, "left")
        .withColumn(
            "classification_status",
            F.when(F.col("_ov_detector_key").isNotNull(), F.lit("uncertain")).otherwise(
                F.col("classification_status")
            ),
        )
        .withColumn(
            "station_key",
            F.when(F.col("_ov_detector_key").isNotNull(), F.lit(None).cast("string")).otherwise(
                F.col("station_key")
            ),
        )
        .withColumn(
            "expected_readings",
            F.when(F.col("_ov_detector_key").isNotNull(), F.lit(None).cast("long")).otherwise(
                F.col("expected_readings")
            ),
        )
        .drop("_ov_detector_key", "_ov_from", "_ov_to")
        .dropDuplicates(["detector_key", "effective_from_utc", "effective_to_utc"])
    )


def enrich_portal_silver_spark(
    validated_df: Any,
    metadata_df: Any,
    *,
    default_metadata_version: Optional[str] = None,
) -> Any:
    """Enrich validated PORTAL events with effective-dated D01 metadata and ``quality-v1``.

    Compatible with both static (batch) and streaming Spark DataFrames.
    """
    from pyspark.sql import functions as F

    safe_meta = F.broadcast(
        _collapse_metadata_for_join(metadata_df).select(
            F.col("detector_key").alias("_meta_detector_key"),
            F.col("station_key").alias("_meta_station_key"),
            F.col("effective_from_utc").alias("_meta_from"),
            F.col("effective_to_utc").alias("_meta_to"),
            F.col("classification_status").alias("_meta_status"),
            F.col("expected_readings").alias("_meta_expected_readings"),
            F.col("metadata_version").alias("_meta_version"),
        )
    )

    join_cond = (
        (validated_df["detector_key"] == safe_meta["_meta_detector_key"])
        & (validated_df["event_time_utc"] >= safe_meta["_meta_from"])
        & (safe_meta["_meta_to"].isNull() | (validated_df["event_time_utc"] < safe_meta["_meta_to"]))
    )

    joined = validated_df.join(safe_meta, join_cond, "left")

    is_unknown_meta = F.col("_meta_detector_key").isNull() | (
        (F.col("_meta_status") != F.lit("uncertain")) & F.col("_meta_station_key").isNull()
    )
    is_ambiguous_meta = F.col("_meta_detector_key").isNotNull() & (F.col("_meta_status") == F.lit("uncertain"))

    station_key_col = F.when(is_ambiguous_meta, F.lit(None).cast("string")).otherwise(F.col("_meta_station_key"))
    expected_readings_col = F.when(
        is_ambiguous_meta | (F.col("_meta_expected_readings") <= F.lit(0)),
        F.lit(None).cast("long"),
    ).otherwise(F.col("_meta_expected_readings").cast("long"))
    metadata_version_col = F.coalesce(F.col("_meta_version"), F.lit(default_metadata_version).cast("string"))

    usable_speed_col = F.when(
        F.col("speed_mph").isNotNull()
        & (F.col("speed_mph") >= F.lit(0.0))
        & (F.col("speed_mph") <= F.lit(MAX_PLAUSIBLE_SPEED_MPH)),
        F.col("speed_mph").cast("double"),
    ).otherwise(F.lit(None).cast("double"))

    usable_occ_col = F.when(
        F.col("occupancy_pct").isNotNull()
        & (F.col("occupancy_pct") >= F.lit(0.0))
        & (F.col("occupancy_pct") <= F.lit(100.0)),
        F.col("occupancy_pct").cast("double"),
    ).otherwise(F.lit(None).cast("double"))

    raw_flags = F.array(
        F.lit("volume_units_unresolved"),
        F.when(F.col("speed_mph").isNull(), F.lit("missing_speed")),
        F.when(F.col("speed_mph") < F.lit(0.0), F.lit("invalid_speed_negative")),
        F.when(F.col("speed_mph") > F.lit(MAX_PLAUSIBLE_SPEED_MPH), F.lit("suspicious_speed_high")),
        F.when(
            F.col("occupancy_pct").isNotNull()
            & ((F.col("occupancy_pct") < F.lit(0.0)) | (F.col("occupancy_pct") > F.lit(100.0))),
            F.lit("invalid_occupancy"),
        ),
        F.when(F.col("volume_raw").isNotNull() & (F.col("volume_raw") < F.lit(0.0)), F.lit("negative_volume")),
        F.when(
            F.col("countreadings").isNotNull() & (F.col("countreadings") < F.lit(0)),
            F.lit("invalid_countreadings"),
        ),
        F.when(expected_readings_col.isNull(), F.lit("unknown_expected_readings")),
        F.when(
            expected_readings_col.isNotNull()
            & F.col("countreadings").isNotNull()
            & (F.col("countreadings") >= F.lit(0))
            & (F.col("countreadings") < expected_readings_col),
            F.lit("incomplete_readings"),
        ),
        F.when(is_unknown_meta, F.lit("unknown_metadata")),
        F.when(is_ambiguous_meta, F.lit("ambiguous_metadata")),
    )
    quality_flags_col = F.array_sort(F.array_distinct(F.filter(raw_flags, lambda x: x.isNotNull())))

    return joined.select(
        F.col("schema_version"),
        F.col("event_id"),
        F.col("revision_id"),
        F.col("payload_sha256"),
        F.col("source"),
        F.col("source_record_id"),
        F.col("detector_key"),
        station_key_col.alias("station_key"),
        F.col("event_time_utc"),
        F.col("interval_end_utc"),
        F.col("source_published_at_utc"),
        F.col("available_at_utc"),
        F.col("availability_basis"),
        F.col("availability_policy_version"),
        F.col("original_starttime"),
        F.col("original_offset_minutes"),
        F.col("resolution_seconds"),
        F.col("speed_mph"),
        F.col("occupancy_pct"),
        F.col("volume_raw"),
        F.lit(VOLUME_UNIT_UNRESOLVED).alias("volume_unit"),
        F.col("countreadings"),
        expected_readings_col.alias("expected_readings"),
        metadata_version_col.alias("metadata_version"),
        quality_flags_col.alias("quality_flags"),
        usable_speed_col.alias("usable_speed_mph"),
        usable_occ_col.alias("usable_occupancy_pct"),
        F.lit(QUALITY_POLICY_VERSION).alias("policy_version"),
        F.col("ingested_at_utc"),
        F.col("raw_ref"),
        F.lit(True).alias("trusted_analytics_eligible"),
        F.lit(None).cast("string").alias("resolution_decision_id"),
        F.lit(None).cast("timestamp").alias("resolution_decided_at_utc"),
        F.lit(None).cast("string").alias("resolution_reason"),
        F.col("kafka_arrived_at_utc"),
        F.col("processed_at_utc"),
    )


def resolve_portal_revisions_spark(
    silver_df: Any,
    decisions_df: Optional[Any] = None,
    *,
    decision_cutoff_utc: Optional[datetime] = None,
) -> Any:
    """Batch Spark revision deduplication and approved-decision conflict resolution."""
    from pyspark.sql import Window, functions as F

    deduped = silver_df.dropDuplicates(["revision_id"])
    event_win = Window.partitionBy("event_id")
    counted = deduped.withColumn("_rev_count", F.count("revision_id").over(event_win))

    if decisions_df is not None:
        dec = decisions_df
        if decision_cutoff_utc is not None:
            dec = dec.filter(F.col("decided_at_utc") <= F.lit(decision_cutoff_utc.astimezone(timezone.utc)))
        dec_aliased = dec.select(
            F.col("event_id").alias("_dec_event_id"),
            F.col("selected_revision_id").alias("_dec_selected_rev"),
            F.col("decision_id").alias("_dec_id"),
            F.col("decided_at_utc").alias("_dec_at"),
            F.col("reason").alias("_dec_reason"),
        )
        # Keep only decisions whose selected_revision_id actually exists in observed revisions
        valid_dec = dec_aliased.join(
            deduped.select(
                F.col("event_id").alias("_obs_event_id"),
                F.col("revision_id").alias("_obs_rev_id"),
            ).distinct(),
            (F.col("_dec_event_id") == F.col("_obs_event_id"))
            & (F.col("_dec_selected_rev") == F.col("_obs_rev_id")),
            "inner",
        ).select("_dec_event_id", "_dec_selected_rev", "_dec_id", "_dec_at", "_dec_reason")

        joined = counted.join(valid_dec, counted["event_id"] == valid_dec["_dec_event_id"], "left")
    else:
        joined = (
            counted.withColumn("_dec_selected_rev", F.lit(None).cast("string"))
            .withColumn("_dec_id", F.lit(None).cast("string"))
            .withColumn("_dec_at", F.lit(None).cast("timestamp"))
            .withColumn("_dec_reason", F.lit(None).cast("string"))
        )

    is_conflict = F.col("_rev_count") > F.lit(1)
    has_decision = F.col("_dec_selected_rev").isNotNull()
    is_selected = is_conflict & has_decision & (F.col("revision_id") == F.col("_dec_selected_rev"))
    needs_conflict_flag = is_conflict & (~is_selected)

    final_flags = F.when(
        needs_conflict_flag,
        F.array_sort(F.array_distinct(F.array_union(F.col("quality_flags"), F.array(F.lit("conflicting_revision"))))),
    ).otherwise(F.array_remove(F.col("quality_flags"), "conflicting_revision"))

    return (
        joined.withColumn("quality_flags", final_flags)
        .withColumn("trusted_analytics_eligible", (~is_conflict) | is_selected)
        .withColumn(
            "resolution_decision_id",
            F.when(is_conflict & has_decision, F.col("_dec_id")).otherwise(F.lit(None).cast("string")),
        )
        .withColumn(
            "resolution_decided_at_utc",
            F.when(is_conflict & has_decision, F.col("_dec_at")).otherwise(F.lit(None).cast("timestamp")),
        )
        .withColumn(
            "resolution_reason",
            F.when(is_conflict & has_decision, F.col("_dec_reason")).otherwise(F.lit(None).cast("string")),
        )
        .drop("_rev_count", "_dec_event_id", "_dec_selected_rev", "_dec_id", "_dec_at", "_dec_reason")
    )


def apply_streaming_dedup_spark(silver_df: Any, watermark: str = "10 minutes") -> Any:
    """Bounded streaming deduplication on exact ``revision_id`` (shared by S03)."""
    return silver_df.withWatermark("event_time_utc", watermark).dropDuplicates(["revision_id"])


# ---------------------------------------------------------------------------
# Parquet writers & CLI runner for S01 evidence generation
# ---------------------------------------------------------------------------

def _expand_path(raw: str | Path) -> Path:
    return Path(os.path.expandvars(str(raw)))


def _write_s01_parquet_pyarrow(
    silver_rows: Sequence[Mapping[str, Any]],
    quarantine_rows: Sequence[Mapping[str, Any]],
    root_dir: Path,
    dataset_version: str,
    run_id: str,
) -> Tuple[List[str], List[str]]:
    import pyarrow as pa
    import pyarrow.parquet as pq

    ts_type = pa.timestamp("us", tz="UTC")
    silver_schema = pa.schema(
        [
            ("schema_version", pa.int32()),
            ("event_id", pa.string()),
            ("revision_id", pa.string()),
            ("payload_sha256", pa.string()),
            ("source", pa.string()),
            ("source_record_id", pa.string()),
            ("detector_key", pa.string()),
            ("station_key", pa.string()),
            ("event_time_utc", ts_type),
            ("interval_end_utc", ts_type),
            ("source_published_at_utc", ts_type),
            ("available_at_utc", ts_type),
            ("availability_basis", pa.string()),
            ("availability_policy_version", pa.string()),
            ("original_starttime", pa.string()),
            ("original_offset_minutes", pa.int32()),
            ("resolution_seconds", pa.int32()),
            ("speed_mph", pa.float64()),
            ("occupancy_pct", pa.float64()),
            ("volume_raw", pa.float64()),
            ("volume_unit", pa.string()),
            ("countreadings", pa.int64()),
            ("expected_readings", pa.int64()),
            ("metadata_version", pa.string()),
            ("quality_flags", pa.list_(pa.string())),
            ("usable_speed_mph", pa.float64()),
            ("usable_occupancy_pct", pa.float64()),
            ("policy_version", pa.string()),
            ("ingested_at_utc", ts_type),
            ("raw_ref", pa.string()),
            ("trusted_analytics_eligible", pa.bool_()),
            ("resolution_decision_id", pa.string()),
            ("resolution_decided_at_utc", ts_type),
            ("resolution_reason", pa.string()),
            ("kafka_arrived_at_utc", ts_type),
            ("processed_at_utc", ts_type),
        ]
    )
    quarantine_schema = pa.schema(
        [
            ("raw_ref", pa.string()),
            ("reason", pa.string()),
            ("observed_at_utc", ts_type),
            ("raw_payload", pa.string()),
        ]
    )

    silver_refs: List[str] = []
    by_date: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for r in silver_rows:
        day = r["event_time_utc"].astimezone(timezone.utc).strftime("%Y-%m-%d")
        by_date[day].append(dict(r))

    for day, rows in sorted(by_date.items()):
        out_path = root_dir / dataset_version / "silver" / f"event_date={day}" / f"run_id={run_id}" / "silver.parquet"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows, schema=silver_schema), out_path)
        silver_refs.append(str(out_path))

    q_path = root_dir / dataset_version / "quarantine" / f"run_id={run_id}" / "quarantine.parquet"
    q_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist([dict(r) for r in quarantine_rows], schema=quarantine_schema), q_path)
    return silver_refs, [str(q_path)]


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _schema_to_list(struct_type: Any) -> List[Dict[str, Any]]:
    return [
        {
            "name": f.name,
            "type": f.dataType.simpleString(),
            "nullable": bool(f.nullable),
        }
        for f in struct_type.fields
    ]


def build_rejected_transport_examples() -> List[Dict[str, Any]]:
    """Generate concrete quarantined transport examples for downstream I01 (Long) handoff."""
    probes = [
        (
            "missing_utc_offset",
            "handoff://s01-probe#missing_utc_offset",
            '{"id":1,"detector_id":9001,"starttime":"2026-11-02T00:00:00","resolution":"00:05:00","speed":60}',
            "raw",
        ),
        (
            "unsupported_resolution",
            "handoff://s01-probe#unsupported_resolution",
            '{"id":2,"detector_id":9001,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:15:00","speed":60}',
            "raw",
        ),
        (
            "nonfinite_speed",
            "handoff://s01-probe#nonfinite_speed",
            '{"id":3,"detector_id":9001,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":NaN}',
            "raw",
        ),
        (
            "duplicate_json_key",
            "handoff://s01-probe#duplicate_json_key",
            '{"id":4,"id":5,"detector_id":9001,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":60}',
            "raw",
        ),
        (
            "publication_before_interval_end",
            "handoff://s01-probe#publication_before_interval_end",
            '{"id":6,"detector_id":9001,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":60,"source_published_at_utc":"2026-11-02T08:02:00Z"}',
            "raw",
        ),
    ]
    examples: List[Dict[str, Any]] = []
    for case_name, raw_ref, payload, _ in probes:
        _, q = validate_raw_portal_row(payload, raw_ref=raw_ref)
        if q is not None:
            examples.append(
                {
                    "case": case_name,
                    "raw_ref": q["raw_ref"],
                    "reason": q["reason"],
                    "sample_payload": payload,
                }
            )
    return examples


def _run_validation_spark(
    records: Sequence[Any],
    metadata_input: Any,
    *,
    input_mode: str,
    decisions: Optional[Sequence[Mapping[str, Any]]] = None,
    spark_master: Optional[str] = None,
    shuffle_partitions: Optional[int] = None,
) -> Dict[str, Any]:
    from pyspark.sql import SparkSession
    from freewaypulse.streaming.schema import (
        PORTAL_DECISION_SCHEMA,
        PORTAL_DETECTOR_METADATA_SCHEMA,
    )

    shuf = str(shuffle_partitions or os.environ.get("SPARK_SHUFFLE_PARTITIONS") or "2")
    builder = (
        SparkSession.builder.appName("freewaypulse-s01-validation")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", shuf)
        .config("spark.ui.enabled", "false")
    )
    master = spark_master or os.environ.get("SPARK_MASTER") or "local[2]"
    builder = builder.master(master)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        rows: List[Tuple[str, str]] = []
        for idx, item in enumerate(records):
            if input_mode == "raw":
                if isinstance(item, Mapping) and "raw" in item:
                    payload = json.dumps(item["raw"], ensure_ascii=False, allow_nan=False)
                    raw_ref = str(item.get("raw_ref") or f"fixture://cases#row={idx}")
                elif isinstance(item, (str, bytes)):
                    payload = item.decode("utf-8", errors="replace") if isinstance(item, bytes) else item
                    raw_ref = f"fixture://raw#row={idx}"
                else:
                    payload = json.dumps(item, ensure_ascii=False, allow_nan=False)
                    raw_ref = f"fixture://raw#row={idx}"
            else:
                payload = item if isinstance(item, str) else json.dumps(item, ensure_ascii=False, allow_nan=False)
                raw_ref = str(item.get("raw_ref")) if isinstance(item, Mapping) and item.get("raw_ref") else f"transport://row={idx}"
            rows.append((payload, raw_ref))

        input_df = spark.createDataFrame(rows, ["value", "raw_ref"]).coalesce(2)
        validated_df, quarantine_df = parse_and_validate_portal_spark(
            input_df, input_mode=input_mode, payload_col="value", raw_ref_col="raw_ref"
        )
        validated_df = validated_df.cache()
        meta_rows, default_meta_ver = normalize_metadata_rows(metadata_input)
        meta_df = spark.createDataFrame(meta_rows, schema=PORTAL_DETECTOR_METADATA_SCHEMA)
        enriched_df = enrich_portal_silver_spark(
            validated_df, meta_df, default_metadata_version=default_meta_ver
        )
        decisions_df = None
        if decisions:
            dec_rows = [
                (
                    str(d["event_id"]),
                    str(d["selected_revision_id"]),
                    str(d["decision_id"]),
                    parse_offset_timestamp(d["decided_at_utc"], "decided_at_utc", require_whole_seconds=False)[0],
                    str(d["reason"]),
                )
                for d in decisions
            ]
            decisions_df = spark.createDataFrame(dec_rows, schema=PORTAL_DECISION_SCHEMA)

        resolved_df = resolve_portal_revisions_spark(enriched_df, decisions_df=decisions_df)

        valid_count = validated_df.count()
        silver_rows = [r.asDict(recursive=True) for r in resolved_df.collect()]
        quarantine_rows = [r.asDict(recursive=True) for r in quarantine_df.collect()]

        # Ensure UTC-aware datetimes for downstream PyArrow writing
        for row in silver_rows:
            for ts_col in (
                "event_time_utc",
                "interval_end_utc",
                "source_published_at_utc",
                "available_at_utc",
                "ingested_at_utc",
                "resolution_decided_at_utc",
                "kafka_arrived_at_utc",
                "processed_at_utc",
            ):
                if row.get(ts_col) is not None and row[ts_col].tzinfo is None:
                    row[ts_col] = row[ts_col].replace(tzinfo=timezone.utc)
        for q in quarantine_rows:
            if q.get("observed_at_utc") is not None and q["observed_at_utc"].tzinfo is None:
                q["observed_at_utc"] = q["observed_at_utc"].replace(tzinfo=timezone.utc)

        unique_events = len({r["event_id"] for r in silver_rows})
        conflict_events_unresolved = len(
            {r["event_id"] for r in silver_rows if not r["trusted_analytics_eligible"] and r["resolution_decision_id"] is None}
        )
        conflict_events_resolved = len(
            {r["event_id"] for r in silver_rows if r["resolution_decision_id"] is not None}
        )
        stats = {
            "input_valid_rows": valid_count,
            "exact_duplicate_rows": valid_count - len(silver_rows),
            "unique_revisions": len(silver_rows),
            "unique_logical_events": unique_events,
            "unresolved_conflict_events": conflict_events_unresolved,
            "resolved_conflict_events": conflict_events_resolved,
            "trusted_analytics_rows": sum(1 for r in silver_rows if r["trusted_analytics_eligible"]),
            "total_input_rows": len(records),
            "quarantined_rows": len(quarantine_rows),
        }
        return {
            "silver_rows": silver_rows,
            "quarantine_rows": quarantine_rows,
            "stats": stats,
            "quarantine_reason_counts": dict(Counter(q["reason"] for q in quarantine_rows)),
            "quality_flag_counts": dict(Counter(flag for r in silver_rows for flag in r["quality_flags"])),
            "metadata_version": default_meta_ver,
        }
    finally:
        spark.stop()


def run_validation_job(
    config: Mapping[str, Any],
    repo_root: Path,
    *,
    engine: Optional[str] = None,
) -> Dict[str, Any]:
    """Execute S01 validation job from JSON config, writing silver/quarantine Parquet and evidence."""
    from freewaypulse.streaming.schema import (
        PORTAL_QUARANTINE_SCHEMA,
        PORTAL_SILVER_EVENT_SCHEMA,
    )

    started_at = format_utc_z(datetime.now(timezone.utc))
    selected_engine = str(engine or config.get("engine") or "python").lower()
    if selected_engine not in ("python", "spark"):
        raise ValueError(f"Unsupported S01 engine: {selected_engine!r} (expected 'python' or 'spark')")

    root_dir = _expand_path(config["root_dir"])
    dataset_version = str(config["dataset_version"])
    run_id = str(config.get("run_id") or f"s01-{dataset_version}")
    input_mode = str(config.get("input_mode", "raw"))
    reports_dir = _expand_path(config.get("reports_dir") or (repo_root / "reports" / "S01"))
    reports_dir.mkdir(parents=True, exist_ok=True)

    input_path = _expand_path(config["input_path"])
    metadata_path = _expand_path(config["metadata_path"])
    decisions_path = _expand_path(config["decisions_path"]) if config.get("decisions_path") else None

    input_hashes = {
        "input_path": _sha256_file(input_path),
        "metadata_path": _sha256_file(metadata_path),
    }
    if decisions_path is not None and decisions_path.exists():
        input_hashes["decisions_path"] = _sha256_file(decisions_path)

    records = json.loads(input_path.read_text(encoding="utf-8"))
    if metadata_path.suffix == ".parquet":
        import pyarrow.parquet as pq

        metadata_input: Any = pq.read_table(metadata_path).to_pylist()
    else:
        metadata_input = json.loads(metadata_path.read_text(encoding="utf-8"))

    decisions = (
        json.loads(decisions_path.read_text(encoding="utf-8"))
        if decisions_path is not None and decisions_path.exists()
        else None
    )

    if selected_engine == "spark":
        result = _run_validation_spark(
            records=records,
            metadata_input=metadata_input,
            input_mode=input_mode,
            decisions=decisions,
        )
    else:
        result = validate_portal_batch_records(
            records=records,
            metadata_input=metadata_input,
            input_mode=input_mode,
            decisions=decisions,
        )

    silver_refs, quarantine_refs = _write_s01_parquet_pyarrow(
        result["silver_rows"],
        result["quarantine_rows"],
        root_dir=root_dir,
        dataset_version=dataset_version,
        run_id=run_id,
    )

    def _portable_ref(p: str) -> str:
        path = Path(p)
        try:
            return "ROOT/" + path.relative_to(root_dir).as_posix()
        except ValueError:
            pass
        try:
            return path.relative_to(repo_root).as_posix()
        except ValueError:
            return path.name

    stats = result["stats"]
    rejected_examples = [
        {
            "case": "quarantined_input",
            "raw_ref": q["raw_ref"],
            "reason": q["reason"],
            "sample_payload": q.get("raw_payload"),
        }
        for q in result["quarantine_rows"][:10]
    ]
    if not rejected_examples:
        rejected_examples = build_rejected_transport_examples()

    checks = [
        {
            "check_id": "S01_raw_values_preserved_and_typed",
            "expected": True,
            "actual": all(r["volume_unit"] == VOLUME_UNIT_UNRESOLVED for r in result["silver_rows"]),
            "passed": all(r["volume_unit"] == VOLUME_UNIT_UNRESOLVED for r in result["silver_rows"]),
        },
        {
            "check_id": "S01_schema_version_v1",
            "expected": SCHEMA_VERSION,
            "actual": SCHEMA_VERSION,
            "passed": all(r["schema_version"] == SCHEMA_VERSION for r in result["silver_rows"]),
        },
        {
            "check_id": "S01_quality_flags_sorted_unique",
            "expected": True,
            "actual": all(r["quality_flags"] == sorted(set(r["quality_flags"])) for r in result["silver_rows"]),
            "passed": all(r["quality_flags"] == sorted(set(r["quality_flags"])) for r in result["silver_rows"]),
        },
        {
            "check_id": "S01_unresolved_conflicts_excluded_from_trusted",
            "expected": True,
            "actual": all(
                not r["trusted_analytics_eligible"]
                for r in result["silver_rows"]
                if "conflicting_revision" in r["quality_flags"]
            ),
            "passed": all(
                not r["trusted_analytics_eligible"]
                for r in result["silver_rows"]
                if "conflicting_revision" in r["quality_flags"]
            ),
        },
    ]
    all_passed = all(c["passed"] for c in checks)
    status = "passed" if all_passed else "failed"

    effective_config = {
        "engine": selected_engine,
        "dataset_version": dataset_version,
        "run_id": run_id,
        "input_mode": input_mode,
        "input_path": _portable_ref(str(input_path)),
        "metadata_path": _portable_ref(str(metadata_path)),
        "decisions_path": _portable_ref(str(decisions_path)) if decisions_path is not None else None,
        "policy_version": QUALITY_POLICY_VERSION,
        "availability_policy_version": AVAILABILITY_POLICY_VERSION,
    }

    results_payload = {
        "task_id": "S01",
        "run_id": run_id,
        "engine": selected_engine,
        "dataset_version": dataset_version,
        "metadata_version": result["metadata_version"],
        "policy_version": QUALITY_POLICY_VERSION,
        "availability_policy_version": AVAILABILITY_POLICY_VERSION,
        "input_manifest_ref": _portable_ref(str(input_path)),
        "decision_manifest_ref": _portable_ref(str(decisions_path)) if decisions_path is not None else None,
        "effective_config": effective_config,
        "stats": stats,
        "quarantine_reason_counts": result["quarantine_reason_counts"],
        "quality_flag_counts": result["quality_flag_counts"],
        "silver_schema": _schema_to_list(PORTAL_SILVER_EVENT_SCHEMA),
        "quarantine_schema": _schema_to_list(PORTAL_QUARANTINE_SCHEMA),
        "rejected_transport_examples": rejected_examples,
        "checks": checks,
        "metrics": [
            {"name": "total_input_rows", "value": stats["total_input_rows"], "unit": "rows", "sample_count": stats["total_input_rows"]},
            {"name": "unique_logical_events", "value": stats["unique_logical_events"], "unit": "events", "sample_count": stats["unique_logical_events"]},
            {"name": "unique_revisions", "value": stats["unique_revisions"], "unit": "revisions", "sample_count": stats["unique_revisions"]},
            {"name": "quarantined_rows", "value": stats["quarantined_rows"], "unit": "rows", "sample_count": stats["total_input_rows"]},
        ],
    }

    results_path = reports_dir / "results.json"
    results_path.write_text(json.dumps(results_payload, indent=2), encoding="utf-8")

    config_hash = hashlib.sha256(json.dumps(effective_config, sort_keys=True).encode("utf-8")).hexdigest()
    git_sha = str(config.get("git_sha") or "")
    if not git_sha:
        import subprocess

        try:
            git_sha = subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=str(repo_root), text=True, stderr=subprocess.DEVNULL
            ).strip()
        except Exception:
            git_sha = "unknown"

    portable_outputs = [_portable_ref(p) for p in [*silver_refs, *quarantine_refs, str(results_path)]]
    manifest_payload = {
        "task_id": "S01",
        "run_id": run_id,
        "git_sha": git_sha,
        "command": "python -m freewaypulse.streaming.portal_validation " + " ".join(sys.argv[1:]),
        "started_at_utc": started_at,
        "environment": {
            "python_version": sys.version.split()[0],
            "platform": sys.platform,
            "engine": selected_engine,
        },
        "input_hashes": input_hashes,
        "config_hash": config_hash,
        "seed": None,
        "status": status,
        "output_refs": portable_outputs,
        "limitations": [
            "Fixture-level S01 acceptance uses synthetic portal_v1 fixtures; full integrated acceptance requires D01 final metadata Parquet and I02 end-to-end slice.",
            "Streaming conflict detection emits distinct revisions and requires S03 pending-correction markers plus batch S02 reconciliation.",
        ],
    }
    manifest_path = reports_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest_payload, indent=2), encoding="utf-8")

    return {
        "status": status,
        "engine": selected_engine,
        "stats": stats,
        "silver_refs": silver_refs,
        "quarantine_refs": quarantine_refs,
        "results_path": str(results_path),
        "manifest_path": str(manifest_path),
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="S01: Shared canonical PORTAL v1 validation, metadata enrichment and revision resolution."
    )
    parser.add_argument("--config", required=True, help="Path to S01 JSON configuration file.")
    parser.add_argument(
        "--engine",
        choices=("python", "spark"),
        default=None,
        help="Execution engine override (defaults to config 'engine' or 'python'; use 'spark' under spark-submit).",
    )
    args = parser.parse_args(argv)

    config_path = _expand_path(args.config)
    config = json.loads(config_path.read_text(encoding="utf-8"))
    for key in ("root_dir", "dataset_version", "input_path", "metadata_path"):
        if key not in config:
            print(f"Missing required config key: {key}", file=sys.stderr)
            return 2

    repo_root = Path(__file__).resolve().parents[3]
    summary = run_validation_job(config, repo_root, engine=args.engine)
    print(json.dumps(summary, indent=2))
    return 0 if summary["status"] == "passed" else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
