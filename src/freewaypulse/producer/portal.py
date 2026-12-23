"""PORTAL JSON replay producer for FreewayPulse (Task I01).

Streams bounded chunks from raw or compressed PORTAL JSON/NDJSON inputs,
derives deterministic UTC event and revision identities under ``portal-json-v1``,
routes malformed rows to quarantine, and publishes canonical transport events
to Kafka keyed by ``detector_key``.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import gzip
import hashlib
import io
import json
import math
from pathlib import Path
import time
import tracemalloc
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Tuple

try:
    from confluent_kafka import Producer as _KafkaProducer
except ImportError:  # pragma: no cover - optional in offline unit environments
    _KafkaProducer = None

from freewaypulse.config import ROOT

DEFAULT_EVENTS_TOPIC = "freewaypulse.portal.events.v1"
DEFAULT_QUARANTINE_TOPIC = "freewaypulse.portal.quarantine.v1"
AVAILABILITY_POLICY_VERSION = "availability-v1"
RESOLUTION_SECONDS = 300
SOURCE_NAME = "portal"


class CanonicalizationError(ValueError):
    """Raised when a raw JSON payload violates portal-json-v1 rules."""


def _reject_duplicate_keys(pairs: List[Tuple[str, Any]]) -> Dict[str, Any]:
    result: Dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise CanonicalizationError(f"duplicate object key: {key}")
        result[key] = value
    return result


def _reject_nonfinite(token: str) -> Any:
    raise CanonicalizationError(f"non-finite JSON constant: {token}")


def _encode_canonical_value(value: Any) -> str:
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise CanonicalizationError("non-finite decimal value")
        if value == 0:
            return "0"
        text = format(value, "f")
        return text.rstrip("0").rstrip(".") if "." in text else text
    if isinstance(value, bool) or value is None:
        return "true" if value is True else ("false" if value is False else "null")
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise CanonicalizationError("non-finite float value")
        return _encode_canonical_value(Decimal(str(value)))
    if isinstance(value, dict):
        items = [
            f"{_encode_canonical_value(str(k))}:{_encode_canonical_value(value[k])}"
            for k in sorted(value)
        ]
        return "{" + ",".join(items) + "}"
    if isinstance(value, list):
        return "[" + ",".join(_encode_canonical_value(item) for item in value) + "]"
    if isinstance(value, str):
        text = json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        try:
            text.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise CanonicalizationError("unpaired Unicode surrogate") from exc
        return text
    raise CanonicalizationError(f"unsupported JSON type: {type(value).__name__}")


def canonicalize_portal_json(raw_json: str | bytes) -> Tuple[bytes, str, Dict[str, Any]]:
    """Canonicalize raw JSON under ``portal-json-v1`` and return (bytes, sha256, parsed)."""
    if isinstance(raw_json, bytes):
        try:
            raw_text = raw_json.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise CanonicalizationError("invalid UTF-8 bytes") from exc
    else:
        raw_text = raw_json

    try:
        parsed = json.loads(
            raw_text,
            parse_int=Decimal,
            parse_float=Decimal,
            parse_constant=_reject_nonfinite,
            object_pairs_hook=_reject_duplicate_keys,
        )
    except CanonicalizationError:
        raise
    except Exception as exc:
        raise CanonicalizationError(f"malformed JSON: {exc}") from exc

    if not isinstance(parsed, dict):
        raise CanonicalizationError("PORTAL row must be a JSON object")

    canonical_str = _encode_canonical_value(parsed)
    canonical_bytes = canonical_str.encode("utf-8")
    digest = hashlib.sha256(canonical_bytes).hexdigest()
    return canonical_bytes, digest, parsed


def _format_utc_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_starttime(value: Any) -> Tuple[datetime, int, str]:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("missing or non-string starttime")
    raw_str = value.strip()
    try:
        dt = datetime.fromisoformat(raw_str)
    except ValueError as exc:
        raise ValueError(f"malformed starttime: {raw_str}") from exc
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"starttime missing numeric UTC offset: {raw_str}")
    offset_minutes = int(dt.utcoffset().total_seconds() // 60)
    return dt.astimezone(timezone.utc), offset_minutes, raw_str


def _parse_resolution(value: Any) -> int:
    if isinstance(value, Decimal):
        if value == Decimal(300):
            return 300
        raise ValueError(f"unsupported resolution: {value}")
    if isinstance(value, int) and not isinstance(value, bool):
        if value == 300:
            return 300
        raise ValueError(f"unsupported resolution: {value}")
    if isinstance(value, str) and value.strip() == "00:05:00":
        return 300
    raise ValueError(f"unsupported resolution: {value!r}")


def _to_finite_float(value: Any, field: str) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError(f"boolean not allowed for numeric field {field}")
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"non-finite decimal for {field}")
        return float(value)
    if isinstance(value, (int, float)):
        num = float(value)
        if not math.isfinite(num):
            raise ValueError(f"non-finite float for {field}")
        return num
    raise ValueError(f"invalid numeric value for {field}: {value!r}")


def _to_optional_int(value: Any, field: str) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError(f"boolean not allowed for integer field {field}")
    if isinstance(value, Decimal):
        if not value.is_finite() or value != int(value):
            raise ValueError(f"non-integer value for {field}: {value}")
        return int(value)
    if isinstance(value, int):
        return value
    raise ValueError(f"invalid integer value for {field}: {value!r}")


def build_canonical_transport_event(
    raw_row_json: str | bytes,
    raw_ref: str,
    ingested_at_utc: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Convert one raw PORTAL JSON row into a canonical transport event (I01 scope only)."""
    _, payload_sha256, parsed = canonicalize_portal_json(raw_row_json)

    detector_id = _to_optional_int(parsed.get("detector_id"), "detector_id")
    if detector_id is None or detector_id <= 0:
        raise ValueError("missing or non-positive detector_id")

    event_time_dt, offset_minutes, original_starttime = _parse_starttime(parsed.get("starttime"))
    resolution_seconds = _parse_resolution(parsed.get("resolution"))
    interval_end_dt = event_time_dt + timedelta(seconds=resolution_seconds)

    source_published_at: Optional[str] = None
    availability_basis = "assumed_end_plus_5min"
    available_dt = interval_end_dt + timedelta(minutes=5)
    raw_pub = parsed.get("source_published_at_utc")
    if isinstance(raw_pub, str) and raw_pub.strip():
        pub_dt, _, _ = _parse_starttime(raw_pub)
        if pub_dt >= interval_end_dt:
            source_published_at = _format_utc_z(pub_dt)
            available_dt = pub_dt
            availability_basis = "verified_publication"

    event_time_str = _format_utc_z(event_time_dt)
    detector_key = f"portal:detector:{detector_id}"
    event_id = f"{detector_key}|{event_time_str}|{resolution_seconds}"
    revision_id = f"{event_id}|{payload_sha256}"

    raw_id = parsed.get("id")
    source_record_id = None if raw_id is None else str(raw_id)
    ingested_dt = ingested_at_utc or datetime.now(timezone.utc)

    return {
        "schema_version": 1,
        "event_id": event_id,
        "revision_id": revision_id,
        "payload_sha256": payload_sha256,
        "source": SOURCE_NAME,
        "source_record_id": source_record_id,
        "detector_key": detector_key,
        "event_time_utc": event_time_str,
        "interval_end_utc": _format_utc_z(interval_end_dt),
        "source_published_at_utc": source_published_at,
        "available_at_utc": _format_utc_z(available_dt),
        "availability_basis": availability_basis,
        "availability_policy_version": AVAILABILITY_POLICY_VERSION,
        "original_starttime": original_starttime,
        "original_offset_minutes": offset_minutes,
        "resolution_seconds": resolution_seconds,
        "speed_mph": _to_finite_float(parsed.get("speed"), "speed"),
        "occupancy_pct": _to_finite_float(parsed.get("occupancy"), "occupancy"),
        "volume_raw": _to_finite_float(parsed.get("volume"), "volume"),
        "volume_unit": "unresolved",
        "countreadings": _to_optional_int(parsed.get("countreadings"), "countreadings"),
        "ingested_at_utc": _format_utc_z(ingested_dt),
        "raw_ref": raw_ref,
    }


def _open_text_stream(path: Path) -> io.TextIOBase:
    if path.suffix.lower() == ".gz":
        return io.TextIOWrapper(gzip.open(path, "rb"), encoding="utf-8")
    return path.open("r", encoding="utf-8")


def compute_file_sha256(path: Path, chunk_bytes: int = 65536) -> Tuple[str, int]:
    """Compute SHA-256 and byte size of the raw input file without loading it into memory."""
    h = hashlib.sha256()
    total = 0
    with path.open("rb") as fh:
        while True:
            block = fh.read(chunk_bytes)
            if not block:
                break
            h.update(block)
            total += len(block)
    return h.hexdigest(), total


def _extract_raw_object_slices_from_array_stream(
    stream: io.TextIOBase,
    read_chunk_chars: int = 65536,
) -> Iterator[Tuple[int, str]]:
    """Incrementally yield ``(row_index, raw_json_text)`` from a JSON array or envelope."""
    buf = ""
    pos = 0
    eof = False

    def refill(keep_from: int | None = None) -> bool:
        nonlocal buf, pos, eof
        trim = pos if keep_from is None else keep_from
        if trim > 0:
            buf = buf[trim:]
            pos -= trim
        chunk = stream.read(read_chunk_chars)
        if not chunk:
            eof = True
            return False
        buf += chunk
        return True

    def skip_ws() -> None:
        nonlocal pos
        while True:
            while pos < len(buf) and buf[pos].isspace():
                pos += 1
            if pos < len(buf) or eof:
                return
            refill()

    skip_ws()
    if pos >= len(buf):
        return

    # Support top-level array [...] or envelope {"data": [...]} / {"rows": [...]} / {"results": [...]}
    if buf[pos] == "{":
        # Advance to the first '[' after a known envelope key.
        found_array = False
        while not found_array:
            bracket_idx = buf.find("[", pos)
            if bracket_idx != -1:
                pos = bracket_idx
                found_array = True
                break
            if eof:
                raise CanonicalizationError("JSON object envelope does not contain a row array")
            refill()

    if buf[pos] != "[":
        raise CanonicalizationError("expected JSON array or envelope containing row array")
    pos += 1

    row_index = 0
    while True:
        skip_ws()
        if pos >= len(buf):
            raise CanonicalizationError("unexpected EOF inside JSON array")
        if buf[pos] == "]":
            return
        if buf[pos] == ",":
            pos += 1
            continue

        # Capture exact raw JSON slice for one object {...} without losing numeric formatting.
        start_pos = pos
        depth = 0
        in_string = False
        escaped = False
        while True:
            while pos < len(buf):
                ch = buf[pos]
                if in_string:
                    if escaped:
                        escaped = False
                    elif ch == "\\":
                        escaped = True
                    elif ch == '"':
                        in_string = False
                else:
                    if ch == '"':
                        in_string = True
                    elif ch == "{":
                        depth += 1
                    elif ch == "}":
                        depth -= 1
                        if depth == 0:
                            pos += 1
                            raw_slice = buf[start_pos:pos]
                            yield row_index, raw_slice
                            row_index += 1
                            break
                    elif depth == 0 and not ch.isspace():
                        # Non-object element inside array; scan until ',' or ']'
                        while pos < len(buf) and buf[pos] not in ",]":
                            pos += 1
                        yield row_index, buf[start_pos:pos].strip()
                        row_index += 1
                        break
                pos += 1
            else:
                if eof:
                    raise CanonicalizationError("unterminated JSON element in array")
                refill(start_pos)
                start_pos = 0
                continue
            break


def iter_portal_raw_rows(
    path: Path,
    read_chunk_chars: int = 65536,
) -> Iterator[Tuple[int, str]]:
    """Stream ``(row_index, raw_json_text)`` from ``.json[.gz]`` or ``.jsonl/.ndjson[.gz]``."""
    lower = path.name.lower()
    is_ndjson = any(lower.endswith(ext) for ext in (".jsonl", ".ndjson", ".jsonl.gz", ".ndjson.gz"))
    with _open_text_stream(path) as stream:
        if is_ndjson:
            for idx, line in enumerate(stream):
                stripped = line.strip()
                if stripped:
                    yield idx, stripped
        else:
            yield from _extract_raw_object_slices_from_array_stream(stream, read_chunk_chars=read_chunk_chars)


class PortalReplayProducer:
    """Bounded-memory Kafka producer for PORTAL canonical events and quarantine."""

    def __init__(
        self,
        bootstrap_servers: str,
        events_topic: str = DEFAULT_EVENTS_TOPIC,
        quarantine_topic: str = DEFAULT_QUARANTINE_TOPIC,
        producer_factory: Optional[Callable[[Dict[str, Any]], Any]] = None,
        max_retries: int = 3,
        delivery_timeout_ms: int = 30000,
    ):
        self.events_topic = events_topic
        self.quarantine_topic = quarantine_topic
        self.max_retries = max_retries
        if producer_factory is not None:
            factory = producer_factory
        elif _KafkaProducer is not None:
            factory = _KafkaProducer
        else:  # pragma: no cover - requires confluent_kafka in runtime image
            raise RuntimeError("confluent_kafka is not installed and no producer_factory was provided")

        self.producer = factory({
            "bootstrap.servers": bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
            "retries": max_retries,
            "delivery.timeout.ms": delivery_timeout_ms,
            "queue.buffering.max.messages": 100000,
            "queue.buffering.max.ms": 20,
        })
        self.attempted = 0
        self.delivered = 0
        self.failed = 0
        self.quarantined = 0
        self.bytes_sent = 0

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            self.failed += 1
        else:
            self.delivered += 1

    def _produce_with_backpressure(self, topic: str, key: bytes, value: bytes) -> None:
        self.attempted += 1
        self.bytes_sent += len(value)
        retries = 0
        while True:
            try:
                self.producer.produce(
                    topic=topic,
                    key=key,
                    value=value,
                    on_delivery=self._on_delivery,
                )
                break
            except BufferError:
                retries += 1
                if retries > max(self.max_retries, 10):
                    self.failed += 1
                    raise
                self.producer.poll(0.1)

    def replay_file(
        self,
        input_path: Path,
        source_uri: Optional[str] = None,
        rate: float = 0.0,
        limit: int = 0,
        chunk_size: int = 500,
        read_chunk_chars: int = 65536,
    ) -> Dict[str, Any]:
        """Stream ``input_path`` in bounded chunks and return delivery audit metrics."""
        if rate < 0 or limit < 0 or chunk_size <= 0:
            raise ValueError("rate >= 0, limit >= 0, and chunk_size > 0 are required")

        self.attempted = self.delivered = self.failed = self.quarantined = self.bytes_sent = 0
        raw_sha256, raw_bytes = compute_file_sha256(input_path)
        uri = source_uri or str(input_path)

        seen_revisions: set[str] = set()
        event_revisions: Dict[str, set[str]] = {}
        duplicate_revisions = 0
        conflicting_events: set[str] = set()
        sample_event_ids: List[str] = []
        sample_revision_ids: List[str] = []
        processed_rows = 0

        tracemalloc.start()
        start = time.monotonic()
        try:
            for row_idx, raw_slice in iter_portal_raw_rows(input_path, read_chunk_chars=read_chunk_chars):
                if limit and processed_rows >= limit:
                    break
                processed_rows += 1
                raw_ref = f"{uri}#row={row_idx}"
                now_utc = datetime.now(timezone.utc)
                try:
                    event = build_canonical_transport_event(raw_slice, raw_ref=raw_ref, ingested_at_utc=now_utc)
                    payload = json.dumps(event, ensure_ascii=False, allow_nan=False).encode("utf-8")
                    key = event["detector_key"].encode("utf-8")
                    self._produce_with_backpressure(self.events_topic, key, payload)

                    ev_id = event["event_id"]
                    rev_id = event["revision_id"]
                    if rev_id in seen_revisions:
                        duplicate_revisions += 1
                    else:
                        seen_revisions.add(rev_id)
                    revs = event_revisions.setdefault(ev_id, set())
                    revs.add(rev_id)
                    if len(revs) > 1:
                        conflicting_events.add(ev_id)
                    if len(sample_event_ids) < 20:
                        sample_event_ids.append(ev_id)
                        sample_revision_ids.append(rev_id)
                except Exception as exc:
                    self.quarantined += 1
                    q_payload = json.dumps(
                        {
                            "raw_ref": raw_ref,
                            "reason": str(exc),
                            "ingested_at_utc": _format_utc_z(now_utc),
                        },
                        ensure_ascii=False,
                        allow_nan=False,
                    ).encode("utf-8")
                    self._produce_with_backpressure(self.quarantine_topic, raw_ref.encode("utf-8"), q_payload)

                if processed_rows % chunk_size == 0:
                    self.producer.poll(0)
                if rate > 0:
                    delay = start + processed_rows / float(rate) - time.monotonic()
                    if delay > 0:
                        time.sleep(delay)

            unflushed = self.producer.flush(timeout=30)
            self.failed += unflushed
            elapsed = max(time.monotonic() - start, 0.001)
            _, peak_memory_bytes = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()

        return {
            "source_uri": uri,
            "raw_sha256": raw_sha256,
            "raw_bytes": raw_bytes,
            "events_topic": self.events_topic,
            "quarantine_topic": self.quarantine_topic,
            "processed_rows": processed_rows,
            "attempted": self.attempted,
            "delivered": self.delivered,
            "failed": self.failed,
            "quarantined": self.quarantined,
            "duplicate_revisions": duplicate_revisions,
            "conflicting_event_count": len(conflicting_events),
            "conflicting_event_ids": sorted(conflicting_events),
            "bytes_sent": self.bytes_sent,
            "elapsed_seconds": round(elapsed, 4),
            "peak_memory_bytes": peak_memory_bytes,
            "sample_event_ids": sample_event_ids,
            "sample_revision_ids": sample_revision_ids,
        }


def _resolve_path(path_value: str) -> Path:
    path = Path(path_value)
    return path if path.is_absolute() else (ROOT / path).resolve()


def load_config(config_path: Path) -> Dict[str, Any]:
    raw = json.loads(config_path.read_text(encoding="utf-8-sig"))
    if not isinstance(raw, dict):
        raise ValueError("Config must be a JSON object")
    required = ["input_path", "bootstrap_servers"]
    missing = [k for k in required if not raw.get(k)]
    if missing:
        raise ValueError(f"Missing required config fields: {', '.join(missing)}")
    return {
        "input_path": str(_resolve_path(raw["input_path"])),
        "source_uri": raw.get("source_uri") or raw["input_path"],
        "bootstrap_servers": str(raw["bootstrap_servers"]),
        "events_topic": str(raw.get("events_topic", DEFAULT_EVENTS_TOPIC)),
        "quarantine_topic": str(raw.get("quarantine_topic", DEFAULT_QUARANTINE_TOPIC)),
        "rate": float(raw.get("rate", 0.0)),
        "limit": int(raw.get("limit", 0)),
        "chunk_size": int(raw.get("chunk_size", 500)),
        "delivery_timeout_ms": int(raw.get("delivery_timeout_ms", 30000)),
        "report_dir": str(_resolve_path(raw.get("report_dir", "reports/I01"))),
    }


def write_i01_report(report_dir: Path, audit: Dict[str, Any], config: Dict[str, Any]) -> None:
    report_dir.mkdir(parents=True, exist_ok=True)
    manifest = {
        "task_id": "I01",
        "run_id": f"i01-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}",
        "started_at_utc": _format_utc_z(datetime.now(timezone.utc)),
        "input_hashes": {"raw": audit["raw_sha256"]},
        "config": {k: v for k, v in config.items() if "password" not in k.lower() and "secret" not in k.lower()},
        "status": "complete" if audit["failed"] == 0 else "failed",
        "output_refs": [str(report_dir / "results.json")],
        "limitations": ["Delivery audit reflects producer acknowledgements, not downstream sink writes."],
    }
    (report_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    (report_dir / "results.json").write_text(json.dumps(audit, indent=2), encoding="utf-8")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="I01 PORTAL Replay Producer for FreewayPulse")
    parser.add_argument("--config", type=Path, required=True, help="Path to replay JSON configuration")
    args = parser.parse_args(argv)
    cfg = load_config(args.config)
    input_path = Path(cfg["input_path"])
    if not input_path.is_file():
        raise FileNotFoundError(f"PORTAL input file not found: {input_path}")
    producer = PortalReplayProducer(
        bootstrap_servers=cfg["bootstrap_servers"],
        events_topic=cfg["events_topic"],
        quarantine_topic=cfg["quarantine_topic"],
        delivery_timeout_ms=cfg["delivery_timeout_ms"],
    )
    audit = producer.replay_file(
        input_path=input_path,
        source_uri=cfg["source_uri"],
        rate=cfg["rate"],
        limit=cfg["limit"],
        chunk_size=cfg["chunk_size"],
    )
    write_i01_report(Path(cfg["report_dir"]), audit, cfg)
    print(json.dumps(audit))
    return 0 if audit["failed"] == 0 else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
