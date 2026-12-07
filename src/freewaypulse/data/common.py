"""Shared deterministic hashing, HTTP fetching, atomic IO, and evidence manifest helpers."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import platform
import subprocess
import sys
import time
from typing import Any
import urllib.error
import urllib.request


def canonical_portal_json_v1(raw: str | dict[str, Any] | list[Any]) -> bytes:
    """Serialize JSON according to F01 portal-json-v1 deterministic rules."""
    if not isinstance(raw, str):
        raw = json.dumps(raw, ensure_ascii=False, allow_nan=False)

    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in items:
            if key in result:
                raise ValueError(f"duplicate key: {key}")
            result[key] = value
        return result

    def invalid(value: str) -> Any:
        raise ValueError(f"invalid JSON constant: {value}")

    def encode(value: Any) -> str:
        if isinstance(value, Decimal):
            if not value:
                return "0"
            text = format(value, "f")
            return text.rstrip("0").rstrip(".") if "." in text else text
        if isinstance(value, dict):
            return "{" + ",".join(
                encode(k) + ":" + encode(value[k]) for k in sorted(value)
            ) + "}"
        if isinstance(value, list):
            return "[" + ",".join(encode(v) for v in value) + "]"
        text = json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        text.encode("utf-8")
        return text

    parsed = json.loads(
        raw,
        parse_int=Decimal,
        parse_float=Decimal,
        parse_constant=invalid,
        object_pairs_hook=pairs,
    )
    return encode(parsed).encode("utf-8")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_portal_json_v1(obj: str | dict[str, Any] | list[Any]) -> str:
    return sha256_bytes(canonical_portal_json_v1(obj))


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def format_utc_iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.replace(microsecond=0).isoformat().replace("+00:00", "Z")


def parse_utc_timestamp(value: str | datetime | None) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    if len(text) == 10 and text[4] == "-" and text[7] == "-":
        return datetime.fromisoformat(text + "T00:00:00+00:00").astimezone(timezone.utc)
    if " " in text and "T" not in text:
        text = text.replace(" ", "T", 1)
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".partial")
    tmp.write_bytes(data)
    tmp.replace(path)


def atomic_write_json(path: Path, payload: Any) -> str:
    raw = (json.dumps(payload, indent=2, ensure_ascii=False, sort_keys=False) + "\n").encode("utf-8")
    atomic_write_bytes(path, raw)
    return sha256_bytes(raw)


def get_git_sha(repo_root: Path) -> str:
    try:
        out = subprocess.check_output(
            ["git", "-C", str(repo_root), "rev-parse", "HEAD"],
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
        return out or "unknown"
    except Exception:
        return "unknown"


def runtime_environment() -> dict[str, Any]:
    return {
        "python_version": sys.version.split()[0],
        "platform": platform.platform(),
    }


def http_get_with_retry(
    url: str,
    *,
    timeout_seconds: float = 30.0,
    max_retries: int = 3,
    backoff_seconds: tuple[float, ...] = (2.0, 4.0, 8.0),
    user_agent: str = "FreewayPulse-D01/1.0 (+https://github.com/no1ceboy/BigData_20261)",
) -> dict[str, Any]:
    """Bounded sequential GET with exponential backoff and Retry-After handling."""
    req = urllib.request.Request(url, headers={"User-Agent": user_agent})
    last_error: str | None = None
    attempts = 0
    for attempt in range(max_retries + 1):
        attempts = attempt + 1
        t0 = time.monotonic()
        try:
            with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
                body = resp.read()
                elapsed = round(time.monotonic() - t0, 3)
                status = getattr(resp, "status", 200)
                return {
                    "url": url,
                    "status": int(status),
                    "bytes": len(body),
                    "sha256": sha256_bytes(body),
                    "retrieved_at_utc": format_utc_iso(utc_now()),
                    "elapsed_seconds": elapsed,
                    "retries": attempt,
                    "body": body,
                }
        except urllib.error.HTTPError as exc:
            last_error = f"HTTP {exc.code}: {exc.reason}"
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            if attempt >= max_retries or exc.code not in (429, 500, 502, 503, 504):
                raise RuntimeError(f"GET failed for {url} after {attempts} attempt(s): {last_error}") from exc
            delay = backoff_seconds[min(attempt, len(backoff_seconds) - 1)]
            if retry_after:
                try:
                    delay = max(delay, float(retry_after))
                except ValueError:
                    pass
            time.sleep(delay)
        except Exception as exc:
            last_error = str(exc)
            if attempt >= max_retries:
                raise RuntimeError(f"GET failed for {url} after {attempts} attempt(s): {last_error}") from exc
            delay = backoff_seconds[min(attempt, len(backoff_seconds) - 1)]
            time.sleep(delay)
    raise RuntimeError(f"GET failed for {url}: {last_error}")


def build_evidence_manifest(
    *,
    task_id: str,
    run_id: str,
    repo_root: Path,
    command: str,
    started_at_utc: str,
    input_hashes: dict[str, str],
    config: dict[str, Any],
    status: str,
    output_refs: list[str],
    limitations: list[str],
    seed: int | None = None,
) -> dict[str, Any]:
    return {
        "task_id": task_id,
        "run_id": run_id,
        "git_sha": get_git_sha(repo_root),
        "command": command,
        "started_at_utc": started_at_utc,
        "completed_at_utc": format_utc_iso(utc_now()),
        "environment": runtime_environment(),
        "input_hashes": input_hashes,
        "config_hash": sha256_portal_json_v1(config),
        "seed": seed,
        "status": status,
        "output_refs": output_refs,
        "limitations": limitations,
    }
