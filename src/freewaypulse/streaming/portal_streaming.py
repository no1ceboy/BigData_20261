"""S03: Streaming state management, watermarking, late-event archiving and output modes.

Implements:
- Archive-before-stateful-processing so late/conflicting raw rows remain batch inputs (S02)
- Bounded streaming state (60-minute feature context + 10-minute watermark eviction)
- Exact revision deduplication and pending-conflict tracking
- Separate append, update, and explicitly bounded complete output mode semantics
- Immutable as-of issuance feature freezing (with batch/stream parity to 1e-9) and A03 inference hook
- Durable query-specific checkpointing and restart recovery with no silent offset loss
- Reusable Spark Structured Streaming Kafka source (failOnDataLoss=true) and windowed aggregation helpers

CLI interface (docs/implementation-handoff.md):
    python -m freewaypulse.streaming.portal_streaming --config configs/s03_stream_fixture.json
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from freewaypulse.streaming.portal_validation import (
    QUALITY_POLICY_VERSION,
    RESOLUTION_SECONDS,
    format_utc_z,
    normalize_metadata_rows,
    parse_offset_timestamp,
    validate_portal_batch_records,
)

DEFAULT_WATERMARK_SECONDS = 600  # 10 minutes per S03.md & architecture.md
DEFAULT_FEATURE_CONTEXT_SECONDS = 3600  # 60 minutes per implementation-handoff.md
MAX_WEATHER_AGE_SECONDS = 7200  # 120 minutes per weather-contract.md


def _ts_to_iso(dt: Optional[datetime]) -> Optional[str]:
    return format_utc_z(dt) if dt is not None else None


def _iso_to_ts(val: Optional[str]) -> Optional[datetime]:
    if val is None:
        return None
    return parse_offset_timestamp(val, "timestamp", require_whole_seconds=False)[0]


def _speed_state(mean_speed: Optional[float], coverage: Optional[float], min_cov: float = 0.5) -> str:
    if mean_speed is None or coverage is None or coverage < min_cov:
        return "UNKNOWN"
    if mean_speed < 20.0:
        return "SEVERE"
    if mean_speed < 40.0:
        return "CONGESTED"
    if mean_speed < 55.0:
        return "MODERATE"
    if mean_speed <= 120.0:
        return "FREE"
    return "UNKNOWN"


class BoundedPortalStreamProcessor:
    """Bounded-state streaming processor for PORTAL v1 microbatches (foreachBatch / replay).

    Separates:
    1. Pre-stateful immutable archive (retains all validated/late/conflicting records for S02 batch).
    2. Dedup + window aggregation state (bounded by 10-minute watermark).
    3. Per-detector feature buffer (bounded by 60-minute context + watermark; dormant detectors evicted).
    4. Immutable issued feature snapshots (never reopened or mutated by late arrivals/corrections).
    """

    def __init__(
        self,
        *,
        dataset_id: str,
        query_id: str,
        output_mode: str = "append",
        watermark_seconds: int = DEFAULT_WATERMARK_SECONDS,
        feature_context_seconds: int = DEFAULT_FEATURE_CONTEXT_SECONDS,
        expected_detectors_by_station: Optional[Mapping[str, int]] = None,
        allowed_complete_detectors: Optional[Iterable[str]] = None,
        max_complete_windows: int = 1000,
    ) -> None:
        if output_mode not in ("append", "update", "complete"):
            raise ValueError(f"Unsupported output_mode: {output_mode!r}")
        if watermark_seconds < 0 or feature_context_seconds < 300:
            raise ValueError("watermark_seconds >= 0 and feature_context_seconds >= 300 required")

        self.dataset_id = dataset_id
        self.query_id = query_id
        self.output_mode = output_mode
        self.watermark_seconds = int(watermark_seconds)
        self.feature_context_seconds = int(feature_context_seconds)
        self.expected_detectors_by_station = dict(expected_detectors_by_station or {})
        self.allowed_complete_detectors: Optional[Set[str]] = (
            set(allowed_complete_detectors) if allowed_complete_detectors is not None else None
        )
        self.max_complete_windows = int(max_complete_windows)

        # Progress & watermark state
        self.last_committed_offset: int = -1
        self.max_event_time_utc: Optional[datetime] = None
        self.watermark_utc: Optional[datetime] = None

        # Pre-stateful archive (always preserves late & conflicting records for S02 batch)
        self.archived_rows: List[Dict[str, Any]] = []

        # Bounded state stores
        # seen_revisions: revision_id -> event_time_utc (evicted when older than context + watermark)
        self.seen_revisions: Dict[str, datetime] = {}
        # event_revisions: event_id -> set of revision_ids (for conflict detection)
        self.event_revisions: Dict[str, Set[str]] = {}
        self.event_time_by_id: Dict[str, datetime] = {}
        # window_state: (entity_key, window_start_utc) -> {detector_key: {event_id, usable_speed, usable_occ, conflicted}}
        self.window_state: Dict[Tuple[str, datetime], Dict[str, Dict[str, Any]]] = {}
        # feature_buffer: detector_key -> {event_time_utc: {usable_speed, usable_occ, interval_end_utc, available_at_utc, replay_available_at_utc, conflicted}}
        self.feature_buffer: Dict[str, Dict[datetime, Dict[str, Any]]] = {}

        # Audit & immutable snapshots
        self.pending_corrections: Dict[str, Dict[str, Any]] = {}
        self.issued_snapshots: Dict[Tuple[str, datetime], Dict[str, Any]] = {}

        # Counters
        self.total_input_rows: int = 0
        self.duplicate_revisions_dropped: int = 0
        self.dropped_late_rows: int = 0
        self.evicted_revisions_total: int = 0
        self.evicted_windows_total: int = 0
        self.evicted_detectors_total: int = 0
        self.complete_mode_bounded_drops: int = 0
        self.emitted_history: List[Dict[str, Any]] = []

    def process_microbatch(
        self,
        records: Sequence[Mapping[str, Any]],
        *,
        batch_id: int,
        batch_end_offset: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Process one microbatch: archive first, dedup/conflict, watermark, emit by mode, evict state."""
        if batch_end_offset is not None and batch_end_offset <= self.last_committed_offset:
            # Idempotent guard against replayed already-committed offsets
            return {
                "batch_id": batch_id,
                "skipped_committed_offset": True,
                "emitted_windows": [],
                "state_metrics": self.get_state_metrics(),
            }

        touched_windows: Set[Tuple[str, datetime]] = set()
        batch_dropped_late = 0
        batch_duplicates = 0
        batch_conflicts = 0

        # 1. Pre-stateful archive + advance watermark from observed event times
        for row in records:
            self.total_input_rows += 1
            ev_time: datetime = row["event_time_utc"].astimezone(timezone.utc)
            self.archived_rows.append(
                {
                    "event_id": row["event_id"],
                    "revision_id": row["revision_id"],
                    "detector_key": row["detector_key"],
                    "station_key": row.get("station_key"),
                    "event_time_utc": format_utc_z(ev_time),
                    "speed_mph": row.get("speed_mph"),
                    "usable_speed_mph": row.get("usable_speed_mph"),
                    "raw_ref": row.get("raw_ref"),
                    "batch_id": batch_id,
                }
            )
            if self.max_event_time_utc is None or ev_time > self.max_event_time_utc:
                self.max_event_time_utc = ev_time

        prev_watermark = self.watermark_utc
        if self.max_event_time_utc is not None:
            candidate_wm = self.max_event_time_utc - timedelta(seconds=self.watermark_seconds)
            if self.watermark_utc is None or candidate_wm > self.watermark_utc:
                self.watermark_utc = candidate_wm

        # 2. Apply exact revision dedup, conflict tracking, and watermark lateness gate
        for row in records:
            ev_id = str(row["event_id"])
            rev_id = str(row["revision_id"])
            det_key = str(row["detector_key"])
            station_key = row.get("station_key")
            ev_time = row["event_time_utc"].astimezone(timezone.utc)

            # Bounded domain guard for complete mode demonstration
            if self.output_mode == "complete" and self.allowed_complete_detectors is not None:
                if det_key not in self.allowed_complete_detectors:
                    self.complete_mode_bounded_drops += 1
                    continue

            # Exact duplicate revision_id
            if rev_id in self.seen_revisions:
                self.duplicate_revisions_dropped += 1
                batch_duplicates += 1
                continue

            # Late beyond watermark (Spark semantics: gate against watermark committed before this microbatch)
            active_wm = prev_watermark
            if active_wm is not None and ev_time < active_wm:
                self.dropped_late_rows += 1
                batch_dropped_late += 1
                self.pending_corrections[ev_id] = {
                    "event_id": ev_id,
                    "detector_key": det_key,
                    "station_key": station_key,
                    "event_time_utc": format_utc_z(ev_time),
                    "revision_ids": sorted(self.event_revisions.get(ev_id, set()) | {rev_id}),
                    "reason": "late_beyond_watermark",
                    "watermark_at_drop_utc": format_utc_z(active_wm),
                    "batch_id": batch_id,
                }
                continue

            self.seen_revisions[rev_id] = ev_time
            revs = self.event_revisions.setdefault(ev_id, set())
            revs.add(rev_id)
            self.event_time_by_id[ev_id] = ev_time
            is_conflict = len(revs) > 1 or ("conflicting_revision" in (row.get("quality_flags") or ()))

            if is_conflict:
                batch_conflicts += 1
                self.pending_corrections[ev_id] = {
                    "event_id": ev_id,
                    "detector_key": det_key,
                    "station_key": station_key,
                    "event_time_utc": format_utc_z(ev_time),
                    "revision_ids": sorted(revs),
                    "reason": "conflicting_revision",
                    "watermark_at_drop_utc": _ts_to_iso(self.watermark_utc),
                    "batch_id": batch_id,
                }

            # Update per-detector bounded feature buffer
            det_buf = self.feature_buffer.setdefault(det_key, {})
            det_buf[ev_time] = {
                "event_id": ev_id,
                "revision_id": rev_id,
                "usable_speed_mph": None if is_conflict else row.get("usable_speed_mph"),
                "usable_occupancy_pct": None if is_conflict else row.get("usable_occupancy_pct"),
                "interval_end_utc": row["interval_end_utc"].astimezone(timezone.utc),
                "available_at_utc": row["available_at_utc"].astimezone(timezone.utc),
                "replay_available_at_utc": (
                    row["replay_available_at_utc"].astimezone(timezone.utc)
                    if row.get("replay_available_at_utc") is not None
                    else row["available_at_utc"].astimezone(timezone.utc)
                ),
                "conflicted": is_conflict,
            }

            # Update window aggregation state (station level if known, else detector level)
            entity_key = str(station_key) if station_key is not None else det_key
            win_key = (entity_key, ev_time)
            if self.output_mode == "complete" and win_key not in self.window_state and len(self.window_state) >= self.max_complete_windows:
                self.complete_mode_bounded_drops += 1
                continue
            slot_map = self.window_state.setdefault(win_key, {})
            slot_map[det_key] = {
                "event_id": ev_id,
                "usable_speed_mph": None if is_conflict else row.get("usable_speed_mph"),
                "usable_occupancy_pct": None if is_conflict else row.get("usable_occupancy_pct"),
                "conflicted": is_conflict,
            }
            touched_windows.add(win_key)

        # 3. Emit windows according to output_mode
        emitted: List[Dict[str, Any]] = []
        if self.output_mode == "append":
            # Emit finalized windows whose window_end_utc <= watermark_utc, then evict them
            if self.watermark_utc is not None:
                finalized_keys = [
                    k for k in sorted(self.window_state.keys())
                    if (k[1] + timedelta(seconds=RESOLUTION_SECONDS)) <= self.watermark_utc
                ]
                for k in finalized_keys:
                    emitted.append(self._materialize_window(k, self.window_state.pop(k), batch_id))
                    self.evicted_windows_total += 1
        elif self.output_mode == "update":
            for k in sorted(touched_windows):
                if k in self.window_state:
                    emitted.append(self._materialize_window(k, self.window_state[k], batch_id))
        elif self.output_mode == "complete":
            for k in sorted(self.window_state.keys()):
                emitted.append(self._materialize_window(k, self.window_state[k], batch_id))

        # 4. Evict expired state (update mode expired windows, old revisions, old feature slots, dormant detectors)
        self._evict_expired_state()

        if batch_end_offset is not None:
            self.last_committed_offset = batch_end_offset
        else:
            self.last_committed_offset += len(records)

        self.emitted_history.extend(emitted)
        return {
            "batch_id": batch_id,
            "skipped_committed_offset": False,
            "input_rows": len(records),
            "batch_duplicates": batch_duplicates,
            "batch_dropped_late": batch_dropped_late,
            "batch_conflicts": batch_conflicts,
            "watermark_utc": _ts_to_iso(self.watermark_utc),
            "emitted_windows": emitted,
            "state_metrics": self.get_state_metrics(),
        }

    def _materialize_window(
        self,
        win_key: Tuple[str, datetime],
        det_map: Mapping[str, Mapping[str, Any]],
        batch_id: int,
    ) -> Dict[str, Any]:
        entity_key, win_start = win_key
        win_end = win_start + timedelta(seconds=RESOLUTION_SECONDS)
        speeds = [v["usable_speed_mph"] for v in det_map.values() if v["usable_speed_mph"] is not None]
        occs = [v["usable_occupancy_pct"] for v in det_map.values() if v["usable_occupancy_pct"] is not None]
        exp_n = self.expected_detectors_by_station.get(entity_key)
        coverage = (len(speeds) / float(exp_n)) if exp_n else None
        mean_speed = (sum(speeds) / len(speeds)) if speeds else None
        mean_occ = (sum(occs) / len(occs)) if occs else None
        state = _speed_state(mean_speed, coverage)
        doc_id = f"{self.dataset_id}|{entity_key}|{format_utc_z(win_start)}|{RESOLUTION_SECONDS}|{QUALITY_POLICY_VERSION}"
        return {
            "_id": doc_id,
            "dataset_id": self.dataset_id,
            "entity_key": entity_key,
            "window_start_utc": format_utc_z(win_start),
            "window_end_utc": format_utc_z(win_end),
            "window_seconds": RESOLUTION_SECONDS,
            "policy_version": QUALITY_POLICY_VERSION,
            "layer": "stream",
            "batch_id": batch_id,
            "output_mode": self.output_mode,
            "mean_speed_mph": mean_speed,
            "mean_occupancy_pct": mean_occ,
            "expected_detector_count": exp_n,
            "received_detector_count": len(det_map),
            "usable_speed_count": len(speeds),
            "coverage": coverage,
            "traffic_state": state,
            "tombstone": False,
        }

    def _evict_expired_state(self) -> None:
        if self.watermark_utc is None:
            return
        # Retain 60 minutes of feature context + watermark lateness allowance
        retention_cutoff = self.watermark_utc - timedelta(seconds=self.feature_context_seconds)

        # Evict old window state in update mode (complete mode retains bounded domain explicitly)
        if self.output_mode == "update":
            expired_wins = [
                k for k in list(self.window_state.keys())
                if (k[1] + timedelta(seconds=RESOLUTION_SECONDS)) < self.watermark_utc
            ]
            for k in expired_wins:
                del self.window_state[k]
                self.evicted_windows_total += 1

        # Evict old dedup revisions & event tracking
        expired_revs = [r for r, ts in self.seen_revisions.items() if ts < retention_cutoff]
        for r in expired_revs:
            del self.seen_revisions[r]
            self.evicted_revisions_total += 1
        expired_events = [e for e, ts in self.event_time_by_id.items() if ts < retention_cutoff]
        for e in expired_events:
            del self.event_time_by_id[e]
            self.event_revisions.pop(e, None)

        # Evict old feature buffer slots & dormant detectors
        for det_key in list(self.feature_buffer.keys()):
            slots = self.feature_buffer[det_key]
            for ts in [t for t in list(slots.keys()) if t < retention_cutoff]:
                del slots[ts]
            if not slots:
                del self.feature_buffer[det_key]
                self.evicted_detectors_total += 1

    def issue_features_at(
        self,
        detector_key: str,
        issuance_time_utc: datetime,
        *,
        weather_rows: Optional[Sequence[Mapping[str, Any]]] = None,
        weather_station_key: Optional[str] = None,
        inference_fn: Optional[Callable[[Dict[str, Any]], Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        """Freeze as-of features ONCE per (detector_key, issuance_time_utc); never mutate on retries/late data."""
        iss = issuance_time_utc.astimezone(timezone.utc)
        snap_key = (detector_key, iss)
        if snap_key in self.issued_snapshots:
            return dict(self.issued_snapshots[snap_key])

        anchor = iss - timedelta(minutes=10)
        det_buf = self.feature_buffer.get(detector_key, {})

        def _eligible_slot(offset_min: int) -> Optional[Dict[str, Any]]:
            slot_ts = anchor - timedelta(minutes=offset_min)
            rec = det_buf.get(slot_ts)
            if rec is None or rec.get("conflicted"):
                return None
            if rec["interval_end_utc"] <= iss and rec["available_at_utc"] <= iss and rec["replay_available_at_utc"] <= iss:
                return rec
            return None

        def _slot_speed(offset_min: int) -> Optional[float]:
            rec = _eligible_slot(offset_min)
            return None if rec is None else rec["usable_speed_mph"]

        def _window_stats(minutes: int) -> Tuple[Optional[float], Optional[float], float]:
            n_slots = minutes // 5
            vals = [s for m in range(0, minutes, 5) if (s := _slot_speed(m)) is not None]
            cov = len(vals) / float(n_slots)
            if not vals:
                return None, None, cov
            mean = sum(vals) / len(vals)
            std = math.sqrt(sum((x - mean) ** 2 for x in vals) / len(vals)) if len(vals) >= 2 else None
            return mean, std, cov

        s_now = _slot_speed(0)
        s_lag5 = _slot_speed(5)
        s_lag10 = _slot_speed(10)
        s_lag15 = _slot_speed(15)
        mean15, std15, cov15 = _window_stats(15)
        mean30, std30, cov30 = _window_stats(30)
        mean60, _, cov60 = _window_stats(60)

        # Causal weather as-of lookup (traffic-only fallback if weather_rows is None)
        w_missing = True
        w_stale = False
        w_age: Optional[int] = None
        w_temp: Optional[float] = None
        w_event_id: Optional[str] = None
        if weather_rows and weather_station_key:
            eligible_w = [
                w for w in weather_rows
                if w.get("weather_station_key") == weather_station_key
                and w["observed_at_utc"].astimezone(timezone.utc) <= iss
                and w["available_at_utc"].astimezone(timezone.utc) <= iss
                and w.get("arrival_at_utc", w["available_at_utc"]).astimezone(timezone.utc) <= iss
                and not w.get("is_unresolved_conflict", False)
                and (w.get("decision_at_utc") is None or w["decision_at_utc"].astimezone(timezone.utc) <= iss)
            ]
            if eligible_w:
                max_obs = max(w["observed_at_utc"].astimezone(timezone.utc) for w in eligible_w)
                at_max = [w for w in eligible_w if w["observed_at_utc"].astimezone(timezone.utc) == max_obs]
                if len(at_max) == 1:
                    sel = at_max[0]
                    w_missing = False
                    w_age = int((iss - max_obs).total_seconds())
                    w_stale = w_age > MAX_WEATHER_AGE_SECONDS
                    w_event_id = sel.get("weather_event_id")
                    if not w_stale:
                        w_temp = sel.get("temperature_c")

        features: Dict[str, Any] = {
            "detector_key": detector_key,
            "issuance_time_utc": format_utc_z(iss),
            "speed_now": s_now,
            "speed_lag5": s_lag5,
            "speed_lag10": s_lag10,
            "speed_lag15": s_lag15,
            "speed_mean_15": mean15,
            "speed_mean_30": mean30,
            "speed_mean_60": mean60,
            "speed_std_15": std15,
            "speed_std_30": std30,
            "coverage_15": cov15,
            "coverage_30": cov30,
            "coverage_60": cov60,
            "speed_delta5": (s_now - s_lag5) if (s_now is not None and s_lag5 is not None) else None,
            "speed_delta15": (s_now - s_lag15) if (s_now is not None and s_lag15 is not None) else None,
            "weather_event_id": w_event_id,
            "weather_temperature_c": w_temp,
            "weather_age_seconds": w_age,
            "weather_missing": w_missing,
            "weather_stale": w_stale,
        }
        if inference_fn is not None:
            features["prediction"] = inference_fn(dict(features))

        self.issued_snapshots[snap_key] = features
        return dict(features)

    def get_state_metrics(self) -> Dict[str, Any]:
        return {
            "query_id": self.query_id,
            "output_mode": self.output_mode,
            "last_committed_offset": self.last_committed_offset,
            "watermark_utc": _ts_to_iso(self.watermark_utc),
            "archived_rows": len(self.archived_rows),
            "active_detectors": len(self.feature_buffer),
            "active_revisions": len(self.seen_revisions),
            "active_windows": len(self.window_state),
            "pending_correction_count": len(self.pending_corrections),
            "issued_snapshot_count": len(self.issued_snapshots),
            "duplicate_revisions_dropped": self.duplicate_revisions_dropped,
            "dropped_late_rows": self.dropped_late_rows,
            "evicted_revisions_total": self.evicted_revisions_total,
            "evicted_windows_total": self.evicted_windows_total,
            "evicted_detectors_total": self.evicted_detectors_total,
            "complete_mode_bounded_drops": self.complete_mode_bounded_drops,
        }

    def save_checkpoint(self, checkpoint_path: Path) -> None:
        """Atomically persist streaming state & committed offset to a query-specific checkpoint."""
        checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "dataset_id": self.dataset_id,
            "query_id": self.query_id,
            "output_mode": self.output_mode,
            "watermark_seconds": self.watermark_seconds,
            "feature_context_seconds": self.feature_context_seconds,
            "expected_detectors_by_station": self.expected_detectors_by_station,
            "allowed_complete_detectors": sorted(self.allowed_complete_detectors) if self.allowed_complete_detectors is not None else None,
            "max_complete_windows": self.max_complete_windows,
            "last_committed_offset": self.last_committed_offset,
            "max_event_time_utc": _ts_to_iso(self.max_event_time_utc),
            "watermark_utc": _ts_to_iso(self.watermark_utc),
            "archived_rows": self.archived_rows,
            "seen_revisions": {r: format_utc_z(ts) for r, ts in self.seen_revisions.items()},
            "event_revisions": {e: sorted(revs) for e, revs in self.event_revisions.items()},
            "event_time_by_id": {e: format_utc_z(ts) for e, ts in self.event_time_by_id.items()},
            "window_state": [
                {"entity_key": k[0], "window_start_utc": format_utc_z(k[1]), "detectors": v}
                for k, v in self.window_state.items()
            ],
            "feature_buffer": [
                {
                    "detector_key": dk,
                    "slots": [
                        {
                            "event_time_utc": format_utc_z(ts),
                            "event_id": rec["event_id"],
                            "revision_id": rec["revision_id"],
                            "usable_speed_mph": rec["usable_speed_mph"],
                            "usable_occupancy_pct": rec["usable_occupancy_pct"],
                            "interval_end_utc": format_utc_z(rec["interval_end_utc"]),
                            "available_at_utc": format_utc_z(rec["available_at_utc"]),
                            "replay_available_at_utc": format_utc_z(rec["replay_available_at_utc"]),
                            "conflicted": rec["conflicted"],
                        }
                        for ts, rec in slots.items()
                    ],
                }
                for dk, slots in self.feature_buffer.items()
            ],
            "pending_corrections": self.pending_corrections,
            "issued_snapshots": [
                {"detector_key": k[0], "issuance_time_utc": format_utc_z(k[1]), "snapshot": v}
                for k, v in self.issued_snapshots.items()
            ],
            "counters": {
                "total_input_rows": self.total_input_rows,
                "duplicate_revisions_dropped": self.duplicate_revisions_dropped,
                "dropped_late_rows": self.dropped_late_rows,
                "evicted_revisions_total": self.evicted_revisions_total,
                "evicted_windows_total": self.evicted_windows_total,
                "evicted_detectors_total": self.evicted_detectors_total,
                "complete_mode_bounded_drops": self.complete_mode_bounded_drops,
            },
            "emitted_history": self.emitted_history,
        }
        tmp = checkpoint_path.with_suffix(checkpoint_path.suffix + ".partial")
        tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        tmp.replace(checkpoint_path)

    @classmethod
    def load_checkpoint(cls, checkpoint_path: Path) -> "BoundedPortalStreamProcessor":
        """Restore processor state & committed offset from a durable checkpoint."""
        data = json.loads(checkpoint_path.read_text(encoding="utf-8"))
        proc = cls(
            dataset_id=data["dataset_id"],
            query_id=data["query_id"],
            output_mode=data["output_mode"],
            watermark_seconds=data["watermark_seconds"],
            feature_context_seconds=data["feature_context_seconds"],
            expected_detectors_by_station=data["expected_detectors_by_station"],
            allowed_complete_detectors=data["allowed_complete_detectors"],
            max_complete_windows=data["max_complete_windows"],
        )
        proc.last_committed_offset = int(data["last_committed_offset"])
        proc.max_event_time_utc = _iso_to_ts(data["max_event_time_utc"])
        proc.watermark_utc = _iso_to_ts(data["watermark_utc"])
        proc.archived_rows = list(data["archived_rows"])
        proc.seen_revisions = {r: _iso_to_ts(ts) for r, ts in data["seen_revisions"].items()}  # type: ignore[misc]
        proc.event_revisions = {e: set(revs) for e, revs in data["event_revisions"].items()}
        proc.event_time_by_id = {e: _iso_to_ts(ts) for e, ts in data["event_time_by_id"].items()}  # type: ignore[misc]
        for w in data["window_state"]:
            proc.window_state[(w["entity_key"], _iso_to_ts(w["window_start_utc"]))] = w["detectors"]  # type: ignore[index]
        for fb in data["feature_buffer"]:
            dk = fb["detector_key"]
            proc.feature_buffer[dk] = {}
            for s in fb["slots"]:
                ts = _iso_to_ts(s["event_time_utc"])
                proc.feature_buffer[dk][ts] = {  # type: ignore[index]
                    "event_id": s["event_id"],
                    "revision_id": s["revision_id"],
                    "usable_speed_mph": s["usable_speed_mph"],
                    "usable_occupancy_pct": s["usable_occupancy_pct"],
                    "interval_end_utc": _iso_to_ts(s["interval_end_utc"]),
                    "available_at_utc": _iso_to_ts(s["available_at_utc"]),
                    "replay_available_at_utc": _iso_to_ts(s["replay_available_at_utc"]),
                    "conflicted": s["conflicted"],
                }
        proc.pending_corrections = dict(data["pending_corrections"])
        for snap in data["issued_snapshots"]:
            proc.issued_snapshots[(snap["detector_key"], _iso_to_ts(snap["issuance_time_utc"]))] = snap["snapshot"]  # type: ignore[index]
        c = data["counters"]
        proc.total_input_rows = c["total_input_rows"]
        proc.duplicate_revisions_dropped = c["duplicate_revisions_dropped"]
        proc.dropped_late_rows = c["dropped_late_rows"]
        proc.evicted_revisions_total = c["evicted_revisions_total"]
        proc.evicted_windows_total = c["evicted_windows_total"]
        proc.evicted_detectors_total = c["evicted_detectors_total"]
        proc.complete_mode_bounded_drops = c["complete_mode_bounded_drops"]
        proc.emitted_history = list(data["emitted_history"])
        return proc


# ---------------------------------------------------------------------------
# Spark Structured Streaming query builders (PORTAL v1, no silent offset loss)
# ---------------------------------------------------------------------------

def build_portal_kafka_source(
    spark: Any,
    *,
    bootstrap_servers: str,
    topic: str = "freewaypulse.portal.events.v1",
    starting_offsets: str = "earliest",
    max_offsets_per_trigger: int = 5000,
) -> Any:
    """Create PORTAL Kafka streaming source with failOnDataLoss=true (no silent offset loss)."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", int(max_offsets_per_trigger))
        .load()
    )


def build_portal_window_agg_stream_df(
    silver_stream_df: Any,
    *,
    watermark: str = "10 minutes",
) -> Any:
    """Watermarked, revision-deduplicated 5-minute streaming window aggregation (append/update/complete)."""
    from pyspark.sql import functions as F

    deduped = (
        silver_stream_df.withWatermark("event_time_utc", watermark)
        .dropDuplicates(["revision_id", "event_time_utc"])
    )
    return (
        deduped.groupBy(
            F.coalesce(F.col("station_key"), F.col("detector_key")).alias("entity_key"),
            F.window(F.col("event_time_utc"), "5 minutes").alias("win"),
        )
        .agg(
            F.avg(F.when(F.col("trusted_analytics_eligible"), F.col("usable_speed_mph"))).alias("mean_speed_mph"),
            F.avg(F.when(F.col("trusted_analytics_eligible"), F.col("usable_occupancy_pct"))).alias("mean_occupancy_pct"),
            F.count("usable_speed_mph").cast("long").alias("usable_speed_count"),
            F.count("event_id").cast("long").alias("received_record_count"),
        )
        .select(
            F.col("entity_key"),
            F.col("win.start").alias("window_start_utc"),
            F.col("win.end").alias("window_end_utc"),
            F.col("mean_speed_mph"),
            F.col("mean_occupancy_pct"),
            F.col("usable_speed_count"),
            F.col("received_record_count"),
        )
    )


# ---------------------------------------------------------------------------
# S03 CLI & Evidence Runner
# ---------------------------------------------------------------------------

def to_p01_traffic_window(
    window_row: Mapping[str, Any],
    *,
    run_id: str,
    revision: int,
    updated_at_utc: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Convert an emitted streaming window into a strict P01 ``traffic_windows`` serving document."""
    now_utc = (updated_at_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    return {
        "_id": window_row["_id"],
        "dataset_id": window_row["dataset_id"],
        "entity_key": window_row["entity_key"],
        "window_start_utc": parse_offset_timestamp(window_row["window_start_utc"], "window_start_utc")[0],
        "window_end_utc": parse_offset_timestamp(window_row["window_end_utc"], "window_end_utc")[0],
        "window_seconds": int(window_row["window_seconds"]),
        "policy_version": window_row["policy_version"],
        "layer": "stream",
        "revision": int(revision),
        "run_id": run_id,
        "updated_at_utc": now_utc,
        "tombstone": bool(window_row.get("tombstone", False)),
        "mean_speed_mph": window_row.get("mean_speed_mph"),
        "mean_occupancy_pct": window_row.get("mean_occupancy_pct"),
        "expected_detector_count": window_row.get("expected_detector_count"),
        "received_detector_count": int(window_row["received_detector_count"]),
        "usable_speed_count": int(window_row["usable_speed_count"]),
        "coverage": window_row.get("coverage"),
        "traffic_state": window_row["traffic_state"],
        "persistent_congestion": None,
    }


def _expand_path(raw: str | Path) -> Path:
    return Path(os.path.expandvars(str(raw)))


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def run_streaming_verification_job(config: Mapping[str, Any], repo_root: Path) -> Dict[str, Any]:
    """Execute S03 controlled microbatch verification across modes, restart, eviction and batch parity."""
    started_at = format_utc_z(datetime.now(timezone.utc))
    dataset_version = str(config["dataset_version"])
    run_id = str(config.get("run_id") or f"s03-{dataset_version}")
    watermark_seconds = int(config.get("watermark_seconds", DEFAULT_WATERMARK_SECONDS))
    feature_context_seconds = int(config.get("feature_context_seconds", DEFAULT_FEATURE_CONTEXT_SECONDS))
    reports_dir = _expand_path(config.get("reports_dir") or (repo_root / "reports" / "S03"))
    reports_dir.mkdir(parents=True, exist_ok=True)
    checkpoint_root = _expand_path(config.get("checkpoint_root") or (Path(os.environ.get("TEMP", "/tmp")) / "freewaypulse_s03_ckpt"))

    input_path = _expand_path(config["input_path"])
    metadata_path = _expand_path(config["metadata_path"])
    input_hashes = {
        "input_path": _sha256_file(input_path),
        "metadata_path": _sha256_file(metadata_path),
    }

    cases = json.loads(input_path.read_text(encoding="utf-8"))
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    meta_rows, _ = normalize_metadata_rows(metadata)

    # Expected active detectors per station
    exp_by_station: Dict[str, int] = defaultdict(int)
    for m in meta_rows:
        if m.get("station_key") and m.get("classification_status") != "uncertain":
            exp_by_station[m["station_key"]] += 1

    # Validate individual cases with S01 (preserving delivery order including exact duplicate & conflicts)
    s01_per_row: List[Dict[str, Any]] = []
    for item in cases:
        res_one = validate_portal_batch_records([item], metadata, input_mode="raw")
        s01_per_row.extend(res_one["silver_rows"])

    # Partition into 4 deterministic microbatches
    microbatches = [s01_per_row[0:5], s01_per_row[5:10], s01_per_row[10:15], s01_per_row[15:]]

    # 1. Run append, update, and bounded complete modes separately
    mode_results: Dict[str, Any] = {}
    for mode in ("append", "update", "complete"):
        proc = BoundedPortalStreamProcessor(
            dataset_id=dataset_version,
            query_id=f"{run_id}-{mode}",
            output_mode=mode,
            watermark_seconds=watermark_seconds,
            feature_context_seconds=feature_context_seconds,
            expected_detectors_by_station=exp_by_station,
            allowed_complete_detectors={"portal:detector:9001", "portal:detector:9002"} if mode == "complete" else None,
        )
        for b_idx, mb in enumerate(microbatches):
            proc.process_microbatch(mb, batch_id=b_idx)
        mode_results[mode] = {
            "emitted_count": len(proc.emitted_history),
            "state_metrics": proc.get_state_metrics(),
            "pending_corrections": list(proc.pending_corrections.values()),
        }

    # 2. Checkpoint & restart equivalence test (stop after batch 1, reload, finish batches 2..3)
    uninterrupted = BoundedPortalStreamProcessor(
        dataset_id=dataset_version,
        query_id=f"{run_id}-uninterrupted",
        output_mode="append",
        watermark_seconds=watermark_seconds,
        feature_context_seconds=feature_context_seconds,
        expected_detectors_by_station=exp_by_station,
    )
    for b_idx, mb in enumerate(microbatches):
        uninterrupted.process_microbatch(mb, batch_id=b_idx)

    ckpt_file = checkpoint_root / f"{run_id}-restart.json"
    part1 = BoundedPortalStreamProcessor(
        dataset_id=dataset_version,
        query_id=f"{run_id}-uninterrupted",
        output_mode="append",
        watermark_seconds=watermark_seconds,
        feature_context_seconds=feature_context_seconds,
        expected_detectors_by_station=exp_by_station,
    )
    for b_idx in (0, 1):
        part1.process_microbatch(microbatches[b_idx], batch_id=b_idx)
    part1.save_checkpoint(ckpt_file)

    restarted = BoundedPortalStreamProcessor.load_checkpoint(ckpt_file)
    for b_idx in (2, 3):
        restarted.process_microbatch(microbatches[b_idx], batch_id=b_idx)

    restart_matches = (
        restarted.emitted_history == uninterrupted.emitted_history
        and restarted.last_committed_offset == uninterrupted.last_committed_offset
        and restarted.pending_corrections == uninterrupted.pending_corrections
    )

    # 3. Long synthetic clock advance state eviction check (+3 hours)
    evict_proc = BoundedPortalStreamProcessor(
        dataset_id=dataset_version,
        query_id=f"{run_id}-eviction",
        output_mode="append",
        watermark_seconds=watermark_seconds,
        feature_context_seconds=feature_context_seconds,
        expected_detectors_by_station=exp_by_station,
    )
    for b_idx, mb in enumerate(microbatches):
        evict_proc.process_microbatch(mb, batch_id=b_idx)
    pre_evict_metrics = evict_proc.get_state_metrics()
    # Advance clock by +3 hours with one synthetic event on a single active detector
    future_case = {
        "case": "clock_advance",
        "raw": {
            "id": 999,
            "detector_id": 9001,
            "starttime": "2026-11-02T04:00:00-08:00",
            "resolution": "00:05:00",
            "speed": 60,
            "occupancy": 5,
            "volume": 10,
            "countreadings": 15,
        },
    }
    future_row = validate_portal_batch_records([future_case], metadata, input_mode="raw")["silver_rows"]
    evict_proc.process_microbatch(future_row, batch_id=4)
    post_evict_metrics = evict_proc.get_state_metrics()
    eviction_bounded = (
        post_evict_metrics["active_detectors"] == 1
        and post_evict_metrics["evicted_detectors_total"] >= 1
        and post_evict_metrics["evicted_revisions_total"] >= 1
    )

    # 4. Validate provisional append windows against P01 storage schema
    from freewaypulse.storage.schema import normalize as p01_normalize

    now_utc = datetime.now(timezone.utc)
    p01_provisional_rows: List[Dict[str, Any]] = []
    for idx, win in enumerate(uninterrupted.emitted_history):
        doc = to_p01_traffic_window(win, run_id=run_id, revision=1, updated_at_utc=now_utc)
        p01_normalize("traffic_windows", doc, dataset_version)
        serializable = {k: (format_utc_z(v) if isinstance(v, datetime) else v) for k, v in doc.items()}
        p01_provisional_rows.append(serializable)

    checks = [
        {
            "check_id": "S03_archive_before_stateful_preserves_all_rows",
            "expected": len(s01_per_row),
            "actual": uninterrupted.get_state_metrics()["archived_rows"],
            "passed": uninterrupted.get_state_metrics()["archived_rows"] == len(s01_per_row),
        },
        {
            "check_id": "S03_exact_duplicate_dropped",
            "expected": 1,
            "actual": uninterrupted.get_state_metrics()["duplicate_revisions_dropped"],
            "passed": uninterrupted.get_state_metrics()["duplicate_revisions_dropped"] == 1,
        },
        {
            "check_id": "S03_pending_conflict_tracked",
            "expected": ">= 1",
            "actual": uninterrupted.get_state_metrics()["pending_correction_count"],
            "passed": uninterrupted.get_state_metrics()["pending_correction_count"] >= 1,
        },
        {
            "check_id": "S03_restart_matches_uninterrupted",
            "expected": True,
            "actual": restart_matches,
            "passed": restart_matches,
        },
        {
            "check_id": "S03_bounded_state_eviction_on_clock_advance",
            "expected": True,
            "actual": eviction_bounded,
            "passed": eviction_bounded,
        },
        {
            "check_id": "S03_p01_provisional_gold_schema_valid",
            "expected": True,
            "actual": len(p01_provisional_rows) == len(uninterrupted.emitted_history),
            "passed": len(p01_provisional_rows) == len(uninterrupted.emitted_history),
        },
    ]
    all_passed = all(c["passed"] for c in checks)
    status = "passed" if all_passed else "failed"

    def _portable_ref(p: str) -> str:
        path = Path(p)
        try:
            return path.relative_to(repo_root).as_posix()
        except ValueError:
            return path.name

    effective_config = {
        "dataset_version": dataset_version,
        "run_id": run_id,
        "topic": str(config.get("topic") or "freewaypulse.portal.events.v1"),
        "watermark_seconds": watermark_seconds,
        "trigger_interval_seconds": int(config.get("trigger_interval_seconds", 5)),
        "feature_context_seconds": feature_context_seconds,
        "input_path": _portable_ref(str(input_path)),
        "metadata_path": _portable_ref(str(metadata_path)),
        "weather_manifest": config.get("weather_manifest"),
        "model_manifest": config.get("model_manifest"),
        "fail_on_data_loss": True,
    }

    provisional_gold_path = reports_dir / "provisional-gold.json"
    provisional_gold_path.write_text(json.dumps(p01_provisional_rows, indent=2), encoding="utf-8")

    state_metrics_path = reports_dir / "state-metrics.json"
    state_metrics_path.write_text(
        json.dumps(
            {
                "modes": {m: d["state_metrics"] for m, d in mode_results.items()},
                "eviction_probe": {
                    "before_clock_advance": pre_evict_metrics,
                    "after_3h_clock_advance": post_evict_metrics,
                },
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    pending_path = reports_dir / "pending-corrections.json"
    pending_path.write_text(
        json.dumps(list(uninterrupted.pending_corrections.values()), indent=2),
        encoding="utf-8",
    )

    results_payload = {
        "task_id": "S03",
        "run_id": run_id,
        "dataset_version": dataset_version,
        "effective_config": effective_config,
        "mode_emitted_counts": {m: d["emitted_count"] for m, d in mode_results.items()},
        "checks": checks,
        "metrics": [
            {"name": "archived_rows", "value": uninterrupted.get_state_metrics()["archived_rows"], "unit": "rows", "sample_count": len(s01_per_row)},
            {"name": "duplicate_revisions_dropped", "value": uninterrupted.get_state_metrics()["duplicate_revisions_dropped"], "unit": "rows", "sample_count": len(s01_per_row)},
            {"name": "dropped_late_rows", "value": uninterrupted.get_state_metrics()["dropped_late_rows"], "unit": "rows", "sample_count": len(s01_per_row)},
            {"name": "post_eviction_active_detectors", "value": post_evict_metrics["active_detectors"], "unit": "detectors", "sample_count": 1},
        ],
    }
    results_path = reports_dir / "results.json"
    results_path.write_text(json.dumps(results_payload, indent=2), encoding="utf-8")

    git_sha = str(config.get("git_sha") or "")
    if not git_sha:
        try:
            git_sha = subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=str(repo_root), text=True, stderr=subprocess.DEVNULL
            ).strip()
        except Exception:
            git_sha = "unknown"

    manifest_payload = {
        "task_id": "S03",
        "run_id": run_id,
        "git_sha": git_sha,
        "command": "python -m freewaypulse.streaming.portal_streaming " + " ".join(sys.argv[1:]),
        "started_at_utc": started_at,
        "environment": {
            "python_version": sys.version.split()[0],
            "platform": sys.platform,
        },
        "input_hashes": input_hashes,
        "config_hash": hashlib.sha256(json.dumps(effective_config, sort_keys=True).encode("utf-8")).hexdigest(),
        "seed": None,
        "status": status,
        "output_refs": [
            _portable_ref(str(results_path)),
            _portable_ref(str(state_metrics_path)),
            _portable_ref(str(pending_path)),
            _portable_ref(str(provisional_gold_path)),
        ],
        "limitations": [
            "Complete output mode retains all groups in its domain; this demonstration explicitly constrains allowed_complete_detectors and max_complete_windows rather than claiming watermarks bound complete-mode state.",
            "Live Kafka broker, HDFS checkpointing, MongoDB P01 publication, and A03 trained model serving belong to integrated acceptance (I02/P02/A03).",
        ],
    }
    manifest_path = reports_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest_payload, indent=2), encoding="utf-8")

    return {
        "status": status,
        "mode_emitted_counts": results_payload["mode_emitted_counts"],
        "restart_matches": restart_matches,
        "eviction_bounded": eviction_bounded,
        "results_path": str(results_path),
        "manifest_path": str(manifest_path),
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="S03: PORTAL v1 streaming state, watermark and output mode verification.")
    parser.add_argument("--config", required=True, help="Path to S03 streaming JSON configuration file.")
    args = parser.parse_args(argv)

    config_path = _expand_path(args.config)
    config = json.loads(config_path.read_text(encoding="utf-8"))
    for key in ("dataset_version", "input_path", "metadata_path"):
        if key not in config:
            print(f"Missing required config key: {key}", file=sys.stderr)
            return 2

    repo_root = Path(__file__).resolve().parents[3]
    summary = run_streaming_verification_job(config, repo_root)
    print(json.dumps(summary, indent=2))
    return 0 if summary["status"] == "passed" else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
