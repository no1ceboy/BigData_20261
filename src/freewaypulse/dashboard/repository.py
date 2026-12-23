"""Bounded MongoDB query module for the FreewayPulse Streamlit dashboard (Task I03).

Enforces:
- Pagination bounded at configured ``page_limit`` (default 1000 rows).
- ``prediction_scope == "issued"`` by default; retrospective evaluation requires
  explicit ``evaluation_run_id``.
- Explicit ``None`` / ``"unavailable"`` semantics for missing measurements and
  unmeasured system metrics (never substituting ``0``).
"""

from __future__ import annotations

from datetime import datetime, timezone
import os
from typing import Any, Dict, List, Optional, Tuple

try:
    from pymongo import MongoClient as _MongoClient
except ImportError:  # pragma: no cover - optional in offline unit environments
    _MongoClient = None

DEFAULT_PAGE_LIMIT = 1000


def _to_utc_datetime(value: datetime | str | None) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str):
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    raise TypeError(f"Expected datetime or ISO string, got {type(value).__name__}")


def _iso_utc_or_none(value: Any) -> Any:
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return value


def serialize_for_export(docs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Serialize serving documents for JSON/CSV export with ISO UTC timestamps."""
    exported: List[Dict[str, Any]] = []
    for doc in docs:
        row: Dict[str, Any] = {}
        for k, v in doc.items():
            if isinstance(v, datetime):
                row[k] = _iso_utc_or_none(v)
            elif isinstance(v, dict):
                row[k] = {sk: _iso_utc_or_none(sv) for sk, sv in v.items()}
            else:
                row[k] = v
        exported.append(row)
    return exported


def format_metric(value: Any, unit: str = "") -> str:
    """Format a metric for display; null/missing values render as 'unavailable', never '0'."""
    if value is None:
        return "unavailable"
    if isinstance(value, float):
        text = f"{value:.2f}".rstrip("0").rstrip(".")
    else:
        text = str(value)
    return f"{text} {unit}".strip() if unit else text


def format_onset_probability(probability: Optional[float]) -> str:
    """Format onset probability in [0, 1] without confusing it with mph."""
    if probability is None:
        return "unavailable"
    return f"{probability * 100:.1f}%"


def _extract_docs(cursor_or_list: Any, sort_specs: List[Tuple[str, int]], offset: int, bound: int) -> List[Dict[str, Any]]:
    """Support both PyMongo cursors and simple in-memory test collections."""
    if not isinstance(cursor_or_list, list) and hasattr(cursor_or_list, "sort"):
        cursor = cursor_or_list.sort(sort_specs)
        if offset:
            cursor = cursor.skip(offset)
        cursor = cursor.limit(bound)
        return list(cursor)
    rows = list(cursor_or_list)
    for key, direction in reversed(sort_specs):
        rows.sort(
            key=lambda d: (d.get(key) is None, _iso_utc_or_none(d.get(key)) if d.get(key) is not None else ""),
            reverse=(direction < 0),
        )
    return rows[offset : offset + bound]


class DashboardRepository:
    """Read-only bounded repository over FreewayPulse MongoDB serving collections."""

    def __init__(self, db: Any, page_limit: int = DEFAULT_PAGE_LIMIT):
        if page_limit <= 0 or page_limit > DEFAULT_PAGE_LIMIT:
            raise ValueError(f"page_limit must be in 1..{DEFAULT_PAGE_LIMIT}")
        self.db = db
        self.page_limit = page_limit

    @classmethod
    def from_env_or_config(cls, config: Optional[Dict[str, Any]] = None) -> "DashboardRepository":
        cfg = config or {}
        uri = cfg.get("mongodb_uri") or os.environ.get("MONGODB_URI")
        db_name = cfg.get("mongodb_database") or os.environ.get("MONGODB_DATABASE")
        if not uri or not db_name:
            raise ValueError("MONGODB_URI and MONGODB_DATABASE must be configured")
        if _MongoClient is None:  # pragma: no cover
            raise RuntimeError("pymongo is not installed")
        page_limit = int(cfg.get("page_limit", DEFAULT_PAGE_LIMIT))
        client = _MongoClient(uri, serverSelectionTimeoutMS=5000)
        return cls(client[db_name], page_limit=page_limit)

    def _bound_limit(self, limit: Optional[int]) -> int:
        if limit is None:
            return self.page_limit
        if limit <= 0:
            raise ValueError("limit must be > 0")
        return min(limit, self.page_limit)

    def current_conditions(
        self,
        dataset_id: str,
        as_of_utc: datetime | str | None = None,
        limit: Optional[int] = None,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Fetch latest traffic_windows per dataset, bounded and sorted by UTC window."""
        query: Dict[str, Any] = {"dataset_id": dataset_id}
        if as_of_utc is not None:
            query["window_start_utc"] = {"$lte": _to_utc_datetime(as_of_utc)}
        bound = self._bound_limit(limit)
        cursor = self.db["traffic_windows"].find(query)
        return _extract_docs(cursor, [("window_start_utc", -1), ("entity_key", 1)], offset, bound)

    def history(
        self,
        dataset_id: str,
        entity_key: str,
        start_utc: datetime | str,
        end_utc: datetime | str,
        limit: Optional[int] = None,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Fetch historical traffic_windows in half-open [start_utc, end_utc) sorted ascending."""
        query: Dict[str, Any] = {
            "dataset_id": dataset_id,
            "entity_key": entity_key,
            "window_start_utc": {
                "$gte": _to_utc_datetime(start_utc),
                "$lt": _to_utc_datetime(end_utc),
            },
        }
        bound = self._bound_limit(limit)
        cursor = self.db["traffic_windows"].find(query)
        return _extract_docs(cursor, [("window_start_utc", 1)], offset, bound)

    def predictions(
        self,
        dataset_id: str,
        detector_key: Optional[str] = None,
        start_utc: datetime | str | None = None,
        end_utc: datetime | str | None = None,
        objective: Optional[str] = None,
        evaluation_run_id: Optional[str] = None,
        limit: Optional[int] = None,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Fetch predictions; defaults to prediction_scope='issued' unless evaluation_run_id is given."""
        scope = f"evaluation:{evaluation_run_id}" if evaluation_run_id else "issued"
        query: Dict[str, Any] = {
            "dataset_version": dataset_id,
            "prediction_scope": scope,
        }
        if detector_key:
            query["detector_key"] = detector_key
        if objective:
            if objective not in {"speed_15m", "onset_15m"}:
                raise ValueError(f"Unsupported prediction objective: {objective}")
            query["prediction_objective"] = objective
        if start_utc is not None or end_utc is not None:
            time_filter: Dict[str, Any] = {}
            if start_utc is not None:
                time_filter["$gte"] = _to_utc_datetime(start_utc)
            if end_utc is not None:
                time_filter["$lt"] = _to_utc_datetime(end_utc)
            query["issuance_time_utc"] = time_filter

        bound = self._bound_limit(limit)
        cursor = self.db["predictions"].find(query)
        return _extract_docs(cursor, [("issuance_time_utc", 1), ("detector_key", 1)], offset, bound)

    def quality(
        self,
        dataset_id: str,
        entity_key: Optional[str] = None,
        start_utc: datetime | str | None = None,
        end_utc: datetime | str | None = None,
        limit: Optional[int] = None,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Fetch quality_windows sorted by UTC window start."""
        query: Dict[str, Any] = {"dataset_id": dataset_id}
        if entity_key:
            query["entity_key"] = entity_key
        if start_utc is not None or end_utc is not None:
            time_filter: Dict[str, Any] = {}
            if start_utc is not None:
                time_filter["$gte"] = _to_utc_datetime(start_utc)
            if end_utc is not None:
                time_filter["$lt"] = _to_utc_datetime(end_utc)
            query["window_start_utc"] = time_filter
        bound = self._bound_limit(limit)
        cursor = self.db["quality_windows"].find(query)
        return _extract_docs(cursor, [("window_start_utc", -1), ("entity_key", 1)], offset, bound)

    def system_status(
        self,
        dataset_id: str,
        limit: Optional[int] = None,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Fetch system_status documents sorted by component name."""
        bound = self._bound_limit(limit)
        cursor = self.db["system_status"].find({"dataset_id": dataset_id})
        return _extract_docs(cursor, [("component", 1)], offset, bound)
