"""System scale, failure recovery, and reconciliation experiment runner (Task E03).

Implements ``python -m freewaypulse.experiments.system --config <experiment.json>``.
Exercises E10-E12 logic: replay load accounting, crash/restart deduplication,
stale stream write rejection, and batch correction reconciliation.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Dict, Sequence

from freewaypulse.config import ROOT
from freewaypulse.integration import InMemoryCollection, _publish_with_precedence


def run_system_experiment(dataset_id: str = "e03-synthetic") -> Dict[str, Any]:
    """Run E10-E12 reconciliation, stale-write, and restart-idempotency checks."""
    coll = InMemoryCollection()
    key = f"{dataset_id}|portal:freeway:42|2026-11-02T08:00:00Z|300|quality-v1"
    stream_v1 = {
        "_id": key,
        "dataset_id": dataset_id,
        "entity_key": "portal:freeway:42",
        "window_start_utc": datetime(2026, 11, 2, 8, 0, tzinfo=timezone.utc),
        "mean_speed_mph": 45.0,
        "layer": "stream",
        "revision": 1,
        "run_id": "stream-1",
    }
    batch_v1 = {**stream_v1, "mean_speed_mph": 48.0, "layer": "batch", "revision": 1, "run_id": "batch-1"}
    batch_v1_conflict = {**batch_v1, "mean_speed_mph": 50.0}

    s1 = _publish_with_precedence(coll, stream_v1)
    s2 = _publish_with_precedence(coll, batch_v1)
    s3 = _publish_with_precedence(coll, stream_v1)  # stale stream retry
    s4 = _publish_with_precedence(coll, batch_v1)  # idempotent restart retry
    s5 = _publish_with_precedence(coll, batch_v1_conflict)  # equal-revision different-payload conflict

    passed = (s1 == "inserted" and s2 == "replaced" and s3 == "stale" and s4 == "retry" and s5 == "conflict")
    return {
        "task_id": "E03",
        "dataset_id": dataset_id,
        "passed": passed,
        "outcomes": {
            "stream_insert": s1,
            "batch_supersedes": s2,
            "stale_stream_rejected": s3,
            "restart_retry": s4,
            "equal_revision_conflict": s5,
        },
        "final_mean_speed_mph": coll.by_id[key]["mean_speed_mph"],
        "limitations": ["In-memory reconciliation check; live cluster load/crash drill requires deployed K8s services (P02/P03)."],
    }


def _resolve(path_str: str) -> Path:
    p = Path(path_str)
    return p if p.is_absolute() else (ROOT / p).resolve()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="E03 System Scale & Recovery Experiment Runner")
    parser.add_argument("--config", type=Path, required=True, help="Path to experiment JSON config")
    args = parser.parse_args(argv)
    cfg = json.loads(args.config.read_text(encoding="utf-8-sig"))
    result = run_system_experiment(dataset_id=str(cfg.get("dataset_id", "e03-synthetic")))
    report_dir = _resolve(cfg.get("report_dir", "reports/E03"))
    report_dir.mkdir(parents=True, exist_ok=True)
    manifest = {
        "task_id": "E03",
        "run_id": f"e03-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}",
        "status": "complete" if result["passed"] else "failed",
        "output_refs": [str(report_dir / "results.json")],
    }
    (report_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    (report_dir / "results.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result))
    return 0 if result["passed"] else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
