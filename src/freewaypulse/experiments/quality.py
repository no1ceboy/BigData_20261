"""Data quality and carry-forward recovery experiment runner (Task E01).

Implements ``python -m freewaypulse.experiments.quality --config <experiment.json>``.
Injects deterministic synthetic defects (seed 2026) on clean readings and measures
flagging precision/recall and carry-forward recovery MAE/RMSE separately from
natural defects.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import random
from typing import Any, Dict, List, Sequence

from freewaypulse.config import ROOT


def run_quality_experiment(
    clean_speeds: Sequence[float],
    seed: int = 2026,
    defect_rate: float = 0.2,
) -> Dict[str, Any]:
    """Inject synthetic defects (negative, >120, missing) and evaluate recovery."""
    if not clean_speeds:
        raise ValueError("clean_speeds must be non-empty")
    rng = random.Random(seed)
    injected_indices: set[int] = set()
    corrupted: List[Dict[str, Any]] = []
    for idx, val in enumerate(clean_speeds):
        if idx > 0 and rng.random() < defect_rate:
            injected_indices.add(idx)
            kind = rng.choice(["missing", "negative", "high"])
            obs = None if kind == "missing" else (-5.0 if kind == "negative" else 150.0)
            corrupted.append({"idx": idx, "true": val, "observed": obs, "kind": kind})
        else:
            corrupted.append({"idx": idx, "true": val, "observed": val, "kind": "clean"})

    tp = fp = fn = 0
    recovery_errors: List[float] = []
    last_valid: float | None = None
    last_valid_idx: int | None = None

    for item in corrupted:
        obs = item["observed"]
        flagged = obs is None or obs < 0 or obs > 120
        is_defect = item["idx"] in injected_indices
        if flagged and is_defect:
            tp += 1
        elif flagged and not is_defect:
            fp += 1
        elif not flagged and is_defect:
            fn += 1

        if not flagged and obs is not None:
            last_valid = float(obs)
            last_valid_idx = item["idx"]
        elif item["kind"] == "missing" and last_valid is not None and last_valid_idx == item["idx"] - 1:
            # Causal carry-forward max age = 1 interval (5 min)
            recovery_errors.append(abs(item["true"] - last_valid))

    precision = tp / (tp + fp) if (tp + fp) > 0 else None
    recall = tp / (tp + fn) if (tp + fn) > 0 else None
    mae = (sum(recovery_errors) / len(recovery_errors)) if recovery_errors else None
    rmse = math.sqrt(sum(e ** 2 for e in recovery_errors) / len(recovery_errors)) if recovery_errors else None

    return {
        "task_id": "E01",
        "seed": seed,
        "sample_count": len(clean_speeds),
        "injected_defect_count": len(injected_indices),
        "flag_precision": precision,
        "flag_recall": recall,
        "carry_forward_recovered_count": len(recovery_errors),
        "carry_forward_mae": mae,
        "carry_forward_rmse": rmse,
    }


def _resolve(path_str: str) -> Path:
    p = Path(path_str)
    return p if p.is_absolute() else (ROOT / p).resolve()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="E01 Data Quality Experiment Runner")
    parser.add_argument("--config", type=Path, required=True, help="Path to experiment JSON config")
    args = parser.parse_args(argv)
    cfg = json.loads(args.config.read_text(encoding="utf-8-sig"))
    speeds = cfg.get("clean_speeds", [60.0, 58.0, 55.0, 54.0, 52.0, 50.0, 48.0, 51.0, 55.0, 59.0])
    result = run_quality_experiment(
        speeds,
        seed=int(cfg.get("seed", 2026)),
        defect_rate=float(cfg.get("defect_rate", 0.2)),
    )
    report_dir = _resolve(cfg.get("report_dir", "reports/E01"))
    report_dir.mkdir(parents=True, exist_ok=True)
    manifest = {
        "task_id": "E01",
        "run_id": f"e01-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}",
        "status": "complete",
        "output_refs": [str(report_dir / "results.json")],
    }
    (report_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    (report_dir / "results.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
