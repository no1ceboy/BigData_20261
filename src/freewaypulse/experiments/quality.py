"""Data quality and carry-forward recovery experiment runner (Task E01).

Implements ``python -m freewaypulse.experiments.quality --config <experiment.json>``.
Supports both synthetic speed sequences (unit tests) and real PORTAL directory runs
(e.g. ``data/portal-i205n-2026-11/*.json.gz``). Profiles natural sensor defects
separately from deterministic synthetic defect injection (seed 2026) and evaluates
flagging precision/recall and exact-5-minute causal carry-forward recovery MAE/RMSE.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import datetime, timezone
import gzip
import hashlib
import json
import math
from pathlib import Path
import random
from typing import Any, Dict, List, Optional, Sequence, Tuple

from freewaypulse.config import ROOT

EXPECTED_INTERVAL_SECONDS = 300
EXPECTED_READINGS_PER_5MIN = 15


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
            corrupted.append({"idx": idx, "true": float(val), "observed": obs, "kind": kind})
        else:
            corrupted.append({"idx": idx, "true": float(val), "observed": float(val), "kind": "clean"})

    tp = fp = fn = 0
    by_kind_tp: Dict[str, int] = {"missing": 0, "negative": 0, "high": 0}
    by_kind_total: Dict[str, int] = {"missing": 0, "negative": 0, "high": 0}
    recovery_errors: List[float] = []
    low_speed_errors: List[float] = []
    unrecovered_long_gaps = 0
    last_valid: Optional[float] = None
    last_valid_idx: Optional[int] = None

    for item in corrupted:
        obs = item["observed"]
        flagged = obs is None or obs < 0 or obs > 120
        is_defect = item["idx"] in injected_indices
        if is_defect:
            by_kind_total[item["kind"]] += 1
        if flagged and is_defect:
            tp += 1
            by_kind_tp[item["kind"]] += 1
        elif flagged and not is_defect:
            fp += 1
        elif not flagged and is_defect:
            fn += 1

        if not flagged and obs is not None:
            last_valid = float(obs)
            last_valid_idx = item["idx"]
        elif item["kind"] == "missing":
            if last_valid is not None and last_valid_idx == item["idx"] - 1:
                # Causal carry-forward max age = 1 interval (5 min)
                err = abs(item["true"] - last_valid)
                recovery_errors.append(err)
                if item["true"] < 40.0:
                    low_speed_errors.append(err)
            else:
                unrecovered_long_gaps += 1

    precision = tp / (tp + fp) if (tp + fp) > 0 else None
    recall = tp / (tp + fn) if (tp + fn) > 0 else None
    mae = round(sum(recovery_errors) / len(recovery_errors), 4) if recovery_errors else None
    rmse = (
        round(math.sqrt(sum(e ** 2 for e in recovery_errors) / len(recovery_errors)), 4)
        if recovery_errors
        else None
    )
    low_mae = round(sum(low_speed_errors) / len(low_speed_errors), 4) if low_speed_errors else None

    return {
        "task_id": "E01",
        "seed": seed,
        "defect_rate": defect_rate,
        "sample_count": len(clean_speeds),
        "injected_defect_count": len(injected_indices),
        "injected_by_kind": by_kind_total,
        "flag_precision": precision,
        "flag_recall": recall,
        "recall_by_kind": {
            k: (round(by_kind_tp[k] / by_kind_total[k], 4) if by_kind_total[k] > 0 else None)
            for k in ("missing", "negative", "high")
        },
        "carry_forward_recovered_count": len(recovery_errors),
        "unrecovered_long_gap_missing_count": unrecovered_long_gaps,
        "carry_forward_mae": mae,
        "carry_forward_rmse": rmse,
        "carry_forward_low_speed_mae": low_mae,
    }


def _iter_portal_dir_rows(portal_dir: Path, max_files: Optional[int] = None) -> Tuple[List[Path], List[Dict[str, Any]]]:
    files = sorted(portal_dir.glob("*.json.gz"))
    if not files:
        files = sorted(p for p in portal_dir.glob("*.json") if p.name not in ("detectors.json", "stations.json", "highways.json", "download-status.json", "quality-profile.json"))
    if max_files is not None and max_files > 0:
        files = files[:max_files]
    rows: List[Dict[str, Any]] = []
    for path in files:
        if path.suffix == ".gz":
            with gzip.open(path, "rt", encoding="utf-8") as fh:
                payload = json.load(fh)
        else:
            with path.open("r", encoding="utf-8") as fh:
                payload = json.load(fh)
        if isinstance(payload, list):
            rows.extend(payload)
    return files, rows


def run_portal_quality_experiment(
    portal_dir: Path,
    seed: int = 2026,
    defect_rate: float = 0.05,
    max_files: Optional[int] = None,
) -> Dict[str, Any]:
    """Profile natural PORTAL defects and evaluate synthetic fault detection & causal recovery."""
    files, raw_rows = _iter_portal_dir_rows(portal_dir, max_files=max_files)
    if not raw_rows:
        raise ValueError(f"No PORTAL traffic rows found in {portal_dir}")

    # 1. Natural defect profile (strictly separate from injected faults)
    natural_missing_speed = 0
    natural_invalid_speed = 0
    natural_incomplete_readings = 0
    natural_invalid_occupancy = 0
    natural_zero_volume = 0
    per_detector_clean: Dict[int, List[Tuple[int, float]]] = defaultdict(list)
    detectors_seen: set[int] = set()

    for row in raw_rows:
        det_id = row.get("detector_id")
        if det_id is None:
            continue
        det_int = int(det_id)
        detectors_seen.add(det_int)

        speed = row.get("speed")
        occ = row.get("occupancy")
        cr = row.get("countreadings")
        vol = row.get("volume")
        st = row.get("starttime")

        if occ is not None:
            try:
                occ_f = float(occ)
                if occ_f < 0.0 or occ_f > 100.0:
                    natural_invalid_occupancy += 1
            except (TypeError, ValueError):
                natural_invalid_occupancy += 1

        if cr is not None:
            try:
                if int(cr) < EXPECTED_READINGS_PER_5MIN:
                    natural_incomplete_readings += 1
            except (TypeError, ValueError):
                natural_incomplete_readings += 1

        if vol == 0:
            natural_zero_volume += 1

        if speed is None:
            natural_missing_speed += 1
            continue
        try:
            speed_f = float(speed)
        except (TypeError, ValueError):
            natural_invalid_speed += 1
            continue
        if speed_f < 0.0 or speed_f > 120.0:
            natural_invalid_speed += 1
            continue

        if st:
            ts = int(datetime.fromisoformat(str(st)).astimezone(timezone.utc).timestamp())
            per_detector_clean[det_int].append((ts, speed_f))

    # 2. Synthetic defect injection across clean per-detector time series (exact 300s step)
    rng = random.Random(seed)
    total_clean = 0
    tp = fp = fn = 0
    by_kind_total: Dict[str, int] = {"missing": 0, "negative": 0, "high": 0}
    by_kind_tp: Dict[str, int] = {"missing": 0, "negative": 0, "high": 0}
    recovery_errors: List[float] = []
    low_speed_errors: List[float] = []
    unrecovered_long_gap = 0

    for det_id in sorted(per_detector_clean):
        # Deduplicate timestamps per detector and sort chronologically
        ts_map: Dict[int, float] = {}
        for ts, sp in per_detector_clean[det_id]:
            if ts not in ts_map:
                ts_map[ts] = sp
        series = sorted(ts_map.items())
        total_clean += len(series)

        last_valid_ts: Optional[int] = None
        last_valid_speed: Optional[float] = None

        for idx, (ts, true_speed) in enumerate(series):
            inject = idx > 0 and rng.random() < defect_rate
            if inject:
                kind = rng.choice(["missing", "negative", "high"])
                obs: Optional[float] = None if kind == "missing" else (-5.0 if kind == "negative" else 150.0)
                by_kind_total[kind] += 1
            else:
                kind = "clean"
                obs = true_speed

            flagged = obs is None or obs < 0.0 or obs > 120.0
            if flagged and inject:
                tp += 1
                by_kind_tp[kind] += 1
            elif flagged and not inject:
                fp += 1
            elif not flagged and inject:
                fn += 1

            if not flagged and obs is not None:
                last_valid_ts = ts
                last_valid_speed = obs
            elif kind == "missing":
                # Causal 1-interval (exact 300s) carry-forward only; never across real gaps or multi-step outages
                if last_valid_speed is not None and last_valid_ts is not None and (ts - last_valid_ts) == EXPECTED_INTERVAL_SECONDS:
                    err = abs(true_speed - last_valid_speed)
                    recovery_errors.append(err)
                    if true_speed < 40.0:
                        low_speed_errors.append(err)
                else:
                    unrecovered_long_gap += 1

    injected_total = sum(by_kind_total.values())
    precision = round(tp / (tp + fp), 6) if (tp + fp) > 0 else None
    recall = round(tp / (tp + fn), 6) if (tp + fn) > 0 else None
    mae = round(sum(recovery_errors) / len(recovery_errors), 4) if recovery_errors else None
    rmse = (
        round(math.sqrt(sum(e ** 2 for e in recovery_errors) / len(recovery_errors)), 4)
        if recovery_errors
        else None
    )
    low_mae = round(sum(low_speed_errors) / len(low_speed_errors), 4) if low_speed_errors else None
    usable_before = total_clean - injected_total
    usable_after = usable_before + len(recovery_errors)

    return {
        "task_id": "E01",
        "dataset_source": str(portal_dir.relative_to(ROOT)) if portal_dir.is_relative_to(ROOT) else str(portal_dir),
        "input_file_count": len(files),
        "detectors_observed": len(detectors_seen),
        "natural_defect_profile": {
            "total_raw_rows": len(raw_rows),
            "missing_speed_rows": natural_missing_speed,
            "missing_speed_rate": round(natural_missing_speed / len(raw_rows), 6),
            "invalid_speed_rows": natural_invalid_speed,
            "incomplete_readings_rows": natural_incomplete_readings,
            "incomplete_readings_rate": round(natural_incomplete_readings / len(raw_rows), 6),
            "invalid_occupancy_rows": natural_invalid_occupancy,
            "zero_volume_rows": natural_zero_volume,
        },
        "seed": seed,
        "defect_rate": defect_rate,
        "sample_count": total_clean,
        "injected_defect_count": injected_total,
        "injected_by_kind": by_kind_total,
        "true_positives": tp,
        "false_positives": fp,
        "false_negatives": fn,
        "flag_precision": precision,
        "flag_recall": recall,
        "recall_by_kind": {
            k: (round(by_kind_tp[k] / by_kind_total[k], 6) if by_kind_total[k] > 0 else None)
            for k in ("missing", "negative", "high")
        },
        "carry_forward_recovered_count": len(recovery_errors),
        "unrecovered_long_gap_missing_count": unrecovered_long_gap,
        "carry_forward_mae": mae,
        "carry_forward_rmse": rmse,
        "carry_forward_low_speed_count": len(low_speed_errors),
        "carry_forward_low_speed_mae": low_mae,
        "coverage_before_recovery": round(usable_before / total_clean, 6) if total_clean else None,
        "coverage_after_recovery": round(usable_after / total_clean, 6) if total_clean else None,
    }


def _resolve(path_str: str) -> Path:
    p = Path(path_str)
    return p if p.is_absolute() else (ROOT / p).resolve()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="E01 Data Quality Experiment Runner")
    parser.add_argument("--config", type=Path, required=False, help="Path to experiment JSON config")
    parser.add_argument("--portal-dir", type=Path, required=False, help="Directory containing PORTAL daily .json.gz files")
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--defect-rate", type=float, default=None)
    parser.add_argument("--report-dir", type=str, default=None)
    args = parser.parse_args(argv)

    cfg: Dict[str, Any] = {}
    if args.config is not None:
        cfg = json.loads(args.config.read_text(encoding="utf-8-sig"))

    portal_dir_arg = args.portal_dir or (Path(cfg["portal_dir"]) if cfg.get("portal_dir") else None)
    seed = args.seed if args.seed is not None else int(cfg.get("seed", 2026))
    report_dir = _resolve(args.report_dir or cfg.get("report_dir", "reports/E01"))

    if portal_dir_arg is not None:
        portal_dir = _resolve(str(portal_dir_arg))
        defect_rate = args.defect_rate if args.defect_rate is not None else float(cfg.get("defect_rate", 0.05))
        max_files = cfg.get("max_files")
        result = run_portal_quality_experiment(
            portal_dir,
            seed=seed,
            defect_rate=defect_rate,
            max_files=int(max_files) if max_files is not None else None,
        )
    else:
        speeds = cfg.get("clean_speeds", [60.0, 58.0, 55.0, 54.0, 52.0, 50.0, 48.0, 51.0, 55.0, 59.0])
        defect_rate = args.defect_rate if args.defect_rate is not None else float(cfg.get("defect_rate", 0.2))
        result = run_quality_experiment(speeds, seed=seed, defect_rate=defect_rate)

    report_dir.mkdir(parents=True, exist_ok=True)
    results_path = report_dir / "results.json"
    results_text = json.dumps(result, indent=2)
    results_path.write_text(results_text, encoding="utf-8")
    result_sha = hashlib.sha256(results_text.encode("utf-8")).hexdigest()

    manifest = {
        "task_id": "E01",
        "run_id": f"e01-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}",
        "status": "complete",
        "seed": seed,
        "defect_rate": defect_rate,
        "results_sha256": result_sha,
        "output_refs": [str(results_path.relative_to(ROOT)) if results_path.is_relative_to(ROOT) else str(results_path)],
    }
    (report_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
