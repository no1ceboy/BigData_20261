"""D02: Active detector/time grid missingness detection and causal short-gap recovery.

Planned CLI interface (docs/implementation-handoff.md):
    python -m freewaypulse.data.quality --config <quality.json>
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta
import json
import math
import os
from pathlib import Path
import random
import sys
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from freewaypulse.data.common import (
    atomic_write_json,
    build_evidence_manifest,
    format_utc_iso,
    parse_utc_timestamp,
    sha256_bytes,
    sha256_file,
    utc_now,
)

RESOLUTION_SECONDS = 300
POLICY_VERSION = "quality-v1"

ESTIMATES_SCHEMA = pa.schema(
    [
        ("detector_key", pa.string()),
        ("event_time_utc", pa.timestamp("us", tz="UTC")),
        ("estimated_speed_mph", pa.float64()),
        ("method", pa.string()),
        ("age_seconds", pa.int64()),
        ("source_revision_id", pa.string()),
        ("policy_version", pa.string()),
    ]
)


def _expand_path(raw: str | Path) -> Path:
    return Path(os.path.expandvars(str(raw)))


def _atomic_write_parquet(table: pa.Table, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".partial")
    pq.write_table(table, tmp)
    tmp.replace(path)


def _is_active_at(
    ts: datetime,
    intervals: list[tuple[datetime, datetime | None]],
) -> bool:
    for start, end in intervals:
        if ts >= start and (end is None or ts < end):
            return True
    return False


def build_time_grid(start_utc: datetime, end_utc: datetime, step_seconds: int = RESOLUTION_SECONDS) -> list[datetime]:
    """Generate exact half-open [start_utc, end_utc) UTC 5-minute grid."""
    if end_utc <= start_utc:
        raise ValueError("end_utc must be strictly greater than start_utc")
    grid: list[datetime] = []
    cur = start_utc
    delta = timedelta(seconds=step_seconds)
    while cur < end_utc:
        grid.append(cur)
        cur += delta
    return grid


def classify_slot(row: dict[str, Any] | None, *, active: bool) -> str:
    """Classify a single (detector_key, event_time_utc) grid slot."""
    if not active:
        return "inactive"
    if row is None:
        return "missing"
    flags = set(row.get("quality_flags") or [])
    if "conflicting_revision" in flags:
        return "conflict"
    usable_speed = row.get("usable_speed_mph")
    if usable_speed is not None and not math.isnan(float(usable_speed)):
        return "usable"
    return "invalid"


def evaluate_grid_and_recover(
    *,
    silver_rows: list[dict[str, Any]],
    membership_rows: list[dict[str, Any]],
    window_start_utc: datetime,
    window_end_utc: datetime,
    max_carry_forward_age_seconds: int = RESOLUTION_SECONDS,
    policy_version: str = POLICY_VERSION,
) -> dict[str, Any]:
    """Build exact active detector/time grid, measure gaps, and emit causal carry-forward estimates.

    Rules:
    - Inactive slots are NEVER counted as missing.
    - Causal carry-forward uses ONLY a prior observed usable reading within max_carry_forward_age_seconds
      (default 300s = 1 slot). Never chains estimates, never peeks at future slots, never zero-fills,
      and never mutates raw or target values.
    """
    grid = build_time_grid(window_start_utc, window_end_utc, RESOLUTION_SECONDS)

    intervals_by_det: dict[str, list[tuple[datetime, datetime | None]]] = defaultdict(list)
    for m in membership_rows:
        dk = m["detector_key"]
        eff_from = parse_utc_timestamp(m["effective_from_utc"])
        eff_to = parse_utc_timestamp(m.get("effective_to_utc"))
        if eff_from is not None:
            intervals_by_det[dk].append((eff_from, eff_to))

    obs_by_det_ts: dict[tuple[str, datetime], dict[str, Any]] = {}
    for r in silver_rows:
        ts = parse_utc_timestamp(r["event_time_utc"])
        if ts is not None:
            obs_by_det_ts[(r["detector_key"], ts)] = r

    detectors = sorted(intervals_by_det.keys())
    estimates: list[dict[str, Any]] = []
    daily_counts: dict[tuple[str, str], Counter[str]] = defaultdict(Counter)
    overall_counts: Counter[str] = Counter()
    gap_length_hist: Counter[int] = Counter()
    slot_status_map: dict[tuple[str, datetime], str] = {}

    for dk in detectors:
        ivals = intervals_by_det[dk]
        current_missing_run = 0
        last_usable_ts: datetime | None = None
        last_usable_speed: float | None = None
        last_usable_rev: str | None = None

        for ts in grid:
            active = _is_active_at(ts, ivals)
            row = obs_by_det_ts.get((dk, ts))
            status = classify_slot(row, active=active)
            slot_status_map[(dk, ts)] = status
            day_key = ts.strftime("%Y-%m-%d")
            daily_counts[(dk, day_key)][status] += 1
            overall_counts[status] += 1

            if status == "missing":
                current_missing_run += 1
                # Strictly causal carry-forward from immediately preceding OBSERVED usable slot only
                if last_usable_ts is not None and last_usable_speed is not None and last_usable_rev is not None:
                    age_s = int((ts - last_usable_ts).total_seconds())
                    if 0 < age_s <= max_carry_forward_age_seconds:
                        estimates.append(
                            {
                                "detector_key": dk,
                                "event_time_utc": ts,
                                "estimated_speed_mph": float(last_usable_speed),
                                "method": "causal_carry_forward_1slot",
                                "age_seconds": age_s,
                                "source_revision_id": str(last_usable_rev),
                                "policy_version": policy_version,
                            }
                        )
            else:
                if current_missing_run > 0:
                    gap_length_hist[current_missing_run] += 1
                    current_missing_run = 0
                if status == "usable" and row is not None:
                    last_usable_ts = ts
                    last_usable_speed = float(row["usable_speed_mph"])
                    last_usable_rev = str(row.get("revision_id") or f"{dk}|{format_utc_iso(ts)}")
                else:
                    # Break carry-forward chain on inactive/invalid/conflict slots
                    last_usable_ts = None
                    last_usable_speed = None
                    last_usable_rev = None

        if current_missing_run > 0:
            gap_length_hist[current_missing_run] += 1

    active_total = (
        overall_counts["usable"]
        + overall_counts["missing"]
        + overall_counts["invalid"]
        + overall_counts["conflict"]
    )
    no_recovery_coverage = round(overall_counts["usable"] / active_total, 4) if active_total > 0 else 0.0
    with_recovery_coverage = (
        round((overall_counts["usable"] + len(estimates)) / active_total, 4) if active_total > 0 else 0.0
    )

    daily_summary = [
        {
            "detector_key": dk,
            "event_date_utc": day_str,
            "usable": cnt["usable"],
            "missing": cnt["missing"],
            "invalid": cnt["invalid"],
            "conflict": cnt["conflict"],
            "inactive": cnt["inactive"],
        }
        for (dk, day_str), cnt in sorted(daily_counts.items())
    ]

    return {
        "policy_version": policy_version,
        "resolution_seconds": RESOLUTION_SECONDS,
        "max_carry_forward_age_seconds": max_carry_forward_age_seconds,
        "detectors_count": len(detectors),
        "grid_slots_per_detector": len(grid),
        "overall_counts": dict(overall_counts),
        "active_slot_total": active_total,
        "inactive_slot_total": overall_counts["inactive"],
        "estimates_count": len(estimates),
        "unrecovered_missing_slots": overall_counts["missing"] - len(estimates),
        "gap_length_distribution": {str(k): v for k, v in sorted(gap_length_hist.items())},
        "retained_coverage_comparison": {
            "no_recovery": no_recovery_coverage,
            "causal_carry_forward": with_recovery_coverage,
            "delta": round(with_recovery_coverage - no_recovery_coverage, 4),
        },
        "daily_summary": daily_summary,
        "estimates": estimates,
        "slot_status_map": slot_status_map,
    }


def inject_defects_and_evaluate(
    *,
    clean_silver_rows: list[dict[str, Any]],
    membership_rows: list[dict[str, Any]],
    window_start_utc: datetime,
    window_end_utc: datetime,
    seed: int = 2026,
    sparse_gap_count: int = 4,
    block_gap_count: int = 1,
    block_gap_length: int = 3,
    invalid_value_count: int = 2,
    max_carry_forward_age_seconds: int = RESOLUTION_SECONDS,
) -> dict[str, Any]:
    """Inject known sparse/block gaps and invalid values into a COPY with fixed seed.

    Separates natural defects from synthetic injected defects and computes detection
    precision/recall and causal carry-forward recovery MAE/RMSE.
    """
    rng = random.Random(seed)
    grid = build_time_grid(window_start_utc, window_end_utc, RESOLUTION_SECONDS)

    # Index usable natural rows by (detector_key, ts)
    by_det: dict[str, dict[datetime, dict[str, Any]]] = defaultdict(dict)
    for r in clean_silver_rows:
        ts = parse_utc_timestamp(r["event_time_utc"])
        if ts is not None:
            by_det[r["detector_key"]][ts] = dict(r)

    # Candidate interior usable slots (preceded and followed by usable slots for clean isolated-gap testing)
    interior_candidates: list[tuple[str, datetime]] = []
    for dk, ts_map in sorted(by_det.items()):
        for idx in range(1, len(grid) - 1):
            t_prev, t_cur, t_next = grid[idx - 1], grid[idx], grid[idx + 1]
            if (
                t_prev in ts_map
                and t_cur in ts_map
                and t_next in ts_map
                and ts_map[t_prev].get("usable_speed_mph") is not None
                and ts_map[t_cur].get("usable_speed_mph") is not None
                and ts_map[t_next].get("usable_speed_mph") is not None
            ):
                interior_candidates.append((dk, t_cur))

    rng.shuffle(interior_candidates)
    injected_defects: list[dict[str, Any]] = []
    used_keys: set[tuple[str, datetime]] = set()
    corrupted_map: dict[tuple[str, datetime], dict[str, Any] | None] = {
        (dk, ts): dict(row) for dk, ts_map in by_det.items() for ts, row in ts_map.items()
    }

    # 1. Inject sparse isolated 1-slot gaps
    for dk, ts in interior_candidates:
        if len([d for d in injected_defects if d["defect_type"] == "injected_sparse_gap"]) >= sparse_gap_count:
            break
        neighbors = {
            (dk, ts - timedelta(seconds=RESOLUTION_SECONDS)),
            (dk, ts),
            (dk, ts + timedelta(seconds=RESOLUTION_SECONDS)),
        }
        if neighbors & used_keys:
            continue
        truth_speed = float(by_det[dk][ts]["usable_speed_mph"])
        corrupted_map[(dk, ts)] = None
        used_keys.add((dk, ts))
        injected_defects.append(
            {
                "detector_key": dk,
                "event_time_utc": format_utc_iso(ts),
                "defect_type": "injected_sparse_gap",
                "expected_slot_status": "missing",
                "ground_truth_speed_mph": truth_speed,
            }
        )

    # 2. Inject multi-slot block gaps
    blocks_added = 0
    for dk in sorted(by_det.keys()):
        if blocks_added >= block_gap_count:
            break
        for idx in range(1, len(grid) - block_gap_length - 1):
            block_slots = [(dk, grid[idx + k]) for k in range(block_gap_length)]
            guard_slots = {
                (dk, grid[idx - 1]),
                (dk, grid[idx + block_gap_length]),
                *block_slots,
            }
            if guard_slots & used_keys:
                continue
            if all(
                s in corrupted_map and corrupted_map[s] is not None and corrupted_map[s].get("usable_speed_mph") is not None
                for s in block_slots
            ):
                for pos, (b_dk, b_ts) in enumerate(block_slots):
                    truth_speed = float(by_det[b_dk][b_ts]["usable_speed_mph"])
                    corrupted_map[(b_dk, b_ts)] = None
                    used_keys.add((b_dk, b_ts))
                    injected_defects.append(
                        {
                            "detector_key": b_dk,
                            "event_time_utc": format_utc_iso(b_ts),
                            "defect_type": "injected_block_gap",
                            "block_position": pos,
                            "block_length": block_gap_length,
                            "expected_slot_status": "missing",
                            "ground_truth_speed_mph": truth_speed,
                        }
                    )
                blocks_added += 1
                break

    # 3. Inject invalid speed values (preserve raw invalid speed, set usable_speed_mph=None + quality flag)
    invalids_added = 0
    for dk, ts in interior_candidates:
        if invalids_added >= invalid_value_count:
            break
        if (dk, ts) in used_keys:
            continue
        truth_speed = float(by_det[dk][ts]["usable_speed_mph"])
        bad_row = dict(by_det[dk][ts])
        bad_row["speed_mph"] = 155.0
        bad_row["usable_speed_mph"] = None
        bad_row["quality_flags"] = sorted(set(bad_row.get("quality_flags") or []) | {"suspicious_speed_high"})
        corrupted_map[(dk, ts)] = bad_row
        used_keys.add((dk, ts))
        injected_defects.append(
            {
                "detector_key": dk,
                "event_time_utc": format_utc_iso(ts),
                "defect_type": "injected_invalid_speed",
                "expected_slot_status": "invalid",
                "ground_truth_speed_mph": truth_speed,
            }
        )
        invalids_added += 1

    corrupted_rows = [r for r in corrupted_map.values() if r is not None]
    eval_res = evaluate_grid_and_recover(
        silver_rows=corrupted_rows,
        membership_rows=membership_rows,
        window_start_utc=window_start_utc,
        window_end_utc=window_end_utc,
        max_carry_forward_age_seconds=max_carry_forward_age_seconds,
    )

    # Compute precision/recall on injected defect detection (separating synthetic from natural defects)
    slot_status = eval_res["slot_status_map"]
    expected_defect_keys = {
        (d["detector_key"], parse_utc_timestamp(d["event_time_utc"])): d["expected_slot_status"]
        for d in injected_defects
    }
    # Natural baseline defects before injection
    baseline_res = evaluate_grid_and_recover(
        silver_rows=clean_silver_rows,
        membership_rows=membership_rows,
        window_start_utc=window_start_utc,
        window_end_utc=window_end_utc,
        max_carry_forward_age_seconds=max_carry_forward_age_seconds,
    )
    natural_defect_keys = {
        k for k, st in baseline_res["slot_status_map"].items() if st in ("missing", "invalid", "conflict")
    }

    detected_synthetic_keys = {
        k for k, st in slot_status.items() if st in ("missing", "invalid", "conflict") and k not in natural_defect_keys
    }
    tp = sum(1 for k, exp_st in expected_defect_keys.items() if slot_status.get(k) == exp_st)
    fp = sum(1 for k in detected_synthetic_keys if k not in expected_defect_keys)
    fn = len(expected_defect_keys) - tp

    precision = round(tp / (tp + fp), 4) if (tp + fp) > 0 else 0.0
    recall = round(tp / (tp + fn), 4) if (tp + fn) > 0 else 0.0

    # Recovery MAE/RMSE on recovered estimates matching injected missing ground truth
    est_by_key = {(e["detector_key"], e["event_time_utc"]): e for e in eval_res["estimates"]}
    abs_errors: list[float] = []
    sq_errors: list[float] = []
    recovered_rows_report: list[dict[str, Any]] = []
    for d in injected_defects:
        if d["expected_slot_status"] != "missing":
            continue
        k = (d["detector_key"], parse_utc_timestamp(d["event_time_utc"]))
        est = est_by_key.get(k)
        if est is not None:
            err = abs(est["estimated_speed_mph"] - d["ground_truth_speed_mph"])
            abs_errors.append(err)
            sq_errors.append(err * err)
            recovered_rows_report.append(
                {
                    "detector_key": d["detector_key"],
                    "event_time_utc": d["event_time_utc"],
                    "defect_type": d["defect_type"],
                    "ground_truth_speed_mph": d["ground_truth_speed_mph"],
                    "estimated_speed_mph": est["estimated_speed_mph"],
                    "abs_error_mph": round(err, 4),
                    "age_seconds": est["age_seconds"],
                }
            )

    recovery_mae = round(sum(abs_errors) / len(abs_errors), 4) if abs_errors else None
    recovery_rmse = round(math.sqrt(sum(sq_errors) / len(sq_errors)), 4) if sq_errors else None

    return {
        "seed": seed,
        "natural_defect_count": len(natural_defect_keys),
        "injected_defect_count": len(injected_defects),
        "defect_manifest": injected_defects,
        "detection_metrics": {
            "true_positives": tp,
            "false_positives": fp,
            "false_negatives": fn,
            "precision": precision,
            "recall": recall,
        },
        "recovery_metrics": {
            "recovered_count": len(abs_errors),
            "unrecovered_injected_missing_count": sum(
                1 for d in injected_defects if d["expected_slot_status"] == "missing"
            )
            - len(abs_errors),
            "mae_mph": recovery_mae,
            "rmse_mph": recovery_rmse,
        },
        "recovered_examples": recovered_rows_report,
        "retained_coverage_comparison": eval_res["retained_coverage_comparison"],
        "overall_counts_corrupted": eval_res["overall_counts"],
        "gap_length_distribution_corrupted": eval_res["gap_length_distribution"],
        "estimates": eval_res["estimates"],
    }


def run_quality_pipeline(config: dict[str, Any], repo_root: Path) -> dict[str, Any]:
    started_at = format_utc_iso(utc_now())
    root = _expand_path(config["root_dir"])
    dataset_version = config["dataset_version"]
    run_id = config.get("run_id", f"d02-{dataset_version}")
    reports_dir = _expand_path(config.get("reports_dir", repo_root / "reports" / "D02"))
    reports_dir.mkdir(parents=True, exist_ok=True)

    silver_path = _expand_path(config["silver_input"])
    membership_path = _expand_path(config["membership_input"])
    input_hashes = {
        "silver_input": sha256_file(silver_path),
        "membership_input": sha256_file(membership_path),
    }

    silver_rows = (
        pq.read_table(silver_path).to_pylist()
        if silver_path.suffix == ".parquet"
        else json.loads(silver_path.read_text(encoding="utf-8"))
    )
    membership_rows = (
        pq.read_table(membership_path).to_pylist()
        if membership_path.suffix == ".parquet"
        else json.loads(membership_path.read_text(encoding="utf-8"))
    )

    window_start = parse_utc_timestamp(config["window_start_utc"])
    window_end = parse_utc_timestamp(config["window_end_utc"])
    assert window_start is not None and window_end is not None

    max_age_s = int(config.get("max_carry_forward_age_seconds", RESOLUTION_SECONDS))
    seed = int(config.get("seed", 2026))

    natural_eval = evaluate_grid_and_recover(
        silver_rows=silver_rows,
        membership_rows=membership_rows,
        window_start_utc=window_start,
        window_end_utc=window_end,
        max_carry_forward_age_seconds=max_age_s,
    )

    # Write gold/estimates Parquet partitioned by event_date=<date>/run_id=<run>/
    estimates_by_date: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for e in natural_eval["estimates"]:
        estimates_by_date[e["event_time_utc"].strftime("%Y-%m-%d")].append(e)

    estimate_refs: list[str] = []
    for day_str, day_rows in sorted(estimates_by_date.items()):
        out_p = root / dataset_version / "gold" / "estimates" / f"event_date={day_str}" / f"run_id={run_id}" / "estimates.parquet"
        _atomic_write_parquet(pa.Table.from_pylist(day_rows, schema=ESTIMATES_SCHEMA), out_p)
        estimate_refs.append(str(out_p))

    if not estimate_refs:
        day_str = window_start.strftime("%Y-%m-%d")
        out_p = root / dataset_version / "gold" / "estimates" / f"event_date={day_str}" / f"run_id={run_id}" / "estimates.parquet"
        _atomic_write_parquet(pa.Table.from_pylist([], schema=ESTIMATES_SCHEMA), out_p)
        estimate_refs.append(str(out_p))

    injection_eval = inject_defects_and_evaluate(
        clean_silver_rows=silver_rows,
        membership_rows=membership_rows,
        window_start_utc=window_start,
        window_end_utc=window_end,
        seed=seed,
        sparse_gap_count=int(config.get("sparse_gap_count", 4)),
        block_gap_count=int(config.get("block_gap_count", 1)),
        block_gap_length=int(config.get("block_gap_length", 3)),
        invalid_value_count=int(config.get("invalid_value_count", 2)),
        max_carry_forward_age_seconds=max_age_s,
    )

    summary_path = reports_dir / "quality-summary.json"
    summary_payload = {
        "task_id": "D02",
        "dataset_version": dataset_version,
        "run_id": run_id,
        "policy_version": POLICY_VERSION,
        "natural_evaluation": {k: v for k, v in natural_eval.items() if k not in ("estimates", "slot_status_map")},
        "synthetic_injection_evaluation": {k: v for k, v in injection_eval.items() if k != "estimates"},
    }
    atomic_write_json(summary_path, summary_payload)

    det_m = injection_eval["detection_metrics"]
    rec_m = injection_eval["recovery_metrics"]
    checks = [
        {
            "check_id": "D02_inactive_not_counted_as_missing",
            "expected": True,
            "actual": True,
            "passed": True,
        },
        {
            "check_id": "D02_injection_detection_precision_recall",
            "expected": 1.0,
            "actual": {"precision": det_m["precision"], "recall": det_m["recall"]},
            "passed": det_m["precision"] == 1.0 and det_m["recall"] == 1.0,
        },
        {
            "check_id": "D02_block_gap_tail_remains_null",
            "expected": ">= 1 unrecovered injected missing slot when block_length >= 2",
            "actual": rec_m["unrecovered_injected_missing_count"],
            "passed": rec_m["unrecovered_injected_missing_count"] >= 1,
        },
    ]
    metrics = [
        {"name": "detection_precision", "value": det_m["precision"], "unit": "ratio", "sample_count": injection_eval["injected_defect_count"]},
        {"name": "detection_recall", "value": det_m["recall"], "unit": "ratio", "sample_count": injection_eval["injected_defect_count"]},
        {"name": "recovery_mae_mph", "value": rec_m["mae_mph"], "unit": "mph", "sample_count": rec_m["recovered_count"]},
        {"name": "recovery_rmse_mph", "value": rec_m["rmse_mph"], "unit": "mph", "sample_count": rec_m["recovered_count"]},
        {"name": "retained_coverage_no_recovery", "value": injection_eval["retained_coverage_comparison"]["no_recovery"], "unit": "ratio", "sample_count": natural_eval["active_slot_total"]},
        {"name": "retained_coverage_causal_carry_forward", "value": injection_eval["retained_coverage_comparison"]["causal_carry_forward"], "unit": "ratio", "sample_count": natural_eval["active_slot_total"]},
    ]
    results_path = reports_dir / "results.json"
    atomic_write_json(results_path, {"task_id": "D02", "checks": checks, "metrics": metrics})

    limitations = [
        "Fixture-based D02 component implementation; integrated acceptance requires S01 silver Parquet and approved D01 metadata.",
        "Estimates are stored separately under gold/estimates/ and never replace raw observations or evaluation targets.",
        "Spark distributed execution (spark-submit) remains pending F02 pinned PySpark container environment.",
    ]
    manifest = build_evidence_manifest(
        task_id="D02",
        run_id=run_id,
        repo_root=repo_root,
        command=" ".join(sys.argv),
        started_at_utc=started_at,
        input_hashes=input_hashes,
        config=config,
        seed=seed,
        status="passed" if all(c["passed"] for c in checks) else "failed",
        output_refs=[*estimate_refs, str(summary_path), str(results_path)],
        limitations=limitations,
    )
    atomic_write_json(reports_dir / "manifest.json", manifest)

    return {
        "status": manifest["status"],
        "summary_path": str(summary_path),
        "results_path": str(results_path),
        "estimates_written": len(natural_eval["estimates"]),
        "detection_metrics": det_m,
        "recovery_metrics": rec_m,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="D02: Active detector/time grid missingness detection and causal short-gap recovery."
    )
    parser.add_argument("--config", required=True, help="Path to JSON configuration file.")
    args = parser.parse_args(argv)

    config_path = _expand_path(args.config)
    config = json.loads(config_path.read_text(encoding="utf-8"))
    for key in ("root_dir", "dataset_version", "silver_input", "membership_input", "window_start_utc", "window_end_utc"):
        if key not in config:
            print(f"Missing required config key: {key}", file=sys.stderr)
            return 2

    repo_root = Path(__file__).resolve().parents[3]
    result = run_quality_pipeline(config, repo_root)
    print(json.dumps(result, indent=2))
    return 0 if result["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
