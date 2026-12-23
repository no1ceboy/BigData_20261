"""Tests for E01, E02, and E03 experiment runners."""

import json
import pytest

from freewaypulse.experiments.quality import main as e01_main, run_quality_experiment
from freewaypulse.experiments.spark import (
    completeness_weighted_mean,
    main as e02_main,
    pivot_unpivot_quality_counts,
)
from freewaypulse.experiments.system import main as e03_main, run_system_experiment


def test_e01_quality_experiment_flags_and_carry_forward(tmp_path):
    res = run_quality_experiment([60.0, 58.0, 56.0, 54.0, 52.0, 50.0, 48.0, 46.0, 44.0, 42.0], seed=2026, defect_rate=0.3)
    assert res["flag_precision"] == 1.0
    assert res["flag_recall"] == 1.0
    cfg = tmp_path / "e01.json"
    cfg.write_text(json.dumps({"report_dir": str(tmp_path / "r1")}), encoding="utf-8")
    assert e01_main(["--config", str(cfg)]) == 0
    assert (tmp_path / "r1" / "results.json").is_file()


def test_e02_completeness_weighted_mean_and_pivot(tmp_path):
    events = [
        {"detector_key": "d1", "event_time_utc": "2026-11-02T08:00:00Z", "usable_speed_mph": 60.0, "countreadings": 15, "expected_readings": 15, "quality_flags": []},
        {"detector_key": "d2", "event_time_utc": "2026-11-02T08:00:00Z", "usable_speed_mph": 30.0, "countreadings": 5, "expected_readings": 15, "quality_flags": ["incomplete_readings"]},
    ]
    # weights: 1.0 and 1/3 -> (60*1 + 30*(1/3)) / (4/3) = 70 / (4/3) = 52.5
    mean_val = completeness_weighted_mean(events)
    assert mean_val == pytest.approx(52.5)
    piv = pivot_unpivot_quality_counts(events)
    assert piv["d1|2026-11-02"]["usable"] == 1
    assert piv["d2|2026-11-02"]["usable"] == 1
    cfg = tmp_path / "e02.json"
    cfg.write_text(json.dumps({"report_dir": str(tmp_path / "r2")}), encoding="utf-8")
    assert e02_main(["--config", str(cfg)]) == 0


def test_e03_system_reconciliation_and_conflict_detection(tmp_path):
    res = run_system_experiment()
    assert res["passed"] is True
    assert res["final_mean_speed_mph"] == 48.0
    cfg = tmp_path / "e03.json"
    cfg.write_text(json.dumps({"report_dir": str(tmp_path / "r3")}), encoding="utf-8")
    assert e03_main(["--config", str(cfg)]) == 0
