"""Tests for I02 small vertical-slice end-to-end integration."""

import json
from pathlib import Path

from freewaypulse.integration import main as integration_main, run_vertical_slice

FIXTURE_DIR = Path(__file__).resolve().parent / "fixtures" / "portal_v1"


def test_i02_vertical_slice_matches_expected_oracle():
    result = run_vertical_slice(
        cases_path=FIXTURE_DIR / "cases.json",
        metadata_path=FIXTURE_DIR / "metadata.json",
        expected_path=FIXTURE_DIR / "expected.json",
    )
    assert result["passed"], result["failed_checks"]
    assert result["stage_counts"]["raw_rows"] == 20
    assert result["stage_counts"]["unique_revisions"] == 19
    assert result["stage_counts"]["unique_logical_events"] == 18


def test_i02_cli_writes_reports(tmp_path):
    report_dir = tmp_path / "reports" / "I02"
    cfg = tmp_path / "slice.json"
    cfg.write_text(json.dumps({"report_dir": str(report_dir)}), encoding="utf-8")
    rc = integration_main(["--config", str(cfg)])
    assert rc == 0
    assert (report_dir / "manifest.json").is_file()
    assert (report_dir / "results.json").is_file()
