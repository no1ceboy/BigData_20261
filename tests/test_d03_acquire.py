"""Mocked unit tests for Task D03 (resumable acquisition, checksums, revisions, and approval gates)."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import unittest

from freewaypulse.data.acquire import (
    filter_and_deduplicate_traffic_bounds,
    main as acquire_main,
    run_acquisition,
    validate_traffic_payload,
)
from freewaypulse.data.common import sha256_bytes


def _ok_resp(url: str, body: bytes) -> dict:
    return {
        "url": url,
        "status": 200,
        "bytes": len(body),
        "sha256": sha256_bytes(body),
        "retrieved_at_utc": "2026-12-07T12:00:00Z",
        "elapsed_seconds": 0.1,
        "retries": 0,
        "body": body,
    }


SAMPLE_TRAFFIC_V1 = json.dumps(
    [
        {
            "id": 1001,
            "detector_id": 100909,
            "starttime": "2026-06-01T00:00:00-07:00",
            "resolution": "00:05:00",
            "speed": 61.5,
            "occupancy": 2.1,
            "volume": 20,
            "countreadings": 15,
            "unknown_extra_field": "preserve_me",
        }
    ]
).encode("utf-8")

SAMPLE_TRAFFIC_V2_CHANGED = json.dumps(
    [
        {
            "id": 1001,
            "detector_id": 100909,
            "starttime": "2026-06-01T00:00:00-07:00",
            "resolution": "00:05:00",
            "speed": 58.0,
            "occupancy": 3.4,
            "volume": 22,
            "countreadings": 15,
        }
    ]
).encode("utf-8")

SAMPLE_WEATHER_CSV = (
    "station,valid,lon,lat,tmpf,sknt,vsby,p01i,wxcodes\n"
    "PDX,2026-06-01 00:53,-122.6003,45.5908,65.0,8.0,10.0,0.00,M\n"
).encode("utf-8")


class D03AcquisitionTest(unittest.TestCase):
    def _base_config(self, root: Path, *, approved: bool = True) -> dict:
        return {
            "approval": {
                "approved": approved,
                "approved_by": "Project Lead" if approved else "",
                "provider_basis": "Documented read-only PORTAL + IEM ASOS disclaimer",
                "storage_budget_gb": 50 if approved else 0,
            },
            "root_dir": str(root / "storage"),
            "dataset_version": "test-d03-v1",
            "acquisition_id": "acq-test",
            "metadata_version": "d01-v2",
            "reports_dir": str(root / "reports"),
            "start_date": "2026-06-01",
            "end_date": "2026-06-01",
            "resolution": "00:05:00",
            "corridors": [{"name": "I205N", "highway_id": 3}],
            "weather_stations": ["PDX"],
        }

    def test_approval_gate_blocks_unapproved_live_cli(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg_p = root / "unapproved.json"
            cfg_p.write_text(json.dumps(self._base_config(root, approved=False)), encoding="utf-8")
            # Live CLI (fetcher=None) MUST refuse unapproved acquisition with exit code 3
            rc = acquire_main(["--config", str(cfg_p), "--resume"])
            self.assertEqual(rc, 3)

    def test_truncated_unknown_envelope_and_retry_exhaustion_never_count_complete(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = self._base_config(root)

            # 1. Truncated JSON
            def truncated_fetcher(url: str, timeout: float, max_retries: int) -> dict:
                if "asos.py" in url:
                    return _ok_resp(url, SAMPLE_WEATHER_CSV)
                return _ok_resp(url, b'[{"id": 1, "detector_id": 100909')

            res = run_acquisition(cfg, root, resume=True, fetcher=truncated_fetcher)
            self.assertFalse(res["all_passed"])
            self.assertEqual(res["summary"]["failed_chunks"], 1)
            self.assertEqual(res["summary"]["completed_chunks"], 1)  # weather succeeded, traffic failed

            # 2. Unknown envelope (JSON object instead of list)
            def envelope_fetcher(url: str, timeout: float, max_retries: int) -> dict:
                if "asos.py" in url:
                    return _ok_resp(url, SAMPLE_WEATHER_CSV)
                return _ok_resp(url, b'{"error": "rate limit exceeded"}')

            res2 = run_acquisition(cfg, root, resume=True, fetcher=envelope_fetcher)
            self.assertFalse(res2["all_passed"])
            self.assertEqual(res2["summary"]["failed_chunks"], 1)

            # 3. Retry exhaustion (network error)
            def failing_fetcher(url: str, timeout: float, max_retries: int) -> dict:
                raise RuntimeError("GET failed after 4 attempt(s): HTTP 503")

            res3 = run_acquisition(cfg, root, resume=True, fetcher=failing_fetcher)
            self.assertFalse(res3["all_passed"])
            self.assertGreaterEqual(res3["summary"]["failed_chunks"], 1)

    def test_resume_verifies_checksum_detects_mismatch_and_preserves_changed_bytes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cfg = self._base_config(root)
            calls: list[str] = []

            def good_fetcher(url: str, timeout: float, max_retries: int) -> dict:
                calls.append(url)
                if "asos.py" in url:
                    return _ok_resp(url, SAMPLE_WEATHER_CSV)
                return _ok_resp(url, SAMPLE_TRAFFIC_V1)

            # Run 1: downloads traffic + weather (2 calls)
            res1 = run_acquisition(cfg, root, resume=True, fetcher=good_fetcher)
            self.assertTrue(res1["all_passed"])
            self.assertEqual(len(calls), 2)
            self.assertEqual(res1["summary"]["completed_chunks"], 2)

            # Verify sealed split/exposure manifest created without exposing held-out distributions
            split_m = json.loads((root / "reports" / "split-exposure-manifest.json").read_text(encoding="utf-8"))
            self.assertTrue(split_m["sealed_evaluation_targets"])
            self.assertFalse(split_m["held_out_target_distribution_exposed"])

            # Run 2 (--resume): verifies checksums and makes ZERO new requests
            res2 = run_acquisition(cfg, root, resume=True, fetcher=good_fetcher)
            self.assertTrue(res2["all_passed"])
            self.assertEqual(len(calls), 2)
            self.assertEqual(res2["summary"]["reused_chunks"], 2)

            # Run 3: re-acquire with CHANGED bytes -> preserves original + saves .rev2 separately
            def changed_fetcher(url: str, timeout: float, max_retries: int) -> dict:
                if "asos.py" in url:
                    return _ok_resp(url, SAMPLE_WEATHER_CSV)
                return _ok_resp(url, SAMPLE_TRAFFIC_V2_CHANGED)

            res3 = run_acquisition(cfg, root, resume=True, fetcher=changed_fetcher, reacquire_completed=True)
            self.assertFalse(res3["all_passed"])
            self.assertEqual(res3["summary"]["conflicting_revisions"], 1)
            raw_dir = root / "storage" / "test-d03-v1" / "raw" / "acquisition_id=acq-test"
            self.assertEqual((raw_dir / "traffic_I205N_2026-06-01.json").read_bytes(), SAMPLE_TRAFFIC_V1)
            self.assertEqual((raw_dir / "traffic_I205N_2026-06-01.rev2.json").read_bytes(), SAMPLE_TRAFFIC_V2_CHANGED)

            # Run 4: corrupt file on disk -> --resume detects checksum_mismatch and refuses silent overwrite
            cfg_corrupt = self._base_config(root)
            cfg_corrupt["acquisition_id"] = "acq-corrupt"
            res_ok = run_acquisition(cfg_corrupt, root, resume=True, fetcher=good_fetcher)
            self.assertTrue(res_ok["all_passed"])
            corrupt_path = (
                root / "storage" / "test-d03-v1" / "raw" / "acquisition_id=acq-corrupt" / "traffic_I205N_2026-06-01.json"
            )
            corrupt_path.write_bytes(b"[]")
            res_mismatch = run_acquisition(cfg_corrupt, root, resume=True, fetcher=good_fetcher)
            self.assertFalse(res_mismatch["all_passed"])
            self.assertEqual(res_mismatch["summary"]["checksum_mismatches"], 1)

    def test_validate_rejects_missing_offset_and_boundary_deduplication(self) -> None:
        bad_no_offset = json.dumps(
            [{"id": 1, "detector_id": 100, "starttime": "2026-06-01T00:00:00", "resolution": "00:05:00"}]
        ).encode("utf-8")
        with self.assertRaises(ValueError):
            validate_traffic_payload(bad_no_offset)

        rows = [
            {"id": 1, "detector_id": 100, "starttime": "2026-06-01T00:00:00-07:00", "speed": 60.0},
            {"id": 1, "detector_id": 100, "starttime": "2026-06-01T00:00:00-07:00", "speed": 60.0},  # exact dup
            {"id": 2, "detector_id": 100, "starttime": "2026-06-02T00:00:00-07:00", "speed": 55.0},  # out of [start, end)
        ]
        kept, stats = filter_and_deduplicate_traffic_bounds(
            rows,
            utc_start=datetime(2026, 6, 1, 7, 0, tzinfo=timezone.utc),
            utc_end_exclusive=datetime(2026, 6, 2, 7, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(len(kept), 1)
        self.assertEqual(stats["exact_boundary_duplicates_removed"], 1)
        self.assertEqual(stats["out_of_bounds_excluded"], 1)


if __name__ == "__main__":
    unittest.main()
