"""Unit and regression tests for Task D01 (metadata versioning, eligibility, and weather feasibility)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
import unittest

import pyarrow.parquet as pq

from freewaypulse.data.common import canonical_portal_json_v1
from freewaypulse.data.metadata import main as metadata_main
from freewaypulse.data.weather import (
    evaluate_weather_pilot,
    haversine_km,
    main as weather_main,
    normalize_asos_csv_row,
    select_asof_weather,
)


def _write_json(path: Path, obj: object) -> None:
    path.write_text(json.dumps(obj, indent=2), encoding="utf-8")


class D01MetadataAndWeatherTest(unittest.TestCase):
    def test_canonical_portal_json_v1_matches_f01_fixture(self) -> None:
        fixture_path = Path(__file__).parent / "fixtures" / "portal_v1" / "f01_identity.json"
        fixture = json.loads(fixture_path.read_text(encoding="utf-8"))
        for case in fixture["vectors"]:
            actual = canonical_portal_json_v1(case["raw"])
            self.assertEqual(actual, case["canonical_utf8"].encode("utf-8"))

    def test_metadata_map_only_vs_true_source_view_and_no_extrapolation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw_in = root / "inputs"
            raw_in.mkdir()

            _write_json(raw_in / "highways.json", [{"highwayid": 3, "highwayname": "I-205", "direction": "NORTH"}])
            _write_json(raw_in / "stations.json", {"type": "FeatureCollection", "features": []})
            _write_json(
                raw_in / "stationlist.json",
                {
                    "type": "FeatureCollection",
                    "crs": {"type": "name", "properties": {"name": "EPSG:4326"}},
                    "features": [
                        {
                            "type": "Feature",
                            "geometry": {"type": "Point", "coordinates": [-122.56, 45.52]},
                            "properties": {
                                "stationid": 42,
                                "reference_id": "freeway_42",
                                "type": "ODOT",
                                "highway": "I-205",
                                "direction": "NB",
                                "start_date": "2026-01-01T00:00:00Z",
                                "end_date": None,
                            },
                        },
                        {
                            "type": "Feature",
                            "geometry": {"type": "Point", "coordinates": [-122.561, 45.521]},
                            "properties": {
                                "stationid": 42,
                                "reference_id": "ramp_42",
                                "type": "ODOT ramp",
                                "highway": "I-205",
                                "direction": "NB",
                                "start_date": "2026-01-01T00:00:00Z",
                                "end_date": None,
                            },
                        },
                        {
                            "type": "Feature",
                            "geometry": {"type": "Point", "coordinates": [-122.57, 45.55]},
                            "properties": {
                                "stationid": 50,
                                "reference_id": "freeway_50",
                                "type": "ODOT",
                                "highway": "I-205",
                                "direction": "NB",
                                "start_date": "2026-01-01T00:00:00Z",
                                "end_date": None,
                            },
                        },
                    ],
                },
            )
            # Source-view evidence covers 1002 for full June-Nov window,
            # but only covers 1005 for 1 sampled day (must NOT extrapolate to June-Nov!)
            sv_path = raw_in / "source_view.json"
            _write_json(
                sv_path,
                {
                    "portal:detector:1002": {
                        "station_key": "portal:freeway:50",
                        "effective_from_utc": "2026-06-01T00:00:00Z",
                        "effective_to_utc": "2026-12-01T00:00:00Z",
                        "evidence_ref": "chart_match:det_1002_full",
                    },
                    "portal:detector:1005": {
                        "station_key": "portal:freeway:50",
                        "effective_from_utc": "2026-11-24T00:00:00Z",
                        "effective_to_utc": "2026-11-25T00:00:00Z",
                        "evidence_ref": "chart_match:det_1005_single_day",
                    },
                },
            )
            _write_json(
                raw_in / "detectors.json",
                [
                    # Colliding ramp/freeway without source-view -> uncertain, null
                    {"detectorid": 1001, "stationid": 42, "highwayid": 3, "lanenumber": 1},
                    # Genuine detector+station+interval source-view match -> source_view_matched
                    {
                        "detectorid": 1002,
                        "stationid": 50,
                        "highwayid": 3,
                        "lanenumber": 2,
                        "effective_from_utc": "2026-06-01T00:00:00Z",
                        "effective_to_utc": "2026-12-01T00:00:00Z",
                    },
                    # Map-only non-colliding candidate WITHOUT source-view -> uncertain, null, retained in map_only_candidates
                    {
                        "detectorid": 1003,
                        "stationid": 50,
                        "highwayid": 3,
                        "lanenumber": 3,
                        "effective_from_utc": "2026-06-01T00:00:00Z",
                        "effective_to_utc": "2026-12-01T00:00:00Z",
                    },
                    # Sampled single-day source-view must NOT extrapolate to 6-month interval -> uncertain, null
                    {
                        "detectorid": 1005,
                        "stationid": 50,
                        "highwayid": 3,
                        "lanenumber": 4,
                        "effective_from_utc": "2026-06-01T00:00:00Z",
                        "effective_to_utc": "2026-12-01T00:00:00Z",
                    },
                    # Overlapping intervals -> both rejected to null
                    {
                        "detectorid": 1006,
                        "stationid": 50,
                        "highwayid": 3,
                        "lanenumber": 1,
                        "effective_from_utc": "2026-06-01T00:00:00Z",
                        "effective_to_utc": "2026-08-01T00:00:00Z",
                    },
                    {
                        "detectorid": 1006,
                        "stationid": 50,
                        "highwayid": 3,
                        "lanenumber": 1,
                        "effective_from_utc": "2026-07-01T00:00:00Z",
                        "effective_to_utc": "2026-09-01T00:00:00Z",
                    },
                    # Unmapped station -> null
                    {"detectorid": 1007, "stationid": 999, "highwayid": 3, "lanenumber": 1},
                ],
            )

            cfg_path = root / "metadata.json"
            _write_json(
                cfg_path,
                {
                    "mode": "local",
                    "root_dir": str(root / "storage"),
                    "dataset_version": "test-d01",
                    "metadata_version": "v2-test",
                    "reports_dir": str(root / "reports"),
                    "target_highway_ids": [3],
                    "source_view_evidence_path": str(sv_path),
                    "inputs": {
                        "highways": str(raw_in / "highways.json"),
                        "stations": str(raw_in / "stations.json"),
                        "detectors": str(raw_in / "detectors.json"),
                        "stationlist": str(raw_in / "stationlist.json"),
                    },
                },
            )

            self.assertEqual(metadata_main(["--config", str(cfg_path)]), 0)
            meta_dir = root / "storage" / "test-d01" / "metadata" / "version=v2-test"
            stations = {r["station_key"]: r for r in pq.read_table(meta_dir / "stations.parquet").to_pylist()}
            self.assertIn("portal:freeway:42", stations)
            self.assertIn("portal:ramp:42", stations)

            detectors = pq.read_table(meta_dir / "detectors.parquet").to_pylist()
            by_det: dict[str, list[dict]] = {}
            for d in detectors:
                by_det.setdefault(d["detector_key"], []).append(d)

            # 1002 has genuine interval-covering source-view evidence
            self.assertEqual(by_det["portal:detector:1002"][0]["station_key"], "portal:freeway:50")
            self.assertEqual(by_det["portal:detector:1002"][0]["classification_status"], "source_view_matched")

            # 1001 (colliding), 1003 (map-only), 1005 (non-extrapolated sampled chart), 1006 (overlap), 1007 (unmapped)
            for dk in (
                "portal:detector:1001",
                "portal:detector:1003",
                "portal:detector:1005",
                "portal:detector:1007",
            ):
                self.assertIsNone(by_det[dk][0]["station_key"])
                self.assertEqual(by_det[dk][0]["classification_status"], "uncertain")
            for row in by_det["portal:detector:1006"]:
                self.assertIsNone(row["station_key"])
                self.assertEqual(row["classification_status"], "uncertain")

            # Map-only candidates retained separately in eligibility.json
            elig = json.loads((root / "reports" / "eligibility.json").read_text(encoding="utf-8"))
            cand_keys = {c["detector_key"] for c in elig["map_only_candidates"]}
            self.assertIn("portal:detector:1003", cand_keys)
            self.assertIn("portal:detector:1005", cand_keys)
            self.assertNotIn("portal:detector:1002", cand_keys)
            self.assertEqual(pq.read_table(meta_dir / "edges.parquet").num_rows, 0)

    def test_metadata_active_dates_bounds_distinct_station_intervals_and_undeclared_crs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw_in = root / "inputs"
            raw_in.mkdir()

            _write_json(raw_in / "highways.json", [{"highwayid": 3, "highwayname": "I-205", "direction": "NORTH"}])
            # Undeclared projected geometry in stationmetadata must NEVER populate lon/lat
            _write_json(
                raw_in / "stations.json",
                {
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "type": "Feature",
                            "geometry": {"type": "Point", "coordinates": [-13640000.0, 5710000.0]},
                            "properties": {"stationid": 60, "milepost": 10.5},
                        }
                    ],
                },
            )
            # Stationlist WITHOUT declared EPSG:4326 CRS + two distinct effective intervals for freeway_60
            _write_json(
                raw_in / "stationlist.json",
                {
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "type": "Feature",
                            "geometry": {"type": "Point", "coordinates": [-122.56, 45.52]},
                            "properties": {
                                "stationid": 60,
                                "reference_id": "freeway_60",
                                "type": "ODOT",
                                "highway": "I-205",
                                "direction": "NB",
                                "effective_from_utc": "2026-01-01T00:00:00Z",
                                "effective_to_utc": "2026-07-01T00:00:00Z",
                            },
                        },
                        {
                            "type": "Feature",
                            "geometry": {"type": "Point", "coordinates": [-122.57, 45.53]},
                            "properties": {
                                "stationid": 60,
                                "reference_id": "freeway_60",
                                "type": "ODOT",
                                "highway": "I-205",
                                "direction": "NB",
                                "effective_from_utc": "2026-07-01T00:00:00Z",
                                "effective_to_utc": "2027-01-01T00:00:00Z",
                            },
                        },
                    ],
                },
            )
            _write_json(
                raw_in / "detectors.json",
                [
                    # Valid Postgres JSON DateRange [) with date-only strings
                    {
                        "detectorid": 2001,
                        "stationid": 60,
                        "highwayid": 3,
                        "lanenumber": 1,
                        "active_dates": '{"bounds": "[)", "lower": "2026-06-01", "upper": "2026-06-30"}',
                    },
                    # Unsupported closed bounds [] -> rejected/flagged
                    {
                        "detectorid": 2002,
                        "stationid": 60,
                        "highwayid": 3,
                        "lanenumber": 2,
                        "active_dates": '{"bounds": "[]", "lower": "2026-06-01", "upper": "2026-06-30"}',
                    },
                ],
            )
            cfg_path = root / "meta.json"
            _write_json(
                cfg_path,
                {
                    "mode": "local",
                    "root_dir": str(root / "storage"),
                    "dataset_version": "test-d01",
                    "metadata_version": "v2-bounds",
                    "reports_dir": str(root / "reports"),
                    "target_highway_ids": [3],
                    "inputs": {
                        "highways": str(raw_in / "highways.json"),
                        "stations": str(raw_in / "stations.json"),
                        "detectors": str(raw_in / "detectors.json"),
                        "stationlist": str(raw_in / "stationlist.json"),
                    },
                },
            )
            self.assertEqual(metadata_main(["--config", str(cfg_path)]), 0)
            meta_dir = root / "storage" / "test-d01" / "metadata" / "version=v2-bounds"

            # Both distinct station intervals preserved; undeclared CRS -> lon/lat/crs all None
            sta_rows = pq.read_table(meta_dir / "stations.parquet").to_pylist()
            self.assertEqual(len(sta_rows), 2)
            for s in sta_rows:
                self.assertIsNone(s["longitude"])
                self.assertIsNone(s["latitude"])
                self.assertIsNone(s["crs"])

            det_rows = {r["detector_key"]: r for r in pq.read_table(meta_dir / "detectors.parquet").to_pylist()}
            self.assertIn("unsupported_active_dates_bounds:[]", det_rows["portal:detector:2002"]["evidence_ref"])
            self.assertIsNone(det_rows["portal:detector:2002"]["station_key"])

            elig = json.loads((root / "reports" / "eligibility.json").read_text(encoding="utf-8"))
            self.assertGreaterEqual(elig["date_only_timezone_ambiguity_counts"]["detector_rows"], 2)
            self.assertEqual(elig["ambiguity_counts"]["unsupported_active_dates_bounds"], 1)

    def test_weather_units_trace_missing_and_suspicious_bounds(self) -> None:
        fixture = json.loads(
            (Path(__file__).parent / "fixtures" / "portal_v1" / "ml_weather_v2.json").read_text(encoding="utf-8")
        )["weather_units"]
        obs = normalize_asos_csv_row(
            {
                "station": "PDX",
                "valid": "2026-06-15 00:53",
                "lon": "-122.6003",
                "lat": "45.5908",
                "tmpf": str(fixture["tmpf"]),
                "sknt": str(fixture["sknt"]),
                "vsby": str(fixture["vsby"]),
                "p01i": str(fixture["p01i"]),
                "wxcodes": "-RA BR",
            },
            dataset_version="test",
            metadata_version="v1",
            raw_ref="test.csv#row=1",
            retrieved_at_utc="2026-12-06T00:00:00Z",
        )
        self.assertAlmostEqual(obs["temperature_c"], fixture["expected_c"], places=5)
        self.assertAlmostEqual(obs["wind_mps"], fixture["expected_mps"], places=5)
        self.assertAlmostEqual(obs["visibility_m"], fixture["expected_m"], places=3)
        self.assertAlmostEqual(obs["precipitation_report_mm"], fixture["expected_mm"], places=5)
        self.assertFalse(obs["precipitation_trace"])
        self.assertEqual(obs["condition_codes"], ["-RA", "BR"])

        # Trace sentinel & M missingness must never become numeric 0
        trace_obs = normalize_asos_csv_row(
            {
                "station": "PDX",
                "valid": "2026-06-15 01:53",
                "lon": "-122.6003",
                "lat": "45.5908",
                "tmpf": "M",
                "sknt": "",
                "vsby": "M",
                "p01i": "0.0001",
                "wxcodes": "M",
            },
            dataset_version="test",
            metadata_version="v1",
            raw_ref="test.csv#row=2",
            retrieved_at_utc="2026-12-06T00:00:00Z",
        )
        self.assertIsNone(trace_obs["temperature_c"])
        self.assertIsNone(trace_obs["wind_mps"])
        self.assertIsNone(trace_obs["visibility_m"])
        self.assertIsNone(trace_obs["precipitation_report_mm"])
        self.assertTrue(trace_obs["precipitation_trace"])
        self.assertTrue(trace_obs["conditions_missing"])

        # Out-of-range suspicious/invalid fields become null with flags
        bad_obs = normalize_asos_csv_row(
            {
                "station": "PDX",
                "valid": "2026-06-15 02:53",
                "lon": "-122.6003",
                "lat": "45.5908",
                "tmpf": "200.0",
                "sknt": "-5.0",
                "vsby": "100.0",
                "p01i": "-0.5",
                "wxcodes": "M",
            },
            dataset_version="test",
            metadata_version="v1",
            raw_ref="test.csv#row=3",
            retrieved_at_utc="2026-12-06T00:00:00Z",
        )
        self.assertIsNone(bad_obs["temperature_c"])
        self.assertIsNone(bad_obs["wind_mps"])
        self.assertIsNone(bad_obs["visibility_m"])
        self.assertIsNone(bad_obs["precipitation_report_mm"])
        self.assertIn("suspicious_temperature", bad_obs["quality_flags"])
        self.assertIn("invalid_wind_negative", bad_obs["quality_flags"])
        self.assertIn("suspicious_visibility_high", bad_obs["quality_flags"])
        self.assertIn("invalid_precipitation_negative", bad_obs["quality_flags"])

    def test_point_in_time_three_reproduced_failures(self) -> None:
        base_obs = {
            "weather_station_key": "iem:OR_ASOS:PDX",
            "station_sid": "PDX",
            "temperature_c": 15.0,
            "wind_mps": 3.0,
            "visibility_m": 16093.44,
            "precipitation_report_mm": 0.0,
            "precipitation_trace": False,
        }
        t_obs = datetime(2026, 6, 15, 1, 0, tzinfo=timezone.utc)

        # 1. Reject publication before measurement_end_utc
        early_pub = {
            **base_obs,
            "weather_event_id": "iem:OR_ASOS:PDX|2026-06-15T01:00:00Z",
            "revision_id": "iem:OR_ASOS:PDX|2026-06-15T01:00:00Z|early",
            "payload_sha256": "early",
            "observed_at_utc": t_obs,
            "measurement_end_utc": t_obs,
            "source_published_at_utc": t_obs - timedelta(minutes=1),
        }
        res_early = select_asof_weather([early_pub], t_obs + timedelta(minutes=30), availability_lag_minutes=15)
        self.assertEqual(res_early["status"], "weather_missing")
        self.assertEqual(res_early["rejected_invalid_publication"], 1)

        # 2. Later-arriving conflicting revision must NOT erase a previously eligible observation
        rev1 = {
            **base_obs,
            "weather_event_id": "iem:OR_ASOS:PDX|2026-06-15T01:00:00Z",
            "revision_id": "iem:OR_ASOS:PDX|2026-06-15T01:00:00Z|sha1",
            "payload_sha256": "sha1",
            "observed_at_utc": t_obs,
            "measurement_end_utc": t_obs,
            "source_published_at_utc": None,
            "availability_basis": "assumed_observation_plus_15min",
            "arrival_at_utc": t_obs + timedelta(minutes=15),
        }
        rev2_later_conflict = {
            **base_obs,
            "temperature_c": 22.0,
            "weather_event_id": "iem:OR_ASOS:PDX|2026-06-15T01:00:00Z",
            "revision_id": "iem:OR_ASOS:PDX|2026-06-15T01:00:00Z|sha2",
            "payload_sha256": "sha2",
            "observed_at_utc": t_obs,
            "measurement_end_utc": t_obs,
            "source_published_at_utc": None,
            "availability_basis": "assumed_observation_plus_15min",
            "arrival_at_utc": t_obs + timedelta(minutes=45),
        }
        # At 01:30Z, only rev1 has arrived -> MUST be matched (not erased by rev2 arriving at 01:45Z)
        res_before = select_asof_weather([rev1, rev2_later_conflict], t_obs + timedelta(minutes=30))
        self.assertEqual(res_before["status"], "matched")
        self.assertEqual(res_before["selected"]["payload_sha256"], "sha1")
        self.assertEqual(res_before["unresolved_conflicts"], 0)

        # At 02:00Z, both rev1 and rev2 have arrived -> unresolved conflict excluded unless decided
        res_after = select_asof_weather([rev1, rev2_later_conflict], t_obs + timedelta(minutes=60))
        self.assertEqual(res_after["status"], "weather_missing")
        self.assertEqual(res_after["unresolved_conflicts"], 1)

        # With decision at 01:55Z selecting rev2, 02:00Z resolves to rev2; 01:50Z still unresolved
        decisions = {
            "iem:OR_ASOS:PDX|2026-06-15T01:00:00Z": {
                "decided_at_utc": t_obs + timedelta(minutes=55),
                "selected_revision_id": rev2_later_conflict["revision_id"],
            }
        }
        res_before_dec = select_asof_weather([rev1, rev2_later_conflict], t_obs + timedelta(minutes=50), decisions=decisions)
        self.assertEqual(res_before_dec["status"], "weather_missing")
        res_after_dec = select_asof_weather([rev1, rev2_later_conflict], t_obs + timedelta(minutes=60), decisions=decisions)
        self.assertEqual(res_after_dec["status"], "matched")
        self.assertEqual(res_after_dec["selected"]["payload_sha256"], "sha2")

        # 3. Lag sensitivity varies assumed availability ONLY, preserving known source_published_at_utc
        known_pub = {
            **base_obs,
            "weather_event_id": "iem:OR_ASOS:PDX|2026-06-15T01:00:00Z",
            "revision_id": "iem:OR_ASOS:PDX|2026-06-15T01:00:00Z|known",
            "payload_sha256": "known",
            "observed_at_utc": t_obs,
            "measurement_end_utc": t_obs,
            "source_published_at_utc": t_obs + timedelta(minutes=5),
        }
        # Even at 30-min assumed lag sensitivity, known publication at +5min is available at +10min
        res_known = select_asof_weather([known_pub], t_obs + timedelta(minutes=10), availability_lag_minutes=30)
        self.assertEqual(res_known["status"], "matched")
        # Assumed availability at 30-min lag is NOT available at +10min
        res_assumed = select_asof_weather([rev1], t_obs + timedelta(minutes=10), availability_lag_minutes=30)
        self.assertEqual(res_assumed["status"], "weather_missing")

        # Future row-level decision_at_utc excludes unresolved row until decision time
        pending_dec = {**known_pub, "decision_at_utc": t_obs + timedelta(minutes=20)}
        res_pending = select_asof_weather([pending_dec], t_obs + timedelta(minutes=10), availability_lag_minutes=15)
        self.assertEqual(res_pending["status"], "weather_missing")

    def test_weather_pilot_scope_mixed_station_out_of_window_and_g2_empty_months(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw_in = root / "inputs"
            raw_in.mkdir()

            # Synthetic metadata: 1 resolved detector (mapped to PDX) + 1 unmapped detector on I-205 NB
            _write_json(raw_in / "highways.json", [{"highwayid": 3, "highwayname": "I-205", "direction": "NORTH"}])
            _write_json(raw_in / "stations.json", {"type": "FeatureCollection", "features": []})
            _write_json(
                raw_in / "stationlist.json",
                {
                    "type": "FeatureCollection",
                    "crs": {"type": "name", "properties": {"name": "EPSG:4326"}},
                    "features": [
                        {
                            "type": "Feature",
                            "geometry": {"type": "Point", "coordinates": [-122.58, 45.56]},
                            "properties": {
                                "stationid": 50,
                                "reference_id": "freeway_50",
                                "type": "ODOT",
                                "highway": "I-205",
                                "direction": "NB",
                            },
                        }
                    ],
                },
            )
            _write_json(
                raw_in / "detectors.json",
                [
                    {"detectorid": 1002, "stationid": 50, "highwayid": 3, "lanenumber": 1},
                    {"detectorid": 1009, "stationid": 999, "highwayid": 3, "lanenumber": 2},
                ],
            )
            meta_cfg = root / "meta.json"
            _write_json(
                meta_cfg,
                {
                    "mode": "local",
                    "synthetic": True,
                    "root_dir": str(root / "storage"),
                    "dataset_version": "synthetic-d01",
                    "metadata_version": "v2",
                    "reports_dir": str(root / "reports"),
                    "target_highway_ids": [3],
                    "inputs": {
                        "highways": str(raw_in / "highways.json"),
                        "stations": str(raw_in / "stations.json"),
                        "detectors": str(raw_in / "detectors.json"),
                        "stationlist": str(raw_in / "stationlist.json"),
                    },
                },
            )
            self.assertEqual(metadata_main(["--config", str(meta_cfg)]), 0)

            _write_json(
                raw_in / "or_asos.geojson",
                {
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "type": "Feature",
                            "id": "PDX",
                            "geometry": {"type": "Point", "coordinates": [-122.6003, 45.5908]},
                            "properties": {"sid": "PDX", "sname": "PORTLAND INTL ARPT"},
                        },
                        {
                            "type": "Feature",
                            "id": "HIO",
                            "geometry": {"type": "Point", "coordinates": [-122.9557, 45.5476]},
                            "properties": {"sid": "HIO", "sname": "Hillsboro"},
                        },
                    ],
                },
            )
            # Mixed CSV: valid PDX rows + excluded HIO rows (with missing fields!) + out-of-window PDX rows
            csv_lines = [
                "station,valid,lon,lat,tmpf,sknt,vsby,p01i,wxcodes",
                "PDX,2026-06-14 20:00,-122.6003,45.5908,65.0,8.0,10.0,0.00,M",  # out-of-window (before 22:00 lookback)
                "PDX,2026-06-15 05:00,-122.6003,45.5908,65.0,8.0,10.0,0.00,M",  # out-of-window (after 04:00 end)
                "HIO,2026-06-15 00:53,-122.9557,45.5476,M,M,M,M,M",  # non-cohort station (must be excluded)
                "HIO,2026-06-15 01:53,-122.9557,45.5476,M,M,M,M,M",
            ]
            t0 = datetime(2026, 6, 14, 22, 53, tzinfo=timezone.utc)
            for h in range(6):
                ts = (t0 + timedelta(hours=h)).strftime("%Y-%m-%d %H:%M")
                csv_lines.append(f"PDX,{ts},-122.6003,45.5908,65.0,8.0,10.0,0.00,M")
            (raw_in / "slice0.csv").write_text("\n".join(csv_lines) + "\n", encoding="utf-8")

            # 1. Run WITHOUT --probe -> mapping only, returns 0, no weather-decision.json
            w_cfg = root / "weather.json"
            _write_json(
                w_cfg,
                {
                    "mode": "local",
                    "root_dir": str(root / "storage"),
                    "dataset_version": "synthetic-d01",
                    "metadata_version": "v2",
                    "weather_version": "w2",
                    "reports_dir": str(root / "reports"),
                    "candidate_stations": ["PDX"],
                    "expected_corridors": ["I-205 NB"],
                    "expected_months": ["2026-06"],
                    "inputs": {"stations_geojson": str(raw_in / "or_asos.geojson")},
                    "pilot_slices": [
                        {
                            "start_utc": "2026-06-15T00:00:00Z",
                            "end_utc": "2026-06-15T04:00:00Z",
                            "stations": ["PDX"],
                            "csv_path": str(raw_in / "slice0.csv"),
                        }
                    ],
                },
            )
            self.assertEqual(weather_main(["--config", str(w_cfg)]), 0)
            self.assertFalse((root / "reports" / "weather-decision.json").exists())

            # 2. Run WITH --probe -> HIO & out-of-window excluded; separate eligible vs overall G2 denominators
            self.assertEqual(weather_main(["--config", str(w_cfg), "--probe"]), 0)
            dec = json.loads((root / "reports" / "weather-decision.json").read_text(encoding="utf-8"))
            self.assertEqual(dec["scope_exclusions"]["excluded_non_cohort_station_rows"], 2)
            self.assertEqual(dec["scope_exclusions"]["excluded_out_of_window_rows"], 2)
            self.assertNotIn("iem:OR_ASOS:HIO", dec["exploratory_station_tick_diagnostic"])
            # Eligible detector (1 mapped) = 48/48 = 1.0; overall corridor (1 mapped + 1 unmapped) = 48/96 = 0.5
            g2 = dec["gates"]["G2_issuance_coverage_ge_90pct"]
            self.assertEqual(g2["eligible_detector_issuance"]["total_numerator"], 48)
            self.assertEqual(g2["eligible_detector_issuance"]["total_denominator"], 48)
            self.assertEqual(g2["overall_corridor_issuance"]["total_numerator"], 48)
            self.assertEqual(g2["overall_corridor_issuance"]["total_denominator"], 96)
            self.assertEqual(g2["denominator_interpretation"], "pending_lead_agreement")

            # 3. Missing/unsampled expected month ("2026-07") must FAIL G2 (no silent pass) & return nonzero exit (1)
            w_cfg_missing = root / "weather_missing_month.json"
            cfg_obj = json.loads(w_cfg.read_text(encoding="utf-8"))
            cfg_obj["expected_months"] = ["2026-06", "2026-07"]
            cfg_obj["decision_filename"] = "weather-decision-missing.json"
            _write_json(w_cfg_missing, cfg_obj)
            self.assertEqual(weather_main(["--config", str(w_cfg_missing), "--probe"]), 1)
            dec_miss = json.loads((root / "reports" / "weather-decision-missing.json").read_text(encoding="utf-8"))
            self.assertFalse(dec_miss["gates"]["G2_issuance_coverage_ge_90pct"]["passed"])
            self.assertIn("I-205 NB|2026-07", dec_miss["gates"]["G2_issuance_coverage_ge_90pct"]["unsampled_or_unmapped_corridor_months"])
            self.assertEqual(dec_miss["approval_status"], "pending_lead_decision")

    def test_weather_g3_and_g4_failure_paths_and_cli_exit_codes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw_in = root / "inputs"
            raw_in.mkdir()

            _write_json(raw_in / "highways.json", [{"highwayid": 3, "highwayname": "I-205", "direction": "NORTH"}])
            _write_json(raw_in / "stations.json", {"type": "FeatureCollection", "features": []})
            _write_json(
                raw_in / "stationlist.json",
                {
                    "type": "FeatureCollection",
                    "crs": {"type": "name", "properties": {"name": "EPSG:4326"}},
                    "features": [
                        {
                            "type": "Feature",
                            "geometry": {"type": "Point", "coordinates": [-122.58, 45.56]},
                            "properties": {
                                "stationid": 50,
                                "reference_id": "freeway_50",
                                "type": "ODOT",
                                "highway": "I-205",
                                "direction": "NB",
                            },
                        }
                    ],
                },
            )
            _write_json(raw_in / "detectors.json", [{"detectorid": 1002, "stationid": 50, "highwayid": 3, "lanenumber": 1}])
            meta_cfg = root / "meta.json"
            _write_json(
                meta_cfg,
                {
                    "mode": "local",
                    "synthetic": True,
                    "root_dir": str(root / "storage"),
                    "dataset_version": "synthetic-d01",
                    "metadata_version": "v2",
                    "reports_dir": str(root / "reports"),
                    "target_highway_ids": [3],
                    "inputs": {
                        "highways": str(raw_in / "highways.json"),
                        "stations": str(raw_in / "stations.json"),
                        "detectors": str(raw_in / "detectors.json"),
                        "stationlist": str(raw_in / "stationlist.json"),
                    },
                },
            )
            self.assertEqual(metadata_main(["--config", str(meta_cfg)]), 0)
            _write_json(
                raw_in / "or_asos.geojson",
                {
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "type": "Feature",
                            "id": "PDX",
                            "geometry": {"type": "Point", "coordinates": [-122.6003, 45.5908]},
                            "properties": {"sid": "PDX", "sname": "PORTLAND INTL ARPT"},
                        }
                    ],
                },
            )

            # Case A: G4 fails (all p01i=M) while core fields pass -> PILOT_PASSED_CORE_FIELDS_ONLY, exit 0
            t0 = datetime(2026, 6, 14, 22, 53, tzinfo=timezone.utc)
            g4_fail_lines = ["station,valid,lon,lat,tmpf,sknt,vsby,p01i,wxcodes"]
            g3_fail_lines = ["station,valid,lon,lat,tmpf,sknt,vsby,p01i,wxcodes"]
            for h in range(6):
                ts = (t0 + timedelta(hours=h)).strftime("%Y-%m-%d %H:%M")
                g4_fail_lines.append(f"PDX,{ts},-122.6003,45.5908,65.0,8.0,10.0,M,M")
                g3_fail_lines.append(f"PDX,{ts},-122.6003,45.5908,M,8.0,10.0,0.00,M")
            (raw_in / "g4_fail.csv").write_text("\n".join(g4_fail_lines) + "\n", encoding="utf-8")
            (raw_in / "g3_fail.csv").write_text("\n".join(g3_fail_lines) + "\n", encoding="utf-8")

            base_w = {
                "mode": "local",
                "root_dir": str(root / "storage"),
                "dataset_version": "synthetic-d01",
                "metadata_version": "v2",
                "weather_version": "w-g4",
                "reports_dir": str(root / "reports"),
                "candidate_stations": ["PDX"],
                "expected_corridors": ["I-205 NB"],
                "expected_months": ["2026-06"],
                "inputs": {"stations_geojson": str(raw_in / "or_asos.geojson")},
                "pilot_slices": [
                    {
                        "start_utc": "2026-06-15T00:00:00Z",
                        "end_utc": "2026-06-15T04:00:00Z",
                        "stations": ["PDX"],
                        "csv_path": str(raw_in / "g4_fail.csv"),
                    }
                ],
            }
            cfg_g4 = root / "w_g4.json"
            _write_json(cfg_g4, {**base_w, "decision_filename": "dec-g4.json"})
            self.assertEqual(weather_main(["--config", str(cfg_g4), "--probe"]), 0)
            dec_g4 = json.loads((root / "reports" / "dec-g4.json").read_text(encoding="utf-8"))
            self.assertEqual(dec_g4["decision_status"], "PILOT_PASSED_CORE_FIELDS_ONLY_PENDING_LEAD_AGREEMENT")
            self.assertFalse(dec_g4["gates"]["G4_precip_ge_80pct"]["passed"])

            # Case B: G3 fails (all tmpf=M) -> PILOT_FAILED_RECOMMEND_TRAFFIC_ONLY_FALLBACK, exit 1
            cfg_g3 = root / "w_g3.json"
            w_g3 = {
                **base_w,
                "weather_version": "w-g3",
                "decision_filename": "dec-g3.json",
                "pilot_slices": [
                    {
                        "start_utc": "2026-06-15T00:00:00Z",
                        "end_utc": "2026-06-15T04:00:00Z",
                        "stations": ["PDX"],
                        "csv_path": str(raw_in / "g3_fail.csv"),
                    }
                ],
            }
            _write_json(cfg_g3, w_g3)
            self.assertEqual(weather_main(["--config", str(cfg_g3), "--probe"]), 1)
            dec_g3 = json.loads((root / "reports" / "dec-g3.json").read_text(encoding="utf-8"))
            self.assertEqual(dec_g3["decision_status"], "PILOT_FAILED_RECOMMEND_TRAFFIC_ONLY_FALLBACK")
            self.assertFalse(dec_g3["gates"]["G3_core_fields_ge_95pct"]["passed"])

    def test_haversine_known_distance(self) -> None:
        dist = haversine_km(-122.6003, 45.5908, -122.4098, 45.5510)
        self.assertGreater(dist, 14.0)
        self.assertLess(dist, 17.0)


if __name__ == "__main__":
    unittest.main()
