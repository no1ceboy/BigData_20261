# D01 Evidence Status — STALE (Clean Rerun Pending)

- **Status:** **NOT ACCEPTED** — prior `d01-v1` / `d01-weather-v1` / `d01-weather-pdx-ttd-v1` JSON artifacts in `reports/D01/` are **STALE** and preserved as historical pre-fix snapshots only.
- **Reason:** Independent review identified defects in `src/freewaypulse/data/metadata.py` and `src/freewaypulse/data/weather.py` that have now been fixed in code:
  1. `source_view_matched` was previously assigned to 161 map-only `stationlist` rows without detector-, station-, and effective-interval-specific source-view evidence.
  2. The `PDX+TTD` reduced run (`weather-decision-pdx-ttd.json`) previously leaked `HIO` rows from the saved 3-station CSVs into `G3`/`G4` and `station_month_coverage`.
  3. `G2` previously weighted weather stations equally instead of reporting separate eligible-detector and overall-corridor numerators/denominators, and could silently pass unsampled corridor/months.
  4. `select_asof_weather` previously resolved conflicts globally instead of point-in-time per issuance, and overrode known publication timestamps during lag sensitivity.
  5. Prior `reports/D01/manifest.json` and `metadata-manifest.json` referenced scratch configs that were sanitized post-run, breaking `config_hash` reproducibility.
- **Required clean rerun (fresh version `d01-v2` / `d01-weather-v2` / `d01-weather-pdx-ttd-v2`):**
  - Run from saved local raw inputs (no new live download required if `or_asos_stations.geojson` is placed under `${FREEWAYPULSE_ROOT}/portal-2026-jun-nov/raw/weather/source=iem_asos/`):
    1. `python -m freewaypulse.data.metadata --config configs/d01_metadata_local.json`
    2. `python -m freewaypulse.data.weather --config configs/d01_weather_pilot_3stations.json --probe`
    3. `python -m freewaypulse.data.weather --config configs/d01_weather_pilot_pdx_ttd.json --probe`
  - **Acceptance blockers remaining even after rerun:**
    - Lead agreement on the `G2` denominator interpretation (mapped weather-eligible detectors vs. all corridor detectors including unmapped).
    - Lead sign-off on detector eligibility (whether map-only candidates remain `uncertain`/`null` or receive verified source-view evidence) and on weather station selection (`PDX+TTD` vs. traffic-only fallback).
