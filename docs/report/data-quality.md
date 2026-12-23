# R01 — Data Sources, Metadata, Acquisition & Quality Report (Draft — Le Anh Son)

- **Course:** IT4043E — Big Data Storage and Processing (SOICT, HUST)
- **Project:** FreewayPulse (Lambda Architecture: `PORTAL + IEM ASOS → HDFS → Kafka → Spark Batch/Streaming → Parquet/MongoDB → Streamlit`)
- **Author / Owner:** Le Anh Son (`F03`, `D01`, `D02`, `D03`, `E01`, `R01`)
- **Status:** **WORKING DRAFT (NOT FINAL)** — grounded strictly in executed `D01 v2`, `F03`, and `D02` fixture evidence. Full-dataset `D03` acquisition and `E01` experiments remain **PENDING** Lead approval and upstream integration (`S01`, `A01`, `P02`).

---

## 1. Data Sources, Scope, and Suitability for Big Data

### 1.1 Primary Traffic Source — PSU ITS PORTAL
- **Endpoint:** `https://new.portal.its.pdx.edu/highways/api/freewaydata/` (plus `highwaymetadata`, `stationmetadata`, `detectormetadata`, and `stations/stationlist`).
- **Target Corridors & Resolution:** `I-205 NB` (`highway_id=3`), `I-5 NB` (`highway_id=1`), and `I-84 EB` (`highway_id=7`) at 5-minute (`00:05:00`) resolution.
- **Big Data Characteristics:**
  - **Volume:** Six months (Jun–Nov) of 5-minute detector-level observations across 3 corridors scale to **10.94M–14.3M records** (~2.3–3.2 GB uncompressed JSON; observed 2025 exploratory pull = `10,944,763` rows / `2.29 GB` across 246 active detectors; target 2026 scope remains approval-gated under `D03`).
  - **Velocity:** Replayed sequentially into Kafka (`freewaypulse.portal.events.v1`) and processed via Spark Structured Streaming with 10-minute watermarks and 5-minute issuance ticks.
  - **Variety & Veracity:** Heterogeneous schemas (PORTAL JSON traffic + GeoJSON station map + IEM ASOS CSV weather), numeric station-ID collisions between freeway and ramp namespaces, DST transitions (`-07:00` ↔ `-08:00`), partial 20-second reading counts (`countreadings < 15`), sentinel hardware spikes (`occupancy` up to `6553%`), and missing intervals.

### 1.2 Secondary Weather Source — IEM OR_ASOS Archive
- **Endpoints:** `https://mesonet.agron.iastate.edu/geojson/network.py?network=OR_ASOS` (station metadata) and `https://mesonet.agron.iastate.edu/cgi-bin/request/asos.py` (CSV observations: `tmpf`, `sknt`, `vsby`, `p01i`, `wxcodes`).
- **Usage Policy:** IEM disclaimer (`https://mesonet.agron.iastate.edu/disclaimer.php`) permits lawful reuse with attribution; recheck before external redistribution.
- **Limitation:** Airport stations (`PDX`, `TTD`, `HIO`) provide regional atmospheric context, not pavement/roadway measurements, and exports omit historical publication instants (modeled conservatively as `available_at_utc = observed_at_utc + 15 min` with `5 / 15 / 30`-minute lag sensitivity).

### 1.3 Explicitly Unresolved Source Limitations (Never Fabricated)
1. **Volume units:** Unresolved between per-interval counts and hourly rates; preserved as `volume_raw` with `volume_unit="unresolved"`, never summed into vehicle totals.
2. **Road-network topology:** Directed downstream edges are unverified in current PORTAL metadata; `edges.parquet` is intentionally empty (`0` rows).
3. **Detector mainline vs. ramp class:** `detectormetadata` lacks `detectorclass`, and `stationlist` exposes **146 colliding numeric station IDs** shared across `freeway_<id>` and `ramp_<id>`.
4. **Date-only metadata boundaries:** PORTAL `active_dates`/`start_date`/`end_date` strings omit timezone offsets and are parsed at `00:00:00Z` with boundary ambiguity explicitly flagged.
5. **Expected readings:** `expected_readings` stays `null` unless verified by device/source metadata (never assumed to be 15 globally).

---

## 2. Metadata Versioning & Weather Feasibility (`D01 v2` Evidence)

### 2.1 Traffic Metadata (`reports/D01/v2/eligibility.json`)
- **Total station interval rows:** `747` (`601` `portal:freeway:*`, `146` `portal:ramp:*`; all `747` carry declared `EPSG:4326` from `stationlist`). Undeclared projected coordinates in `stationmetadata` (`607` features) are excluded from `longitude`/`latitude`.
- **Target corridor detectors (`272` total):**
  - `I-205 NB`: `97` detectors (`47` non-colliding map-only candidates, `50` ramp/freeway ID collisions)
  - `I-5 NB`: `112` detectors (`62` non-colliding map-only candidates, `50` ramp/freeway ID collisions)
  - `I-84 EB`: `63` detectors (`52` non-colliding map-only candidates, `11` ramp/freeway ID collisions)
- **Strict contract enforcement:** Because `source_view_matched` is reserved strictly for detector-, station-, and effective-interval-specific source-view evidence (never extrapolated from single-day Phase 00B charts), all `272` detectors currently emit `classification_status="uncertain"` and `station_key=null`, with the `272` map-only candidates retained separately for Lead review.

### 2.2 Bounded Weather Feasibility Pilot (`reports/D01/v2/`)
Twelve nonadjacent 24-hour slices (days `05` and `20` of each month, Jun–Nov 2026, plus 2-hour lookback buffers) were evaluated under strict point-in-time as-of rules (`observed_at <= issuance`, `available_at <= issuance`, `arrival_at <= issuance`, `age <= 120 min`):

| Cohort | Matched Ticks (`sample_count`) | `G3` Temp / Wind / Vis ($\ge 95\%$) | `G4` Precip ($\ge 80\%$) | `G5` Future Joins / Conflicts | `G1` & `G2` Status |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **3 Stations (`PDX, TTD, HIO`)** | `9,356` | `100%` / `99.33%` / `98.87%` (Pass) | `100%` (Pass) | `0` / `0` (Pass) | **Fail** (`mapped=0/272`; `HIO` also had `0%` Jun, `58.16%` Oct, `66.15%` Nov) |
| **Reduced (`PDX, TTD` only)** | `6,912` (`HIO` excluded) | `100%` / `99.29%` / `98.47%` (Pass) | `100%` (Pass) | `0` / `0` (Pass) | **Fail** (`mapped=0/272` pending detector verification; station-level `PDX`/`TTD` = `100%` all 6 months) |

- **Decision status:** `PILOT_FAILED_RECOMMEND_TRAFFIC_ONLY_FALLBACK` with `approval_status="pending_lead_decision"` (CLI exit code `1`). Even once verified detector coordinates are supplied, `G2` denominator semantics (mapped weather-eligible detectors vs. all corridor detectors including unmapped) remain **pending Project Lead agreement**.

---

## 3. Missing-Data Detection & Causal Recovery (`D02` Component Evidence)

- **Implementation:** `src/freewaypulse/data/quality.py` + `tests/test_d02_quality.py` (`2/2` tests passing).
- **Method:** Builds exact half-open 5-minute UTC grids `[start, end)` per active detector; distinguishes `inactive` (outside `[effective_from_utc, effective_to_utc)`), `missing` (active with no observation), `usable`, `invalid`, and `conflict`. Applies strictly causal 1-slot carry-forward (`age_seconds <= 300`, never chaining estimates, never zero-filling, never peeking at future ticks, and storing estimates separately under `ROOT/D/gold/estimates/event_date=<date>/run_id=<run>/estimates.parquet`).
- **Synthetic fixture evaluation (`seed=2026`):** `precision = 1.0`, `recall = 1.0` (`TP=6, FP=0, FN=0`), `recovery_mae_mph = 1.0`, `recovery_rmse_mph = 1.0`, with multi-slot block gap tails (`>= 2` slots) left unrecovered (`null`) as required.
- **Pending:** Integrated `D02` Spark execution on `S01` silver Parquet and full `E01` defect-injection experiments (`E01`–`E02`).

---

## 4. Claim-to-Evidence Traceability Table

| Claim | Source Artifact / Evidence | Status / Limitation |
| :--- | :--- | :--- |
| 747 stations (`601` freeway, `146` ramp), 146 colliding IDs, 0 verified edges | `reports/D01/v2/eligibility.json` | Verified on saved 2026 PORTAL metadata |
| `PDX+TTD` isolated `G3`/`G4`/`G5` on `6,912` ticks (`HIO` excluded) | `reports/D01/v2/weather-decision-pdx-ttd.json` | Verified on 12 bounded slices; full 6-month `D03` pending |
| `HIO` outage in Jun (`0%`), Oct (`58.16%`), Nov (`66.15%`) | `reports/D01/v2/weather-decision.json` | Verified on 12 bounded slices |
| D01 unit/regression suite (8 tests), F01 (6), Spec v2 (11), Phase 03 (11) | `tests/test_d01_metadata_weather.py` et al. | 36/36 passed locally on Python 3.14 |
| D02 active-grid missingness + causal carry-forward (`seed=2026`) | `tests/test_d02_quality.py` | 2/2 passed on synthetic fixture; `S01` integration & `E01` pending |
| Shared PC inventory (`i5-14400F`, `31.82 GiB` RAM, `C: 9.36 GiB` free, `D: 122.36 GiB` free) | `reports/F03/inventory.json`, `reports/F03/manifest.json` | Preliminary; pending reproducible CLI + Thanh `F02`/`P02` sign-off |

---

## 5. Lessons Learned (IT4043E Structured Format)

### Lesson 1: Data Ingestion — Multi-Source Provenance, Namespace Collisions, and Point-in-Time Weather Alignment

#### Problem Description
- **Context and background:** FreewayPulse ingests two structurally different external sources: PSU PORTAL highway detector JSON/GeoJSON feeds and Iowa Environmental Mesonet (IEM) ASOS CSV weather archives.
- **Challenges encountered:**
  1. PORTAL `stationlist` exposes **146 numeric station IDs** shared across distinct `freeway_<id>` and `ramp_<id>` namespaces, while `detectormetadata` provides no `detectorclass` column and uses Postgres JSON `active_dates` strings (`{"bounds": "[)", "lower": "...", "upper": null}`) without timezone offsets.
  2. PORTAL `stationmetadata` returns projected coordinates without an explicit CRS declaration, whereas only `stationlist` declares `EPSG:4326`.
  3. IEM ASOS exports omit historical publication timestamps, and station `HIO` exhibited severe reporting outages (`0%` in June, `58.16%` in October, `66.15%` in November).
- **System impact:** Naive numeric station joins mix ramp and mainline sensors; assuming projected coordinates are WGS84 corrupts spatial distance mapping; and naive weather joins leak future observations or hide station outages.

#### Approaches Tried
- **Approach 1 (Map-only numeric join + 3-station pooled weather):** Initially assigned `source_view_matched` to 161 non-colliding `stationlist` rows and evaluated all rows present in saved 3-station CSVs (`PDX, TTD, HIO`).
  - *Trade-off:* Overclaimed verification without genuine interval-specific chart evidence and allowed excluded `HIO` rows to contaminate `PDX+TTD` `G3`/`G4` metrics (`9,356` ticks instead of `6,912`).
- **Approach 2 (Strict contract-qualified versioning + scoped point-in-time pilot):** Enforced qualified keys (`portal:freeway:<id>`, `portal:ramp:<id>`, `iem:OR_ASOS:<sid>`), reserved `source_view_matched` for interval-covering evidence, preserved map-only candidates separately, and enforced `candidate_stations ∩ slice_stations` + lookback window filtering before point-in-time as-of joins.
  - *Trade-off:* Produces `0` automatically verified detector mappings until Lead approves verification policy, delaying `G1`/`G2` pass—but eliminates silent misclassification and data leakage.

#### Final Solution
- Implemented [metadata.py](file:///e:/BigDataPRJ/BigData_20261/src/freewaypulse/data/metadata.py) and [weather.py](file:///e:/BigDataPRJ/BigData_20261/src/freewaypulse/data/weather.py) with F01 `portal-json-v1` deterministic hashing, atomic `.partial` writes, portable `${FREEWAYPULSE_ROOT}` configs, and strict point-in-time revision resolution (`select_asof_weather`).
- **Measured results (`D01 v2`):** `747` stations separated cleanly (`601` freeway, `146` ramp), `0` invented edges, `0` future weather joins, `0` unresolved conflicts, and clean `PDX+TTD` isolation (`6,912` ticks; `100%` temp, `99.29%` wind, `98.47%` visibility, `100%` precip).

#### Key Takeaways
- Never treat numeric source IDs as globally unique across namespaces; always qualify keys by source and entity type.
- Never extrapolate sampled UI/chart verification across unverified dates or corridors; separate candidate discovery from accepted membership.
- Filter multi-station raw files strictly by cohort and time window *before* computing quality gates, and resolve revisions point-in-time per issuance so later-arriving conflicts cannot erase earlier eligible observations.

---

### Lesson 9: Data Quality & Testing — Separating Missing vs. Inactive Slots, Preventing Leakage, and Honest Gate Failures

#### Problem Description
- **Context and background:** Real highway loop-detector feeds suffer from sensor outages, partial 20-second sampling (`countreadings < 15`), zero-volume null speeds, and hardware sentinel anomalies (e.g., `occupancy = 6553%` observed in exploratory 2025 PORTAL data).
- **Challenges encountered:**
  1. Conflating inactive detector periods with missing data inflates missingness metrics.
  2. Filling missing speeds with `0` or interpolating with future ticks causes severe bias and target leakage in 15-minute forecasting.
  3. Initial CLI and `G2` gate logic returned exit code `0` on failed pilots and could silently pass unsampled corridor-months.
- **System impact:** Unchecked quality shortcuts produce artificially high coverage and optimistic ML metrics that fail in real-time streaming.

#### Approaches Tried
- **Approach 1 (Unweighted station-tick coverage + silent exit 0):** Averaged weather coverage equally across stations per corridor and returned exit `0` even when `G2` failed.
  - *Trade-off:* Gave a 3-detector station (`TTD` on I-205 NB) the same 50% weight as a 44-detector station (`PDX`), obscured `40.8%` unmapped detectors, and prevented automated CI failure detection.
- **Approach 2 (Explicit active-grid classification + separate G2 denominators + strict regression suite):** Built exact 5-minute UTC grids (`quality.py`) separating `inactive`, `missing`, `usable`, `invalid`, and `conflict`, paired with strictly causal 1-slot carry-forward stored in `gold/estimates/`, and updated `weather.py` to report separate eligible-detector vs. overall-corridor numerators/denominators and return exit code `1` on failed gates.
  - *Trade-off:* More verbose manifests and explicit pending-approval blockers, but every number is auditable and reproducible.

#### Final Solution
- Implemented [quality.py](file:///e:/BigDataPRJ/BigData_20261/src/freewaypulse/data/quality.py) with `seed=2026` defect injection separating natural vs. synthetic defects, plus comprehensive regression suites ([test_d01_metadata_weather.py](file:///e:/BigDataPRJ/BigData_20261/tests/test_d01_metadata_weather.py), [test_d02_quality.py](file:///e:/BigDataPRJ/BigData_20261/tests/test_d02_quality.py)).
- **Measured results:** `38/38` unit tests passing (`8` D01 + `2` D02 + `6` F01 + `11` Spec v2 + `11` Phase 03); D02 synthetic injection achieves `precision = 1.0`, `recall = 1.0`, `MAE = 1.0 mph`, while leaving multi-slot block gap tails `null` and raw/target values untouched.

#### Key Takeaways
- Always separate `inactive` (metadata-defined) from `missing` (active without observation) and `invalid` (received but failed validation).
- Keep imputed/carried-forward values in a separate `gold/estimates/` table and never overwrite raw measurements or ML evaluation targets.
- Make acceptance gates fail loudly (nonzero exit code, explicit unsampled-month failure, and separate recommendation vs. approval status).
