# FreewayPulse Phase 00B — Dataset Decision

> Historical record. Use the [documentation guide](../../README.md) for current specifications; later dated updates may supersede earlier findings.

Decision date: 1 December 2026. Recommendation: **CONDITIONAL GO** for PORTAL as the source for replay, data quality and detector-level prediction. Mainline station aggregation and network-level bottleneck claims remain conditional on a source-authoritative detector-to-type mapping and current network validation. This report authorizes no bulk acquisition or production changes.

## 1. Verified findings and evidence

### 1.1 Classification and identifier collision

The [PORTAL station tutorial](https://adus.github.io/portal-documentation/documents/stationsv2/) describes separate mainline and ramp categories. The map's `/stations/stationlist/2026-11-01/2026-11-30` returns features with `type` values `ODOT`, `WSDOT`, `ODOT ramp`, `WSDOT ramp` and namespace-qualified `reference_id`. In the current map response, numeric station ID **1047** appears as both `freeway_1047` and `ramp_1047`; ID **10584** similarly appears twice and its location itself contains “Ramp”. Do not join these using station ID alone. PORTAL's `/highways/api/detectormetadata/` returns detector ID, station ID, lane, highway and dates, but no detector class or source-qualified reference. A station’s map category alone does not prove which namespace a detector metadata row belongs to. Out of 773 current candidate detector metadata rows for IDs 1–12, 346 have a numeric station ID also present in a map ramp namespace. This is an overlap count, not a count of proven incorrect classifications.

candidate-detector-inventory.csv (`reports/phase00b/results/candidate-detector-inventory.csv`; local evidence, not distributed) and candidate-station-inventory.csv (`reports/phase00b/results/candidate-station-inventory.csv`; local evidence, not distributed) include every candidate, direction, source attributes, map category and ambiguity flag. They contain **728 map-associated candidates** and **45 explicitly uncertain detector rows**; these numbers are heuristic, not verified eligible mainline counts. In particular, candidates with a duplicate ramp namespace remain unverified. No fully verified current detector mainline list is available from the endpoints inspected. Entrance versus exit direction is not provided by these endpoints; do not infer it from the text. Workaround: detector-level speed analysis with source-qualified IDs, or obtain the authoritative lane/class mapping from PORTAL/ODOT before station analysis. The [2011 FHWA dictionary](https://new.portal.its.pdx.edu/static/files/fhwa/Freeway%20Data%20Documentation.pdf) explicitly defines class 1 mainline, 2 HOV, 3 unknown, 5 on-ramp, but those definitions and IDs belong to that historical release, not an automatic classification of 2026 records.

### 1.2 Spatial connectivity and coordinates

The official 2011 FHWA station table provides upstream and downstream IDs. Six I-205 north mainline links from that table are transcribed in historical-i205n-edges.csv (`reports/phase00b/results/historical-i205n-edges.csv`; local evidence, not distributed). They are verified as records in that historical table only, not as links in the 2026 dataset. Current map station 1045 is listed at milepost **15.09**, while the 2011 table lists **14.32**. Other former stations are absent from the 2026 map. Those differences prevent a trustworthy automatic cross-year topology transfer. Current API station metadata lacks official upstream/downstream fields, although an older [station tutorial](https://adus.github.io/portal-documentation/documents/stations/) describes such fields. The Phase 00 milepost chain is only a candidate and does not validate any 2026 road connection.

The current station-map response declares **EPSG:4326** with longitude/latitude. The other stationmetadata GeoJSON contains projected-looking coordinates but no CRS declaration. Comparing 601 points against the map gives a median difference of 0 m under a Web Mercator conversion but a maximum difference of about 1,201 m; EPSG:3857 is therefore an inference, not a verified declaration, and matches are not universally exact. PORTAL notes some [ODOT station positions are cabinet locations](https://adus.github.io/portal-documentation/stations-update/), which may differ from sensors. Use the map’s declared coordinates as station references, document location uncertainty, and seek current road geometry and source-qualified links before calculating neighbor or propagation measures.

### 1.3 Measurement semantics

The current [API download dictionary](https://adus.github.io/portal-documentation/documents/downloads/) calls `volume` vehicles per hour; the [definitions](https://adus.github.io/portal-documentation/documents/definitions/) distinguish a per-lane hourly rate from an interval volume; and the [2011 freeway dictionary](https://new.portal.its.pdx.edu/static/files/fhwa/Freeway%20Data%20Documentation.pdf) calls its five-minute volume the interval count. Those are not sufficient to prove the current API field uses the historical formula. Two small 20-second requests from Phase 00 returned empty results, so no direct matched aggregation was validated. Keep the original volume and resolution as source fields; do not label it vehicles/five minutes, sum it into counts, or calculate flow-weighted station speeds until PORTAL confirms the current API semantics. Safe initial scope: per-detector speed in mph and occupancy percent, alongside measured completeness and range flags; countreadings is a sample count, not an imputation percentage.

### 1.4 Historical coverage and size

Twelve small equal-date, 5-minute API probes targeted one timestamp on May 15 of 2024, 2025 and 2026 for I-5 north, I-205 north, I-84 east and US26 east. All returned HTTP 200 with data; historical-probes.json (`reports/phase00b/results/historical-probes.json`; local evidence, not distributed) records URLs, timestamps, bytes, hashes, detector IDs and timings. For I-205 north, 75/67/62 detectors appeared in the respective snapshots, with 57 common to all three and 81 in their union. This does not establish continuous coverage or distinguish inactivity from missing reports. Median request time was about 0.97 seconds, maximum 2.09 seconds, plus a deliberate one-second delay; this is latency for tiny snapshot requests, not a sustained throughput or quota guarantee. Previous Nov 2026 direction probes and the existing month provide additional dates.

### 1.5 Access, redistribution and supplementary sources

[PORTAL's API guide](https://adus.github.io/portal-documentation/documents/gettingstarted/) says GET access is public and no token is currently required. Small requests here succeeded. No explicit data license, redistribution grant, academic-use condition, service-level commitment or numerical rate limit was found in the inspected sources. Do not infer redistribution permission from public access; ask PORTAL at askportal@pdx.edu and retain attribution and retrieval provenance. No messages have been sent.

PORTAL's [station guide](https://adus.github.io/portal-documentation/documents/stations/) describes Portland International Airport weather downloads. A bounded [NWS KPDX observation API](https://api.weather.gov/stations/KPDX/observations?start=2026-11-24T08%3A00%3A00Z&end=2026-11-25T08%3A00%3A00Z&limit=100) probe returned 100 observations and a next-page cursor. Joining only this first page to the existing Nov 24 traffic data with the latest observation at or before the traffic timestamp and a 2-hour age limit matched 15,153 of 18,401 rows. This is a **partial-page feasibility example**, not validated daily coverage. KPDX weather is airport-wide context, not a road-surface measurement; release timing must be checked before using it for forecasts. Probe evidence (`reports/phase00b/results/weather-probe.json`; local evidence, not distributed). PORTAL [notices](https://adus.github.io/portal-documentation/updates-notices/) say ODOT incident data are available upon request rather than via the website; the historical FHWA incident archive exists but is not a current join. Incident coverage, spatial keys, rights and time availability remain unverified. Both enrichments are optional.

## 2. Supported and unsupported objectives

- **Supported for an experiment:** historical replay through a streaming system, per-detector speed/occupancy quality checks, detector-level 15-minute persistence comparison and API metadata joins with explicit source keys. A single-month held-out baseline has MAE 3.31 mph; it is not evidence of generalization or operational forecasting.
- **Conditional:** station-level metrics and congestion summaries require verified mainline membership, coverage rules and measurement semantics. Spatial bottleneck or propagation work requires validated same-direction graph and independently corroborated incidents or other evidence.
- **Not established:** true live event arrival behavior, exactly-once end-to-end guarantees, multi-node scaling, usable source rights for redistribution, and current portal 20-second availability. Project architecture requirements (HDFS/equivalent, NoSQL, dashboard, Kubernetes/cloud and Lambda batch/stream reconciliation) remain separate work.

## 3. Recommended acquisition scopes

| Scope | Region, interval and dates | Counts / expected size | Status |
|---|---|---|---|
| Development | Existing I-205 north, 2026-11-01 through 2026-11-30, five-minute | **Actual:** 72 observed detectors, 23 associated station IDs, 569,940 rows; 13.46 MB gzip. Mainline physical classification not verified. | Available locally; no acquisition needed. |
| Final analytics | Candidate I-5 north, I-205 north and I-84 east; 2026-06-01 through 2026-11-30, five-minute | Current metadata gives **272 detector rows, 91 station IDs** before classification or temporal validation. Nominal full reporting, including Nov 1 DST: **14,338,752 rows**. Based on this sample’s ~23.6 gzip bytes/row and ~220 JSON bytes/row, ~0.34 GB gzip / ~3.2 GB uncompressed JSON, excluding intermediate files and storage replication. These are estimates, not observed availability. | Requires terms, class/namespace evidence, metadata snapshots, storage and rate-limit agreement. Probe dates are not proof of six months’ coverage. |
| Scalability | Both directions of I-5, I-205, I-84, I-405, US26 and OR-217; calendar 2025, five-minute | Current metadata contains **773 detector rows, 266 station IDs**, including ramps/uncertainties. 365-day nominal upper bound ~**81.3 million rows** and ~**1.9 GB gzip / 17.9 GB JSON**, at the same crude per-row ratios; actual 2025 metadata and missingness not verified. If GB input is a rubric requirement, clarify compressed vs uncompressed. | Requires a separate pilot, confirmed 2025 inventory, source permission, quotas and capacity. Do not use the 2011 network as 2025 truth. |

I-5 north / I-205 north / I-84 east metadata counts are 112/97/63 detectors and 38/31/22 stations, respectively. These are source metadata records, not verified eligible mainline counts. All three roads returned data in the three sampled May snapshots and the Nov 24 snapshot; the other chosen directions were sampled in November only.

## 4. Candidate schema and contributions

Canonical event: `source`, `source_record_id`, `source_highway_id`, `source_station_id`, **source-qualified station namespace/reference**, `detector_id`, lane identifier, original and UTC event timestamp, interval duration, speed mph, occupancy percent/fraction with explicit units, raw volume plus unresolved unit, `countreadings`, observed/missing/invalid flags, ingestion and provenance fields, and effective-dated metadata version. Preserve nulls and raw values; do not manufacture PeMS `observed_percent`. Retain original metadata and classifier evidence.

Prioritize (1) quality-aware detector ingestion and auditable exclusion/coverage; (2) 15-minute prediction versus persistence, with chronological holdout and congested-stratum metrics; (3) batch/stream result reconciliation and measured scaling. Treat spatial analysis and weather as optional until verified. Evaluate invalid-record detection against injected examples, coverage losses and downstream metric changes, and benchmark runtime/memory/storage across workload sizes.

## 5. Conditions before bulk acquisition

1. Obtain authoritative detector-to-station namespace, lane class and current directed topology; otherwise explicitly narrow the project to detector-level analyses.
2. Confirm `volume` units, or formally exclude volume-derived counts and weighted speed.
3. Confirm academic use, retention/redistribution, acceptable request rates and attribution with the provider.
4. Pilot a bounded full day per candidate corridor and historical period; check metadata changes, missingness, continuation, exact boundaries and acquisition time.
5. Establish disk space for raw compressed data, JSON expansion, Kafka, distributed storage, checkpoints and outputs. The inspected machine had roughly 2 GB free, below the estimated uncompressed final input alone.
6. Obtain project-lead approval for dates, geography, storage and deployment environment before acquisition.

## 6. Reproduction and limitations

Run `python scripts/phase00b/metadata.py` using the Phase 00 raw metadata, saved map response and small historical metadata extracts. `python scripts/phase00b/probe_history.py` repeats 12 live single-timestamp probes with 1-second pauses and overwrites its own derived report; current results may change. [Request log](../../../reports/phase00b/README.md) records bounded requests, including NWS and HTTP range reads of the 2011 ZIP central directory and three small metadata members. Only metadata, probes and derived evidence were saved. No full raw acquisition, production code or tracker was changed.

## Mainline follow-up

See [PORTAL mainline follow-up](phase00b-mainline-investigation.md). A conservative no-colliding-namespace filter yields 32 observed detector candidates at 11 station IDs, 256,847 rows. This avoids a specific join ambiguity but does not establish true mainline class, and it removes all 968 invalid occupancy rows including detector 102300. The historical 2011 detector table contains 52 mainline and 17 on-ramp detectors, with no detector-ID overlap with the current 72. No actual incorrect ramp-to-mainline assignment was demonstrated.

## Foster detector follow-up — 2 December 2026

The user-provided Foster freeway chart matches detector 102300 at all 176 timestamps and both metrics for Nov 24. See [mainline investigation](phase00b-mainline-investigation.md) and `reports/phase00b/results/foster-chart-comparison.json`. This is strong evidence for this one detector in the chosen freeway view; it does not generalize to every detector or remove the need to validate the current road network.

## Freeway mapping update — 2 December 2026

Direct PORTAL chart comparisons matched all 72 observed detector IDs at 23 station IDs to their lane in PORTAL's freeway view on a sampled day, including all 40 numeric station IDs also associated with ramp entries. This resolves the practical freeway-view mapping for this sample, with the shared-backend, single-day and physical-location limitations documented in [the follow-up](phase00b-mainline-investigation.md). Current topology, volume units and data rights remain unresolved. Evidence: `reports/phase00b/results/i205n-freeway-view-matches.csv`.
