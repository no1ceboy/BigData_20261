# FreewayPulse Phase 00 — Dataset Investigation

> Historical record. Use the [documentation guide](../../README.md) for current specifications; later dated updates may supersede earlier findings.

## 1. Executive summary

PORTAL provides real five-minute detector data and clear evidence of missing and invalid readings. The current I-205 north month supports exploratory replay, quality handling and a detector-level forecasting baseline. A mainline station network, bottleneck claims and full-scale processing are not yet established. Recommend a conditional PORTAL selection with verification gates in [dataset recommendation](dataset-recommendation.md).

## 2. Source and acquisition

A previously collected month was independently read from 30 compressed JSON files. The acquisition record lists each date and request URL in `data/portal-i205n-2026-11/download-status.json`. We checked 12 highway directions at a single recent timestamp, one historical timestamp, two small 20-second probes, and a wider Nov 1 boundary probe. No full-scale data acquisition occurred in Phase 00. Endpoint documentation: https://adus.github.io/portal-documentation/documents/freewaydata/. Request outcomes and limitations are documented in `reports/phase00/results/api-probes.json` and below.

## 3. Data semantics

See [data dictionary](data-dictionary.md). This is detector/lane data; detector ID is not station ID. Speed is mph and occupancy is percent. API documentation conflicts on volume units; validation against 20-second aggregates is pending. Full-road station grouping requires a verified lane classification and a source-aware canonical schema.

## 4. Coverage and completeness

See [dataset profile](dataset-profile.md). We reproduced 569,940 rows, 72 detectors and 23 stations. Metadata indicates 622,944 active detector/interval combinations, 53,004 absent, subject to metadata and API completeness. Nov 1 includes 300 possible five-minute instants because of daylight saving. Twenty-four instants are absent globally. Candidate missing runs and daily detector completeness are exported; missing records and low countreadings are distinct. The cause of gaps remains unresolved.

## 5. Data quality

Confirmed ranges and suspicious anomalies are quantified in `summary.json`. The union of invalid occupancy, negative volume and speed outside the project’s provisional 0–120 mph validation is 984 rows, not the sum of all individual flags. Improbable speeds and zero speed with positive flow may be legitimate; require review. Fewer than 15 readings is a coverage indicator, not automatically an invalid row. Strict unchanged speed+flow+occupancy runs >=1 hour: zero. Abrupt speed changes >30 mph in consecutive five-minute events: 1,204; these are unvalidated flags. Detector 102300 is an actual case study; exclude impossible occupancy, retain raw data and log the reason. Do not silently repair or label all missing speed as an outage.

## 6. Metadata and spatial network

Detector → station → highway joins work for the observed month. Coordinates appear projected; CRS is unresolved. Candidate milepost ordering and 22 candidate edges are exported solely for exploration. Station labels include ramps and highway segments: the candidate chain is not a validated mainline graph, may connect ramps or disconnected roads, and separation is a milepost difference, not confirmed road distance. Official upstream/downstream connections, lane types, geometry and graph connectivity must be verified before spatial claims.

## 7. Traffic patterns

On 438,462 rows satisfying preliminary range rules, countreadings=15 and positive speed, the pooled mean detector speed is 56.78 mph weekdays and 60.90 mph weekends. Hourly means fall from 63.2 mph at 04:00 to 45.2 mph at 17:00 local time. These summaries pool detectors and do not control for lane or detector selection. In the same subset speed–occupancy Pearson correlation is -0.611 and speed–volume correlation -0.307; these are associations, not causal effects. Nov 24 space-time heatmap shows low-speed periods near several mileposts; white regions are missing filtered observations. Because ramp membership and topology are unresolved, neither bottleneck origin nor propagation can be inferred.

## 8. Station aggregation

Exploratory available-lane arithmetic versus volume-weighted speed on 178,417 multi-detector station/time groups differs by 0.89 mph on average and 2.67 mph at the 95th percentile. Maximum difference 30.12 mph is sensitive to outliers and uncertain volume semantics. Do not sum ramp and mainline, interpret missing lanes as zero, or call either formula verified station truth. Candidate policy: identify same-direction mainline lanes; retain per-lane observations and quality; define speed weighting only after volume units are verified; sum interval counts only when semantics permit; expose expected/available lane coverage, fraction with complete underlying readings and invalid counts. Report incomplete station aggregates instead of silently scaling them.

## 9. Forecast feasibility

Persistence baseline uses current detector speed as the prediction 15 minutes later. Both input and target must have positive speed, countreadings=15, valid occupancy/volume and speed ≤120 mph. Exact UTC timestamps are joined; no imputation. A chronological split is used: Nov 1–20 training, Nov 21–25 validation, Nov 26–30 test; pairs crossing split boundaries are excluded. Persistence fits no model. On 49,957 test pairs, MAE **3.31 mph**, RMSE **5.56 mph**. With current speed <40 mph: 3,198 pairs, MAE **8.02**, RMSE **11.71**; ≥40 mph: 46,759 pairs, MAE **2.99**, RMSE **4.87**. Threshold defines evaluation strata, not ground truth. Filtering and missing data can bias results; these are correlated detector-time observations, not independent subjects. Station-level forecasting, longer histories, upstream features and generalization remain untested. No complex model was trained.

## 10. Expansion options

See [recommendation](dataset-recommendation.md) and `api-probes.json`. Twelve highway directions yielded 5-minute data at one recent timestamp. Metadata counts include unverified ramp detectors. The 20-second endpoint returned empty arrays for equal-date and short timestamp probes, so availability and aggregation comparison remain unresolved. No usage terms, quotas, sustained acquisition speed or reliable incident/weather join were verified; seek provider documentation before bulk downloads.

## 11. Recommended project contributions and experiments

1. Quality-aware ingestion: quarantine impossible records and propagate lane coverage. Compare raw vs flagged output and count coverage loss; validate injected invalid and duplicated records. Difficulty: moderate.
2. Detector-to-station aggregation: compare arithmetic and weighted speed with complete vs missing-lane scenarios once volume units and lane classes are established. Report error against fully observed intervals, coverage, and bias. Difficulty: moderate.
3. Forecasting: compare persistence against a simple trained baseline using chronological splits and report overall and congestion-stratified MAE/RMSE and coverage; test across stations and later dates. Difficulty: moderate.
4. Spatial patterns: verify topology and investigate documented episodes using neighbor alignment and independent incident data. Compare a simple fixed-speed rule against any improved method; do not attribute causes without evidence. Difficulty: high.
5. System scaling: benchmark one month then expanded source across increasing volume and worker counts; report rows/s, runtime, peak memory, storage and failure recovery against a single-node baseline. The current dataset is not proof of distributed scaling. Difficulty: moderate to high.

Choose three primary claims rather than implementing every extension. Lambda architecture requires a clear batch path, streaming path and reconciliation; HDFS/equivalent, NoSQL, visualization, Kubernetes/cloud and Spark requirements still require implementation and verification.

## 12. Limitations and unresolved questions

Actual event timeliness is not recorded in historical source files. Exactly-once and partial-write crash recovery are not established. Current five-minute records are aggregates, not raw observations. Missing speed at zero flow is not necessarily wrong. Event ID should include source, detector ID and UTC interval start, not station ID alone. Data rights, API rate limits, 20-second availability, volume units, CRS, lane class, graph topology and station coverage require confirmation. 15-minute targets are detector-level and the results are not externally validated. APIs were sampled, not load tested.

## 13. Figures and reproduction

Run `python scripts/phase00/analyze.py`, `python scripts/phase00/explore.py`, `python scripts/phase00/coverage.py` from the repository root with Python, pandas, numpy, matplotlib and timezone data installed. These scripts read local JSON and write only `reports/phase00/`; they do not modify raw data. Environment used: see `reports/phase00/results/environment.json`. Plots 01–12 cover station positions, candidate ordering, daily coverage, sample counts, invalid ranking, distributions, pooled temporal profiles, space-time speeds, detector 102300, Nov 1 and persistence. Geographic axes are source projected units, not confirmed latitude/longitude. Heatmaps are ordinal station rows, not physical interpolation. Plots are exploratory and no maps or edges claim verified topology.

## 14. Decision requested from project lead

Approve or revise the conditional source choice, candidate lane-aware schema, scope and prioritization. This report does not authorize bulk acquisition or final system implementation.

---

## Phase 00B update — 1 December 2026

See [Phase 00B decision](phase00-decision.md) for new evidence and the current recommendation. PORTAL’s station map separates `freeway_` and `ramp_` reference IDs, and the same numeric station ID can occur in both. The detector endpoint lacks that namespace and explicit class, so the Phase 00 statement that 23 station IDs matched metadata does not establish unique physical station classification. The map response declares EPSG:4326; the separate projected metadata response still lacks a verified CRS. Historical 2011 official links were found but cannot be applied to 2026 without validation. The candidate milepost edges remain unverified. Volume units remain unresolved. A small NWS weather probe demonstrated a partial backward-looking join, not complete coverage.
