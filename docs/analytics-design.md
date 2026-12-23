# Analytics design

## Motivation and quality policy

Reliable alerts require distinguishing actual low speed from unreliable measurements. Retain every raw value and provide separate usable values. `quality-v1` is a provisional reproducible policy, subject to lead acceptance and sensitivity experiments, not a claim that 120 mph or 40 mph is a universal physical threshold.

- Null speed: `missing_speed`; negative: invalid; >120 mph: suspicious. Usable speed is null in all three cases. Zero speed is retained as a possible stopped vehicle measurement.
- Occupancy outside [0,100] is invalid; usable occupancy null. Negative volume is flagged and retained raw; volume is excluded from analytics while units remain unresolved.
- Negative countreadings is invalid. If verified expected_readings is known and actual is lower, flag incomplete; if expected is unknown, flag unknown. Keep otherwise valid speed but expose completeness. Compare stricter exclusion in E01/E02; do not imply counts are imputation percentages.
- Missing intervals: compare active detectors to exact UTC five-minute grid, excluding inactive periods. Do not fill holes with zero. Deduplicate exact event/revision keys; conflicting revisions await explicit resolution. Retain late events for batch correction.
- Recovery: only isolated missing speeds may receive a separate causal last-value estimate with maximum age 5 minutes; label estimate, age and method. No estimate replaces raw values or evaluation targets. Longer gaps remain unavailable. Compare recovery to leaving missing in E01; never use future interpolation for live features.

## Traffic conditions

Classify usable detector speed: severe <20 mph, congested [20,40), moderate [40,55), free [55,120]; unknown when unavailable. These inherited thresholds are provisional policy, not labelled ground truth.

For a station and interval, let N be the number of eligible active detectors with resolved membership, n the number with usable speeds, and s_i each usable speed. Coverage is n/N and mean speed is sum(s_i)/n; the mean is null if n=0, coverage null if N is unknown or zero. This is an equal-detector mean, not volume-weighted station speed. Publish station state only when N is known and coverage >=0.5; show counts regardless. Deduplicate before aggregation. Occupancy uses its own usable count and equal-detector mean. Membership versions and policy accompany every output.

Persistent congestion: three consecutive five-minute intervals below 40 mph (15 minutes of observed low speeds), at detector level or eligible station level. A missing/unknown interval breaks the run; it does not imply recovery to free flow. An episode is [first low-speed interval start, last low-speed interval end), duration = number of consecutive qualifying intervals times 5 minutes. Emit provisional ongoing episodes and update their end. Recurrence is the fraction of eligible days with congestion in a given local weekday/time bin; report numerator/denominator, DST offset and minimum-day coverage. Use a 5-day minimum as provisional policy. No causal traffic-jam claim from a single threshold.

## GraphFrames alternatives (A04)

Evaluate in priority order; never merge unrelated road networks:

| Alternative | Required evidence and graph | Operations and outputs | Tests and limits |
|---|---|---|---|
| A — PORTAL | Current directed edge provenance and effective dates; qualified station vertices, verified downstream edges only | Connected components for coverage gaps, directed reachability/paths; output verified subgraph coverage and reachable station pairs | Check direction, temporal validity, namespace collisions, duplicate edges and known reachable/disconnected pairs; milepost order alone is insufficient. Paths do not prove congestion propagation. |
| B — existing PeMS network | Inspect existing stations/edges and construction documentation; verify direction, topology and original provenance before accepting adjacency. Vertices use PeMS-qualified station IDs, edges belong only to that historical network | Components, isolated stations and directed corridor paths; a separate historical graph-quality/coverage report | Compare sampled edges with authoritative topology; reject generated nearest/milepost-only edges as physical truth. No PORTAL edge/feature transfer, and no claims about current Oregon roads. |
| C — synthetic | Explicitly authored small directed graph with known paths, isolated vertex and cycle; synthetic namespace | GraphFrames components and reachability demonstrating functionality | Hand-calculated components/paths, direction reversal and disconnected-node assertions. Technical evidence only; no real traffic conclusions. |

A04 owns the bounded provenance investigation and records why each option is accepted/rejected. If A/B cannot be supported, ask: “Would a separately verified historical PeMS graph, or a labelled synthetic GraphFrames connectivity experiment with explicit limits, satisfy the graph requirement when current PORTAL edges cannot be verified?” Record the professor's answer; do not silently remove the requirement. Synthetic implementation may proceed while real provenance is investigated.

## Fifteen-minute prediction and availability

Follow the [contract timeline](data-contract.md#features-predictions-and-dashboard). Measurement start is not feature availability. Default availability is interval end plus five minutes, a declared simulation assumption with 0/5/10-minute sensitivity, not known publication truth. At issuance 08:10 UTC, [08:00,08:05) is eligible, [08:05,08:10) is not, and the target is [08:25,08:30). Its target-start horizon is 15 minutes and target-end horizon is 20 minutes. Report processing/emission delay separately; replay is not evidence of a live 15-minute lead.

Use only rows actually available and delivered by the issuance snapshot, with decisions/revisions known by that cutoff. Batch simulates the same arrival/tick ordering and uses the identical feature function as streaming. Do not backfill historical features or issued predictions with later corrections. Frozen source vintages may contain undocumented historical revisions; disclose that limitation. Known unresolved conflicts are excluded; resolution becomes usable only from its declared decision availability, not retrospectively.

The authoritative [ML feature contract](ml-feature-contract.md) defines every feature, missing-value rule, two label objectives, bounded MLlib model search and evaluation. A02 implements one batch/stream feature builder; A03 saves its preprocessing with each model. Speed forecasting predicts the exact [issuance+15, issuance+20) interval. Congestion warning concerns the next three five-minute intervals and has a separate eligibility/label policy; it is not the persistent-congestion episode rule.

Compare persistence/historical average with regularized Linear Regression and GBT regression; compare historical onset rate with Logistic Regression and GBT classification. Training-only preprocessing, validation-only selection and final-period protection apply to both. Report MAE/RMSE and low-speed performance, onset precision/recall/F1/PR-AUC, false warnings, interval-bounded lead time, coverage and runtime. Do not turn missing future intervals into negative onset labels.

Weather is planned, subject to Son's early D01 feasibility gate in the [weather contract](weather-contract.md). Its join uses observation and assumed availability times; historical acquisition time does not prove past availability. Freeze a weather-inclusion/exclusion decision before final features. Compare weather-enhanced and traffic-only models on the same eligible examples, also reporting full traffic-only coverage and fallback usage. Controlled missingness and quality-feature ablations test practical resilience; spatial features remain conditional on verified topology.

## Dataset roles and final evaluation policy

November has already been inspected in Phase 00. It is development data and must never automatically be called an untouched final test. The following boundaries are exact UTC conversions of local midnight in America/Los_Angeles; intervals are half-open.

| Role | Train issuance/target period | Validation period | Evaluation period | Status |
|---|---|---|---|---|
| Development using existing November data | [2026-11-01T07:00:00Z, 2026-11-21T08:00:00Z) | [2026-11-21T08:00:00Z, 2026-11-26T08:00:00Z) | [2026-11-26T08:00:00Z, 2026-12-01T08:00:00Z) | Inspected development holdout; useful for debugging, not independent final evaluation |
| Preferred final, if D03 exposure audit confirms October unexamined | [2026-06-01T07:00:00Z, 2026-09-01T07:00:00Z) | [2026-09-01T07:00:00Z, 2026-10-01T07:00:00Z) | [2026-10-01T07:00:00Z, 2026-11-01T07:00:00Z) | Conditional: no claim October is unexamined until verified; November remains separately labelled development evidence |
| Fallback if no unexamined period is available | [2026-06-01T07:00:00Z, 2026-10-01T07:00:00Z) | [2026-10-01T07:00:00Z, 2026-11-01T07:00:00Z) | [2026-11-01T07:00:00Z, 2026-12-01T08:00:00Z) | Chronological retrospective holdout with prior November inspection disclosed; not independent evaluation |

D03 records exposure history (dates/corridors inspected, target distributions/metrics viewed, by whom), then lead freezes one split manifest **before model selection**. If October has been inspected, prefer another unexamined chronological period within the already approved acquisition scope where feasible; record exact boundaries before opening targets. No new dates/downloads are authorized here. If unavailable, use the disclosed fallback or an approved reduced-scope chronological split. Final-dataset acceptance requires an immutable version, not all proposed corridors successfully downloaded.

An example belongs to a split only if issuance >= split start and target_interval_end <= split end, with objective-specific target bounds: speed [issuance+900s, issuance+1200s), onset [issuance, issuance+900s). Onset also needs the preceding truth interval for retrospective eligibility, never as an online feature. Target end equal to the exclusive boundary is allowed because the whole target interval precedes it; a target crossing the boundary is rejected. Purge crossing labels. Earlier observed context may support validation/test features if available by issuance; it must never be used to fit validation/test preprocessing. Final training labels/statistics must also be available by the earliest evaluated issuance; purge boundary labels whose delayed availability crosses the next stage, or delay the first evaluation tick explicitly. This accounts for assumed publication lag, not just interval endpoints.

Son maintains immutable dataset/split manifests and sealed target files where feasible; the lead freezes feature design, hyperparameters, model hash, evaluation command and metrics before releasing final outcomes. No repeated tuning on the final score. If results trigger a redesign, label that period development thereafter and obtain a new untouched holdout or disclose exploratory reuse. A held-out period unexamined at target level is not proof of total research independence: report prior November inspection and its potential influence on design, including for the preferred October evaluation.

Split manifest fields: dataset_version, approved_scope, availability_policy_version, role, train/validation/final start/end UTC, purge/label-availability policy, exposure_log_ref, frozen_at_utc, model/feature/config hashes, target_release_at_utc and evaluation_run_id. Final A03/E01/E02/E03 evidence requires D03 acceptance (or its approved reduced scope). Synthetic/component work and November development experiments remain available immediately after their ordinary prerequisites. Do not block implementation on wider acquisition.

## Dashboard story

Display current replay conditions with a replay clock, historical trends, persistent congestion locations, 15-minute speed forecasts, separate onset probabilities/warnings and realized outcomes when labels become available, coverage/quality flags, and Kafka/Spark/storage status. Show unknown readings as gaps and unverified location/metadata explicitly. Read only published serving results; do not reconstruct business rules in Streamlit. Start with direct MongoDB read access through the query module, not an unnecessary API service.

Weather displays include station, observation age, missing/stale status and whether the traffic-only fallback model was used. Unknown onset labels stay unevaluated. Explain that online warning eligibility uses a delayed measured anchor; actual current road state is not known.
