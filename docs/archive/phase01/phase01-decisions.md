# Phase 01 — decisions and proposals

> Historical record. Use the [documentation guide](../../README.md) for current specifications; later dated updates may supersede earlier findings.

## Supported now

- Retain PeMS checkpoint implementation as a reference; review PR #4 because branch 3a3beab has reported CI proof for a finite 100-station PeMS replay. Do not claim main or PORTAL has the same proof.
- Keep the 72 observed I-205 north detectors: their sampled lanes match PORTAL's freeway view. Keep source IDs, timestamps, flags and raw values; topology and physical classification outside this sample remain uncertain.
- Treat volume as a source-provided value with unresolved units; do not create flow totals or volume-weighted speed until confirmed. Use speed/occupancy and quality coverage for initial PORTAL slice.
- No large downloads, cluster or production changes during this audit. On measured laptop, separate individual development from full integration; local C: and available RAM vary.

## Project-lead decisions required

1. Accept/review PR #4 and choose an integration base after checking conflicts and source semantics; current main has a reproducible STATION_LIMIT bug. No merge performed.
2. Confirm Lambda architecture with shared deterministic transformations, provisional speed outputs, batch correction/training and explicit reconciliation; if the professor allows Kappa and team prefers it, formally compare before changing scope.
3. Approve source-qualified event schema, units, correction/duplicate identity, timezone/DST handling, nullable fields, quality policy, late-data cutoff and station aggregation rules. No fake PeMS `observed_percent`.
4. Choose service deployment environment and named owners; determine HDFS/equivalent, NoSQL and dashboard compatibility. Proposed lean stack: Kafka + Spark, HDFS-compatible distributed store, a single NoSQL store with upsert support, simple dashboard/API, Kubernetes or cloud. Exact products must be evaluated for resource cost and course acceptance; no paid resources selected.
5. Agree six-month/three-corridor acquisition scope only after bounded pilot, space and provider conditions; choose a team machine/cloud location with sufficient scratch/retention capacity. Existing laptop is not a safe full-data/cluster target at 1.56 GiB free snapshot.
6. Fix metrics, thresholds and evaluation: persistence comparison, stratified MAE/RMSE + coverage, data-quality impact, batch-stream equality, replay/late-data behavior and controlled failure/scale tests. Assign graph/bottleneck analysis conditionally on validated topology and confirm rubric expectations on GraphFrames/UDF/bucketing.

## Sequence and ownership (provisional)

Lead: contracts, analytics/ML, evaluation and acceptance; Sơn: source/data quality; Long: replay/Kafka; Tuấn Minh: Spark transforms and batch/stream; Thanh: store, NoSQL, deployment, serving and integration. Shared fixtures and versioned interfaces first, then a tiny vertical slice, then one-month run, then source-approved expansion, optimized deployment and reproducible experiments. Split heavy training and streaming into separate schedules. Team members can work in parallel only against agreed interfaces and ownership; defer details/tech selection until reviewed.

## Scope reductions if time is short

Keep data-quality and 15-minute forecasting plus end-to-end Lambda demonstration. Use simple transparent models and a small dashboard. Keep weather, causal incident claims and unverified road-network bottlenecks optional. Do not silently waive any professor requirement: ask whether any item is optional before omitting it. No volume metrics without units; no unsupported exactly-once/production reliability claims.
