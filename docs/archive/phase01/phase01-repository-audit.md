# Phase 01 — Repository and requirements audit

> Historical record. Use the [documentation guide](../../README.md) for current specifications; later dated updates may supersede earlier findings.

Audit: 2 December 2026. Scope: Desktop `PROJECT/BigData_20261`, Git `main` a5db12c, remote refs refreshed without checkout; integration branch `origin/thanh_p2_p3` 016b00c. Working tree includes untracked PORTAL data and Phase 00 work; it is not a clean checkout. No production files, raw data, team checklist or branches were switched or modified. Status terms: **VERIFIED** = actual execution with stated scope; **IMPLEMENTED** = code inspected, not independently run; **PARTIAL** = capability and/or evidence incomplete; **MISSING** = none found in inspected refs; **BLOCKED** = verification requires unavailable dependencies. Migration actions are REUSE, ADAPT, REPLACE, CREATE.

## 1. Executive summary

The repo has a PeMS replay, Kafka service, Spark structured streaming validation/deduplication/5- and 15-minute aggregation, Parquet output/checkpoints, and a configurable speed state rule. Main has no classifier wired into the stream. Separate PR #4 integration branch adds finite replay orchestration, station selection, Spark-derived summaries, verification, and a runbook. CI executed branch source **3a3beab** on Ubuntu and recorded 201,600 PeMS events, 268,800 summary rows, verification, completed-run restart, and 66 passing tests. Current head 016b00c contains later documentation; PR #4 remains open. CI is evidence of that finite branch run, not a verified PORTAL system or full-scale reliability proof.

Critical issues: main producer ignores STATION_LIMIT and shared dataset default; station/time identities and flow/occupancy schema are not PORTAL-safe; no Lambda batch+speed reconciliation, distributed store, NoSQL, serving/dashboard, Kubernetes/cloud deployment, MLlib model, or verified current graph. Detector metadata, units, labels and data rights need decisions before parallel implementation. Full matrix: [requirements coverage](requirements-coverage.md); choices: [decisions](phase01-decisions.md).

## 2. Repository inventory

- `src/freewaypulse/config.py`, `platform.py`: shared settings, paths and readiness; `.env.example` is template, not automatically shell-exported.
- `src/freewaypulse/producer/replay.py`: PeMS CSV/Parquet replay, JSON serialization, Kafka producer. Main reads entire pandas frame, sorts and converts to list of dicts; event cap is applied only after full read/sort.
- `src/freewaypulse/streaming/{schema,transforms,engine,cli}.py`: JSON schema, validation/quarantine, watermark/deduplication, grouped windows, streaming sinks and CLI.
- `src/freewaypulse/analytics/{traffic_state,spark}.py`: Python rule and equivalent Spark expressions. Boundaries 20/40/55 mph are provisional.
- `compose.yaml`, `Dockerfile`, `requirements*.txt`: single Kafka broker in KRaft and local Spark worker, Python 3.11, JRE 17, PySpark 3.5.7; Kafka image 3.9.1. No HDFS or NoSQL. `pandas==3.1.0` and other pinned dependencies are declarations; current host differs, installability not assessed here.
- `tests/`: unit configuration/analytics plus Spark/Kafka tests; `docs/` and `reports/p1/`: platform, producer and streaming docs/evidence. `scripts/` platform/Spark wrappers. On integration branch only: `demo.py`, `verification.py`, demo wrappers, checkpoint workflow/report and added tests.
- `data/d07-1week-mainline`: PeMS source; `data/portal-i205n-2026-11` user-owned local PORTAL JSON gzip/metadata; `pems07-1month` is separate three-column flow-only source. `scripts/phase00*`, `docs/phase00*`, `reports/phase00*`: local exploratory work, not yet tracked. The old first project checkout outside Desktop contains uncommitted changes and is not the reference for the final. Do not delete either checkout without review.

Docs can overstate status: `docs/reference/spark-streaming.md` says compatible/verified broadly; main has not undergone a PORTAL run. `docs/reference/analytics-checkpoint.md` A3 checklist is historical and no sign-off evidence. Data is large and currently untracked (`data/highway_data.json`, PORTAL folders, pems07-1month); `.gitignore` excludes selected generated paths, not every raw dataset. Do not `git add .` blindly.

## 3. Component audit

| Component | Status / migration | Evidence and constraints |
|---|---|---|
| Acquisition | PARTIAL / ADAPT | Existing PeMS files and local Phase 00 PORTAL probes; no production resumable PORTAL acquisition or user-approved bulk scope. API terms and volume semantics unresolved. |
| Replay | PARTIAL / ADAPT | Main `resolve_config`, `load_dataset`, `ReplayProducer.run`; configuration probe shows station limit failure. Branch has chunk-filtered station selection and acknowledged-delivery report; still concatenates selected data and sorts in memory; not PORTAL JSON. |
| Kafka | IMPLEMENTED / REUSE+ADAPT | Compose Kafka 3.9.1, single broker, PLAINTEXT, one replica; `traffic-events`, station key, JSON, idempotent producer. CI verifies branch finite route; no broker HA or production security. |
| Spark batch | PARTIAL / CREATE | `process_offline_batch` is a helper/test transform, and branch finite mode reads Parquet; no historical batch orchestration, feature pipeline, model training or Lambda reconciliation. |
| Structured streaming | PARTIAL / ADAPT | Main Spark parser, validation, event-time watermark, duplicate removal and append 5-min tumbling/15-min sliding Parquet. Branch finite mode uses Kafka ingestion then complete-mode finite snapshots with 15-min tumbling. Main continuous path not verified during this audit. |
| Historical storage | PARTIAL / ADAPT+CREATE | Local mounted Parquet and checkpoints, not HDFS/equivalent distributed storage. Compression, partitions, retention and replay/recovery not benchmarked. |
| Serving/NoSQL | MISSING / CREATE | No NoSQL service, serving adapter or serving schema found. |
| Analytics | PARTIAL / ADAPT | State rule and Spark helper exist; main stream does not call helper. Branch finite demo applies helper to saved window metrics; provisional thresholds are not validated congestion truth. No bottleneck detector. |
| ML/graph | MISSING / CREATE | Phase 00 Python persistence baseline is an exploratory evaluation, not Spark MLlib or an inference service. Candidate CSV network is not verified topology; no GraphFrames implementation found. |
| Dashboard/backend | MISSING / CREATE | Static PeMS map is dataset visualization, not live application or serving API. |
| Deployment/monitoring | PARTIAL / CREATE | Docker Compose local dev only; no deployment manifests, monitoring/alerts, security or scaling implementation found. |
| Tests/recovery | PARTIAL / ADAPT | 18 local unit tests passed; CI records 66 branch tests and completed-run restart. Mid-write crash, late arrivals, full multi-node and PORTAL E2E require separate evidence. |

## 4. Local execution and test evidence

- Python 3.11.7 on Windows; 2 physical/4 logical cores, 7.9 GiB RAM; available RAM ~1.39 GiB and C: ~1.56 GiB at sample time (variable). No local CPU load, Spark memory/time or Kafka throughput benchmark was performed; no sizing claim follows from those readings.
- `docker compose config --quiet` passed syntax validation only. Docker CLI is installed but its Linux engine is not running. Java host 21.0.9; pinned container uses Java 17. Host lacks pytest, PySpark and confluent-kafka. Full stack smoke/integration was not started due low disk/RAM and stopped engine; no packages were installed.
- Existing unittest suites: config 5/5, platform 8/8, pure Python traffic state 5/5. Logs in `reports/phase01/`. They do not prove Spark/Kafka operation. Integration branch CI evidence and test log are recorded in branch `reports/checkpoint`; run link: https://github.com/no1ceboy/BigData_20261/actions/runs/40213958909 . The 4,999.89 events/s is producer delivery at a 5,000/s configured rate, not end-to-end Spark throughput.
- Main probe with a three-station fixture, `STATION_LIMIT=1`, and a Kafka import stub returned all three stations. `Settings()` is constructed without required arguments and caught, so `_SETTINGS=None`; input path defaults to PeMS and rate defaults to 1,000 vs shared 5,000 unless env explicitly set. Branch probe loaded source via `git show` in memory with same stub; Settings.read and station-limit returned just station 1. This does not test Kafka. Logs contain method and output.

## 5. Pipeline and migration

Main path: PeMS gzip CSV/Parquet → pandas alias mapping (`timestamp`,`speed_mph`,`flow_veh_5min`,`occupancy_fraction`) → producer JSON with key station ID → Kafka → typed Spark `event_id,event_time,station_id,speed,flow,occupancy,observed_percent,...` → validator, quarantine, watermark/dedup `(event_id,event_time)` → station/time windows → seven metric columns in append Parquet. Separate checkpoints per query. Session timezone America/Los_Angeles; timestamps parse offsets. `failOnDataLoss=false` in main continuous path can allow continuation when Kafka data were lost. Branch finite ingest sets it true. `total_flow` coalesces an all-null sum to 0 and `valid_count` counts rows, not non-null speed measurements; distinguish unknown from zero and define per-field coverage.

PORTAL events are detector/lane based, with `detector_id`, `starttime` offset, `resolution`, `volume` (unit unresolved), speed mph, occupancy percent, countreadings and source record ID. Existing `station_id + local clock` event ID is unsafe for multiple detectors at the same station/time and repeated DST hour. Use source+detector+UTC instant+resolution identity, preserve source ID and original offset; define correction/version behavior. Join effective-dated detector→station map and source namespace; match actual 72 detectors to freeway chart, but do not generalize across routes or claim validated topology. Preserve nulls, `countreadings`, provenance/quality flags, percent-to-fraction conversion with explicit unit; no fabricated `observed_percent`, no unverified volume count or weighted speed. Preserve invalid raw records before controlled quarantine; numerical thresholds provisional. Define per-field counts and lane coverage; do not fill null with zero. Add UTC/DST, lane collision, schema version, duplicates/corrections and unknown volume tests.

Recommended staged migration: agree and version source/canonical event contracts + fixtures first; adapt producer source adapter and IDs; independently compare Kafka messages and Spark parsed output; quality transform and quarantine; compute detector windows; add metadata and station views only after classification; output HDFS/equivalent and NoSQL with key/upsert semantics; batch and stream share deterministic transformations; add analytics/ML/dashboard; reconcile before scale. Reuse deterministic Spark expressions and platform paths, adapt CI verifier for invalid and incomplete data rather than assuming clean replay. Maintain old PeMS path for comparison until acceptance.

## 6. Architecture assessment

Neither checkout currently implements complete Lambda or Kappa. Main provides one streaming path. The branch finite-demo sequence stages Kafka→valid Parquet→streaming snapshots→analytics; it is a useful finite replay workflow, not independent Lambda batch+speed layers nor NoSQL serving. Recommendation: Lambda with one common canonical historical source and shared pure transformations, independently scheduled batch correction/training and bounded-state speed/inference, and serving keyed by source/detector/window/version. Specify how batch replaces/reconciles stream provisional results, immutable provenance, late/correction policy, and atomicity; avoid two incompatible implementations. Accept limited duplicated computation as Lambda’s tradeoff. If professor accepts Kappa, single replayable streaming path is simpler but is a project-lead/course decision.

## 7. Hardware and deployment

The current 2-core/7.9-GiB laptop and ~1.56 GiB free C: cannot safely be assumed to build or hold Kafka/Spark images, data, shuffle/checkpoints and distributed stores. No runtime measurement or provider cost quote was made. Stage separately: pure Python/fixture tools on each laptop; use CI or one better-provisioned team machine for small integrated Docker run with capped Spark cores and clean bounded runs; designate a shared Linux/Kubernetes or cloud environment for final deployment, historical storage and NoSQL. Train batch models when the streaming demo is idle. Use temporary scaled worker counts and controlled failure scenarios only when resource usage is monitored. A classroom demo should use prebuilt images, prepared sample, runbook, readable output and recorded CI backup. Do not treat Docker Compose as Kubernetes or as distributed HA. Size disks after a small pilot including source, broker retention, raw/curated copies, replication, shuffle and cleanup; do not prescribe a fixed cloud instance without measurements.

## 8. Integration and AI-assisted development risks

High-conflict files: `config.py`, `schema.py`, `transforms.py`, `engine.py`, `producer/replay.py`, Compose, shared dependency files and root README. Create a contract owner and reviewer before parallel edits; assign files/modules, use small reviewed PRs and fixtures, never silently rename fields or modify shared defaults. Need future AGENTS.md for data/provenance/security and no automated merge, a versioned event/metadata contract, decision records, architecture/ownership diagram, deterministic tiny synthetic and real-schema fixtures, and benchmark/experiment plan. These are proposed, not implemented here. Use UTC-aware IDs, offsets and a correction policy; distinguish chart view mapping from physical topology. Check access rights, minimum retention, secrets, secure service communication and audit logging; do not commit raw data, cookies, .env or downloaded large datasets. Single broker, plaintext networking and replication=1 are demo-only.

## 9. Work breakdown and priorities

1. **Lead:** decide acceptance of PR #4 after review; facilitate PORTAL/architecture contract; own detector labels, forecasting baseline, evaluation and integration acceptance. Bottleneck/graph work remains conditional on verified topology; avoid stacking all ML/analytics and integration on one person without support.
2. **Sơn:** source permissions, bounded acquisition/pilot, effective-dated metadata, documented quality profile and fixtures; coordinate semantics with Long and Spark owner.
3. **Long:** source adapter, UTC identity, reproducible replay and Kafka topic/key/retry/lag contract; publish fixtures early.
4. **Tuấn Minh:** Spark validation, event-time/dedup, quality-aware windowing, independent batch/stream transforms and correctness tests; agree schema before edits.
5. **Thanh:** storage/NoSQL/deployment/integration CI, dashboard-serving contract and capacity plan; can prototype bounded infrastructure independently but must coordinate shared Compose/config.

In parallel after contract freeze: source sample/fixtures, architecture and infrastructure prototypes, analytics baseline and Spark transform design. First integrate vertical slice on small fixture; then PORTAL month, storage/serving and reconciliation; then model, optimizations, controlled failures and scale. Treat graph spatial claims, weather and advanced experiments as conditional; do not drop explicitly required rubric items without professor confirmation.

## 10. Limitations

No Spark/Kafka/NoSQL/Kubernetes runtime started locally; no local full integration or load test, no dependency installation, and no external modifications. Branch testing beyond producer fixture relies on recorded CI evidence at 3a3beab. Local tests do not establish correctness of distributed systems. The PORTAL 72 detector freeway view is a sampled empirical match with possible shared backend; historical maps, source semantics, rights and topology need verification. Project needs a team-owned environment, acceptance and an explicit final scope.
