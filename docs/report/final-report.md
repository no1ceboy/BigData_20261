# FreewayPulse — Final Milestone Project Report (IT4043E)

## 1. Problem Definition

### 1.1 Selected Problem
Urban freeway corridors experience recurring bottlenecks and sudden speed drops, yet loop-detector streams (Portland–Vancouver PORTAL and Caltrans PeMS District 7) suffer from missing readings, invalid occupancy values, incomplete sample counts, Daylight Saving Time (DST) clock overlaps, and late-arriving revisions. FreewayPulse answers three operational questions:
1. **WHERE?** Identify slowdowns and detector/station traffic states (`free`, `moderate`, `congested`, `severe`, `unknown`) on 5-minute UTC windows.
2. **HOW LONG?** Detect persistent congestion episodes (≥ 3 consecutive 5-minute intervals below 40 mph) and recurring bottlenecks while auditing sensor reliability.
3. **WHAT NEXT?** Predict speed 15 minutes ahead (`speed_15m`) and issue congestion onset warnings (`onset_15m`) under strict chronological evaluation without look-ahead bias.

### 1.2 Suitability for Big Data
- **Volume:** Six months of single-corridor PORTAL I-205N 5-minute JSON (`I205N_2025-06_to_2025-11_5min.json`) is **847.66 MB** uncompressed containing **4,040,480 observed detector rows** on a single JSON array line; multi-corridor targets reach ~14.3M rows (~3.2 GB).
- **Velocity:** Continuous 5-minute multi-detector streams replayed through Kafka require stateful watermarking, backpressure control, and bounded-memory ingestion.
- **Variety & Veracity:** Heterogeneous sources (PORTAL traffic JSON, `d01-v3` metadata Parquet with 272 detectors & 747 stations, IEM ASOS weather CSV for PDX/TTD/HIO) exhibiting real defects: in a 200,000-row slice, **849 rows** have `missing_speed` (`null`) and **52,682 rows (~26.3%)** have `incomplete_readings` (`countreadings < 15`).

### 1.3 Scope and Limitations
- Historical replay is not live traffic; `Replay Clock` is displayed separately from `Wall Clock`.
- `volume` units remain `unresolved` (`volume_unit="unresolved"`); no vehicle totals are computed.
- In `d01-v3/detectors.parquet`, `station_key` is `null` (`classification_status="uncertain"`) due to unverified ramp/freeway ID collisions, and `edges.parquet` contains `0` verified directed edges. Analytics therefore run at detector level on PORTAL and GraphFrames (`A04`) runs on the PeMS District 7 network (Alternative B: **1,933 vertices, 1,888 edges, 45 connected components**) rather than inventing physical PORTAL edges.
- Missing measurements remain `null` / `unavailable` and are never imputed as `0`.

---

## 2. Architecture and Design

FreewayPulse implements a **Lambda Architecture** combining a low-latency Speed Layer with an authoritative Batch Layer:

```mermaid
flowchart LR
    Raw["PORTAL 847.66 MB JSON (4.04M rows) + Weather CSV + Metadata"] --> Replay["I01 Bounded-Chunk Producer (portal.py)"]
    Raw --> HDFS["HDFS Raw JSON & Date-Partitioned Parquet (P01)"]
    Replay --> Kafka["Apache Kafka (events.v1 & quarantine.v1)"]
    Kafka --> Stream["Spark Structured Streaming (S03)"]
    HDFS --> Batch["Spark Batch + MLlib + GraphFrames (S02, A01-A04)"]
    Batch -- "Saved Pipelines" --> Stream
    Stream -- "layer=stream (rank 0)" --> Mongo["MongoDB Serving Store (P01)"]
    Batch -- "layer=batch (rank 1)" --> Mongo
    Mongo --> Viz["Visualization (I03 Plotly HTML / Streamlit)"]
```

### Component Roles
- **Ingestion (`I01`, `src/freewaypulse/producer/portal.py`):** Streams single-line/compressed JSON in 64 KB chunks, hashes raw rows under `portal-json-v1` (exact Decimal canonicalization), keys Kafka messages by `detector_key`, and routes malformed rows to `freewaypulse.portal.quarantine.v1`.
- **Processing (`S01`–`S03`, `A01`–`A04`):** PySpark 3.5.7 validates raw fields, performs Broadcast/Sort-Merge/3-way Multi-Joins, applies watermarks/late-data rules, builds causal v2 features, trains Spark MLlib models (`LinearRegression`, `GBTRegressor`, `LogisticRegression`, `GBTClassifier`), and executes GraphFrames connectivity analysis.
- **Storage (`P01`, `src/freewaypulse/storage/`):** HDFS stores raw JSON and date-partitioned Parquet (`event_date=YYYY-MM-DD`); MongoDB stores `traffic_windows`, `quality_windows`, `predictions`, `system_status`, and `run_manifests` with atomic `(layer_rank, revision)` precedence.
- **Deployment & Visualization (`P02`, `P03`, `I03`):** Portable Kubernetes Kustomize overlays (`deployment/overlays/dev/` covering Kafka, MongoDB, Dashboard, ConfigMap, Secret), recovery runbook (`docs/operations/monitoring-recovery-runbook.md`), interactive Plotly HTML (`reports/I03/demo_dashboard.html`), and Streamlit (`src/freewaypulse/dashboard/app.py`).

---

## 3. Implementation Details & Measured Results

| Component / Experiment | Dataset / Scope | Measured Evidence (`reports/`) |
|---|---|---|
| **E02 · Spark Join & Multi-Join** | 4,040,480 PORTAL rows + 272 detectors + weather | Broadcast Join: **9.14s** vs Sort-Merge: **11.25s**; 3-way Multi-Join: **8.63s** (`broadcast_plan.txt`, `sort_merge_plan.txt`, `multi_join_plan.txt`) |
| **E02 · Spark Cache** | 4,040,480 PORTAL rows (Window lag) | Cold: **23.15s** → Warm: **0.86s** (**26.8× speedup**) |
| **E02 · Pruning & Compression** | Date-partitioned Parquet (`event_date`) | `PartitionFilters=true` (`pruning_plan.txt`), 1-day query (`21,331` rows) in **0.40s**; **847.66 MB JSON → 27.05 MB Parquet Snappy (31.34× compression)** |
| **A03 · Spark MLlib (Chronological)** | Train Jun–Sep (`2,626,863`) / Val Oct (`716,942`) / Test Nov (`637,387`) | `speed_15m`: Persistence MAE **3.8709** (RMSE **7.2194**) vs **LR MAE 3.4634 (RMSE 6.3481)** vs **GBT MAE 3.5943 (RMSE 6.4282)**; `onset_15m`: **LR PR-AUC 0.8683**, **GBT PR-AUC 0.8789** (`reports/A03/mllib_results.json`) |
| **A04 · Spark GraphFrames** | PeMS District 7 (Alternative B) | Engine: **`graphframes-spark`** — **1,933 vertices, 1,888 edges, 45 connected components** (`reports/A04/graphframes_results.json`) |
| **I02 · E2E Slice** | `tests/fixtures/portal_v1` | **40/40 oracle assertions passed** (`reports/I02/results.json`) |
| **E01 & E03 · Quality & Recovery** | Synthetic defect & reconciliation drills | `E01`: Precision **1.0**, Recall **1.0** (`reports/E01/results.json`); `E03`: **5/5 reconciliation/conflict checks passed** (`reports/E03/results.json`) |
| **P02 · Kubernetes** | `deployment/overlays/dev` (`freewaypulse-dev`) | All 3 Deployments & Pods **`1/1 Running`** (`kafka`, `mongo`, `dashboard`) + 3 ClusterIP Services (`reports/P02/k8s-status.txt`) |
| **Automated Test Suite** | Unit + PySpark parity | **28/28 pytest tests & 38 subtests passed** |

---

## 4. Lessons Learned

### Lesson 1: Data Ingestion — Streaming Large Single-Line JSON, Late Data, Duplicates & Versioning
#### Problem Description
- The real PORTAL dataset (`I205N_2025-06_to_2025-11_5min.json`) is **847.66 MB** (4,040,480 rows) on a single JSON array line, combined with heterogeneous weather CSVs (`PDX/TTD/HIO`) and versioned metadata (`d01-v3`).
- Standard `json.load()` or Spark `multiLine=True` causes severe memory spikes; DST repeated local hours (`-07:00` vs `-08:00`), duplicate deliveries, and conflicting revisions corrupt naive ingestion.
#### Approaches Tried
- *Approach 1:* Load JSON fully into memory with `pandas`/`json.load()` — works on 20-row fixtures but risks OOM at 847 MB–3.2 GB.
- *Approach 2:* Bounded-chunk incremental JSON scanner (`64 KB` buffer) with `portal-json-v1` exact Decimal hashing, deterministic UTC `event_id`/`revision_id`, and a dedicated Kafka quarantine topic (`freewaypulse.portal.quarantine.v1`).
#### Final Solution
- Implemented `iter_portal_raw_rows()` and `PortalReplayProducer` in `src/freewaypulse/producer/portal.py`, successfully streaming all **4,040,480 rows** into splittable NDJSON in ~3 minutes without OOM, while rejecting NaN/duplicate keys/missing offsets to quarantine (`tests/test_portal_producer.py`).
#### Key Takeaways
- Always stream-parse raw ingestion files in bounded chunks, normalize all timestamps to UTC with preserved offsets, and separate transport quarantine from analytical quality flags.

### Lesson 2: Data Processing with Spark — Memory Management, Partition Tuning & AQE
#### Problem Description
- Processing 4.04M rows on a single-node Spark driver (`default 1g` heap) triggered memory pressure during wide window shuffles and multi-stage transformations; single-line JSON could not be split across partitions.
#### Approaches Tried
- *Approach 1:* Default `spark.driver.memory=1g` and `multiLine=True` JSON read — single partition bottleneck and slow shuffle spills.
- *Approach 2:* Stage into splittable NDJSON/Parquet, configure `spark.driver.memory=4g`, enable Adaptive Query Execution (`spark.sql.adaptive.enabled=true`), and tune joins/windows explicitly.
#### Final Solution
- Configured Spark 3.5.7 with `4g` driver memory and AQE enabled in `scripts/run_spark_rubric.py`, completing 4.04M-row join/window/MLlib jobs smoothly and verifying Spark vs Python parity within `1e-9` tolerance (`tests/test_s02_batch_spark.py`, `tests/test_s03_streaming_spark.py`).
#### Key Takeaways
- Convert monolithic JSON into splittable formats (NDJSON/Parquet) before Spark ingestion, size driver/executor memory explicitly, and rely on AQE + `executedPlan()` inspection for partition/shuffle tuning.

### Lesson 3: Stream Processing — Watermarking, Windowing, State Management & Recovery
#### Problem Description
- Out-of-order and late-arriving sensor readings can arrive after a 5-minute window closes; duplicate Kafka deliveries and worker restarts threaten state accuracy and memory growth.
#### Approaches Tried
- *Approach 1:* Unbounded streaming aggregation without watermarks — state grows indefinitely until OOM.
- *Approach 2:* 10-minute event-time watermark + checkpoint directory (`CHECKPOINT_ROOT`) in Spark Structured Streaming (`S03`), paired with raw HDFS archival so the Batch Layer repairs late corrections.
#### Final Solution
- Implemented `src/freewaypulse/streaming/portal_streaming.py` with bounded watermarked windows, checkpointed state, and idempotent `(layer_rank, revision)` sink upserts rather than claiming unverified cross-system exactly-once (`tests/test_s03_streaming_spark.py`).
#### Key Takeaways
- Bound streaming state with explicit watermarks and combine idempotent sinks with Lambda batch reconciliation to recover late events without unbounded memory.

### Lesson 4: Data Storage — Storage Formats, Partitioning, Compression & Hot/Cold Data
#### Problem Description
- Storing 4.04M rows as raw uncompressed JSON consumes **847.66 MB** and forces full scans on every query, while the dashboard requires low-latency point lookups on recent windows.
#### Approaches Tried
- *Approach 1:* Keep everything in raw JSON or a single NoSQL database — slow historical analytics or expensive storage.
- *Approach 2:* Hot/Cold architecture: Cold layer in HDFS using date-partitioned Parquet (`event_date=YYYY-MM-DD`, Snappy compression) for analytical pruning; Hot layer in MongoDB (`traffic_windows`, `quality_windows`, `predictions`) with atomic batch-over-stream precedence.
#### Final Solution
- Implemented HDFS Parquet partitioning + MongoDB serving schemas (`src/freewaypulse/storage/`, `scripts/run_spark_rubric.py` `pruning_plan.txt`), compressing **847.66 MB raw JSON → 27.05 MB Parquet Snappy (31.34× reduction)** and pruning a single UTC date (`21,331` rows) in **0.40s** with `PartitionFilters=true`.
#### Key Takeaways
- Use columnar compressed Parquet partitioned by date for cold analytical scans and indexed NoSQL documents for hot serving queries.

### Lesson 5: System Integration — Service Discovery, Error Handling, Backpressure & Load Balancing
#### Problem Description
- Integrating five team members' components (Kafka, Spark, HDFS, MongoDB, Dashboard) across Windows/Linux exposed UTF-8 BOM config errors, missing env vars, hardcoded `localhost` ports, and unhandled connection tracebacks.
#### Approaches Tried
- *Approach 1:* Hardcoded `localhost` addresses and raw exception propagation — breaks across containers and crashes UI when MongoDB is down.
- *Approach 2:* Kubernetes DNS service discovery (`freewaypulse-kafka:9092`, `freewaypulse-mongo:27017`), `utf-8-sig` config parsing, producer `BufferError` backpressure/bounded retries (acting as a client-side circuit breaker), and graceful UI fallback banners.
#### Final Solution
- Externalized service discovery via Kubernetes `ConfigMap`/`Secret` (`deployment/overlays/dev/`), enforced bounded retries in `PortalReplayProducer`, added graceful MongoDB error handling in `app.py`, and verified end-to-end contracts via `src/freewaypulse/integration.py` (`I02`).
#### Key Takeaways
- Use DNS-based service discovery, handle backpressure with bounded retries, and validate cross-team contracts automatically with a vertical-slice integration runner.

### Lesson 6: Performance Optimization — Caching, Query Plans, Resource Allocation & Bottlenecks
#### Problem Description
- Repeated actions on 4.04M-row DataFrames recomputed expensive window/join stages; default sort-merge joins shuffled 4M rows unnecessarily when joining against a 272-row metadata table.
#### Approaches Tried
- *Approach 1:* Default Spark join and uncached repeated passes — **13.06s** per pass and **5.53s** sort-merge join.
- *Approach 2:* Explicit `F.broadcast(meta)` join, `.cache()` with `.unpersist()` cleanup, and 3-way multi-join optimization.
#### Final Solution
- Measured on **4,040,480 rows** in Linux Spark 3.5.7 (`reports/E02/spark_results.json`): Broadcast Join ran in **9.14s** vs Sort-Merge **11.25s**, 3-way Multi-Join ran in **8.63s**, and Caching cut execution from **23.15s (cold)** to **0.86s (warm)** — a **26.8× speedup**; physical plans saved to `broadcast_plan.txt`, `sort_merge_plan.txt`, `multi_join_plan.txt`, and `pruning_plan.txt`.
#### Key Takeaways
- Verify `BroadcastHashJoin` and `PartitionFilters` in `executedPlan()`, cache only reused intermediate DataFrames, and always `.unpersist()` afterward to free executor memory.

### Lesson 7: Monitoring & Debugging — Metrics, Alerts, Log Aggregation & Root Cause Analysis
#### Problem Description
- Silent failures (e.g. unmeasured Kafka lag rendered as `0`, `winutils.exe` crashes on Windows, or `station_key=None` causing empty dashboard charts) obscured real root causes during development.
#### Approaches Tried
- *Approach 1:* Default missing metrics to `0` and inspect console logs manually.
- *Approach 2:* Structured `system_status` collection (`healthy/degraded/unavailable/unknown`), `null → "unavailable"` display contract, JSON audit manifests (`reports/<task-id>/manifest.json`), and explicit fallback logging (`fallback_reason`).
#### Final Solution
- Built structured delivery/experiment audit logs (`reports/{I01,I02,E01,E02,E03}`) and `DashboardRepository.system_status()` separating `Replay Clock` from `Wall Clock` (`docs/operations/monitoring-recovery-runbook.md`).
#### Key Takeaways
- Never substitute zero for unmeasured metrics; record machine-readable manifests, effective configs, and explicit error reasons for fast root cause analysis.

### Lesson 8: Scaling — Horizontal vs Vertical, Auto-Scaling, Resource Planning & Cost Optimization
#### Problem Description
- Running Kafka + HDFS + Spark + MongoDB + MLlib simultaneously on a laptop saturates RAM, whereas renting cloud VMs without workload measurements wastes budget.
#### Approaches Tried
- *Approach 1:* Vertical scaling on a single laptop/PC (32 GB RAM) for both streaming and heavy ML training.
- *Approach 2:* Decouple offline batch/ML training from online streaming, define explicit Kubernetes `requests`/`limits` (`250m–1000m CPU`, `512Mi–1Gi RAM` per service) ready for Horizontal Pod Autoscaling (HPA), and measure single-host bottlenecks before cloud provisioning.
#### Final Solution
- Packaged portable Kustomize overlays (`deployment/overlays/{dev,shared-pc}/`) with resource budgets so the same container images scale horizontally across Kubernetes nodes or cloud VMs only when justified by measured metrics.
#### Key Takeaways
- Measure single-node CPU/RAM/disk bottlenecks first, separate offline ML training from online serving, and enforce container resource requests/limits to control scaling costs.

### Lesson 9: Data Quality & Testing — Validation, Chronological Splits & Automated Testing
#### Problem Description
- Real traffic sensors had **849 missing speeds** and **52,682 incomplete readings** in 200k rows; moreover, an initial `randomSplit([0.8, 0.2])` on time-series MLlib training introduced look-ahead bias (training on Nov data to predict Jun).
#### Approaches Tried
- *Approach 1:* Drop bad rows silently and use `randomSplit` for MLlib evaluation.
- *Approach 2:* Retain raw values with explicit `quality_flags`, inject synthetic defects (`E01`, seed 2026) to measure flag precision/recall and carry-forward MAE, and enforce **strict chronological Train/Val/Test splits** (`Jun–Sep / Oct / Nov 2025`).
#### Final Solution
- Replaced `randomSplit` with chronological date cutoffs in `scripts/run_spark_rubric.py`, verified **28/28 unit & PySpark tests + 38 subtests**, and surfaced sensor defects transparently in the interactive Plotly demo (`reports/I03/demo_dashboard.html`).
#### Key Takeaways
- Never use random splits on time-series forecasting; combine contract unit tests, synthetic defect injection, and chronological holdout evaluation.

### Lesson 10: Security & Governance — Access Control, Secret Externalization & Audit Provenance
#### Problem Description
- Committing `.env` files, MongoDB credentials, or 847 MB raw data files into Git creates security vulnerabilities and breaks repository integrity.
#### Approaches Tried
- *Approach 1:* Store database URIs in config files checked into Git.
- *Approach 2:* Block `/data/`, `.env`, `/secrets/` in `.gitignore`, inject credentials exclusively via Kubernetes `Secret` / environment variables, fail fast on missing credentials, and track SHA-256 checksums for every raw acquisition and metadata version (`d01-v3`).
#### Final Solution
- Enforced secret externalization in `deployment/overlays/dev/configmap-secret.yaml` and `src/freewaypulse/storage/`, keeping all 847.66 MB raw data and secrets out of Git while preserving full SHA-256 lineage in `manifest.json`.
#### Key Takeaways
- Treat credentials and raw bulk data as runtime artifacts outside Git, fail fast when secrets are missing, and maintain immutable SHA-256 provenance manifests.

### Lesson 11: Fault Tolerance — Checkpoints, Idempotent Retries, Backup & Disaster Recovery
#### Problem Description
- Mid-run crashes, duplicate sink writes, stale streaming replays arriving after batch updates, or network drops during remote classroom demos can corrupt serving data or interrupt presentations.
#### Approaches Tried
- *Approach 1:* Non-idempotent database inserts and live-server-only demo tooling.
- *Approach 2:* Spark checkpoints + deterministic `_id` upserts with `(layer_rank, revision)` conflict detection (`E03`), documented `mongodump`/`mongorestore` backup drills (`P03`), and a self-contained HTML visualization fallback (`reports/I03/demo_dashboard.html`).
#### Final Solution
- Verified stale stream rejection (`stale`), restart retry idempotency (`retry`), and equal-revision payload conflict detection (`conflict`) in `src/freewaypulse/experiments/system.py` (`reports/E03/results.json`), alongside recovery runbooks in `docs/operations/monitoring-recovery-runbook.md`.
#### Key Takeaways
- Make every write idempotent via deterministic keys and semantic hashes, test crash/restart and stale-write rejection explicitly, and keep a stateless/self-contained fallback for live demos.
