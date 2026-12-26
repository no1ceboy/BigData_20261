# FreewayPulse — Final Milestone Project Report (IT4043E)

## 1. Problem Definition

### 1.1 Selected Problem
Urban freeway corridors experience recurring bottlenecks and sudden speed drops, yet loop-detector streams (Portland–Vancouver PORTAL and Caltrans PeMS District 7) suffer from missing readings, invalid occupancy values, incomplete sample counts, Daylight Saving Time (DST) clock overlaps, and late-arriving revisions. Treating every detector value as reliable creates false congestion alerts and misleading forecasts. FreewayPulse answers three operational questions over 5-minute UTC windows while keeping sensor quality explicit:
1. **WHERE?** Classify detector/station traffic states (`free`, `moderate`, `congested`, `severe`, `unknown`) alongside explicit measurement-quality flags.
2. **HOW LONG?** Detect persistent congestion episodes (≥ 3 consecutive 5-minute intervals below 40 mph) and audit natural sensor defects without fabricating zeros.
3. **WHAT NEXT?** Predict speed 15 minutes ahead (`speed_15m`) and warn of congestion onset (`onset_15m`) under strict chronological evaluation without look-ahead bias.

### 1.2 Suitability for Big Data
- **Volume:** Six months of single-corridor PORTAL I-205N 5-minute JSON (`I205N_2025-06_to_2025-11_5min.json`) is **847.66 MB** uncompressed containing **4,040,480 observed detector rows** on a single JSON array line; local 1-month development data (`data/portal-i205n-2026-11/`) contains **569,940 rows** across 30 daily files and 72 detectors; multi-corridor targets scale to ~14.3M rows (~3.2 GB).
- **Velocity:** Continuous 5-minute multi-detector streams replayed through Apache Kafka require stateful watermarking, bounded-memory streaming ingestion, and backpressure handling.
- **Variety & Veracity:** Heterogeneous inputs—PORTAL traffic JSON, versioned `d01-v3` metadata Parquet (272 detectors, 747 stations), IEM ASOS weather CSVs (`PDX`/`TTD`/`HIO`), and PeMS District 7 road-network CSVs—contain substantial real-world defects. Across all **569,940** November I-205N rows (`reports/E01/results.json`), **5,370 rows (0.94%)** have missing speed, **16 rows** have invalid speed, **968 rows** have invalid occupancy, and **129,047 rows (22.64%)** have incomplete readings (`countreadings < 15`).

### 1.3 Scope and Limitations
- Historical replay is not live traffic; `Replay Clock` is surfaced separately from `Wall Clock`.
- `volume` units remain `unresolved` (`volume_unit="unresolved"`); no vehicle totals are claimed.
- In `d01-v3/detectors.parquet`, `station_key` is `null` (`classification_status="uncertain"`) due to unverified ramp/freeway ID collisions, and `edges.parquet` contains `0` verified directed edges. PORTAL analytics therefore run at detector level, and GraphFrames (`A04`) runs on the verified PeMS District 7 highway network (Alternative B: **1,933 vertices, 1,888 edges, 45 connected components**) rather than inventing physical PORTAL edges.
- Missing or unmeasured signals remain `null` / `unavailable` and are never imputed as `0`.
- Kubernetes verification (`P02`/`P03`/`E03`) was executed on a single-node `kind` v0.33.0 / Kubernetes v1.37.0 cluster (`replicas: 1` per service); full shared-PC capacity gates (`F03`) and multi-node cloud execution remain open ([operations evidence](operations.md)).

---

## 2. Architecture and Design

### 2.1 Overall Lambda Architecture
FreewayPulse implements a **Lambda Architecture** pairing a low-latency Speed Layer (provisional results) with an authoritative Batch Layer (historical recomputation, late-data correction, and MLlib training), unified in MongoDB via atomic `(layer_rank, revision)` precedence (`batch=1 > stream=0`):

```mermaid
flowchart LR
    Raw["PORTAL JSON (4.04M rows) + Weather CSV + Metadata"] --> Replay["I01 Bounded-Chunk Producer (portal.py)"]
    Raw --> HDFS["HDFS Cold Layer: Raw JSON & Partitioned Parquet (P01)"]
    Replay --> Kafka["Apache Kafka (events.v1 & quarantine.v1)"]
    Kafka --> Stream["Spark Structured Streaming Speed Layer (S03)"]
    HDFS --> Batch["Spark Batch + MLlib + GraphFrames (S02, A01-A04)"]
    Batch -- "Saved PipelineModel" --> Stream
    Stream -- "layer=stream (rank 0)" --> Mongo["MongoDB Hot Serving Store (P01)"]
    Batch -- "layer=batch (rank 1)" --> Mongo
    Mongo --> Viz["I03 Serving UI (Streamlit & Interactive Plotly HTML)"]
```

### 2.2 Component Interaction & Reconciliation Flow
```mermaid
sequenceDiagram
    participant P as I01 Producer
    participant K as Kafka
    participant S as S03 Stream
    participant H as HDFS (P01)
    participant B as S02 Batch
    participant M as MongoDB (P01)
    participant D as I03 Dashboard

    P->>H: Archive immutable raw payload (SHA-256)
    P->>K: Emit canonical UTC event (key=detector_key)
    K->>S: Watermarked 5-min window (10m watermark)
    S->>M: Conditional upsert (layer_rank=0, rev=r)
    H->>B: Recompute date-partitioned Parquet after late/corrected rows
    B->>H: Write versioned gold + completion manifest
    B->>M: Conditional upsert (layer_rank=1, rev=r) [Batch wins]
    S-->>M: Stale stream retry (layer_rank=0) -> rejected ("stale")
    D->>M: Read-only bounded query (least-privilege reader)
```

### 2.3 Component Roles
- **Ingestion (`I01`, `src/freewaypulse/producer/portal.py`):** Streams single-line or gzipped PORTAL JSON in 64 KB chunks, hashes raw rows under `portal-json-v1` (exact Decimal canonicalization), keys Kafka messages by `detector_key`, and routes malformed records to `freewaypulse.portal.quarantine.v1`.
- **Spark Batch & Streaming (`S01`–`S03`, `A01`–`A04`):** PySpark 3.5.7 enforces shared validation (`portal_validation.py`), exact-grid lags/windows, pivot/unpivot quality summaries, completeness-weighted custom aggregation, UDF vs native speed classification, Broadcast/Sort-Merge/3-way joins, watermarking, MLlib forecasting, and GraphFrames analysis.
- **Distributed Cold & Hot Storage (`P01`, `src/freewaypulse/storage/`):** Apache Hadoop HDFS 3.4.1 stores raw payloads and UTC date-partitioned Parquet (`event_date=YYYY-MM-DD`); MongoDB 8.0.17 stores `traffic_windows`, `quality_windows`, `predictions`, `system_status`, and `run_manifests` with atomic precedence and conflict detection.
- **Deployment & Visualization (`P02`, `P03`, `I03`):** Portable Kustomize overlays (`deployment/overlays/{base,dev,shared-pc,cloud}/`) deploying StatefulSets with PVCs for Kafka, HDFS, and MongoDB plus a read-only Streamlit Deployment (`src/freewaypulse/dashboard/app.py`) and zero-server interactive Plotly fallback (`reports/I03/demo_dashboard.html`).

---

## 3. Implementation Details

### 3.1 Source Code Organization & Spark Rubric Coverage

| Package / Script | Role | Key Entry Points & Tests |
|---|---|---|
| `src/freewaypulse/producer/` | Bounded-chunk PORTAL & PeMS Kafka replay | `portal.py`, `replay.py`; `tests/test_portal_producer.py` |
| `src/freewaypulse/streaming/` | S01 canonical validation, S03 watermarked streaming | `portal_validation.py`, `portal_streaming.py`, `engine.py`; `tests/test_s01_validation*.py`, `tests/test_s03_streaming*.py` |
| `src/freewaypulse/batch/` | S02 batch aggregates, weather as-of join, benchmarks | `aggregates.py`, `weather_join.py`, `benchmarks.py`, `job.py`; `tests/test_s02_batch_spark.py` |
| `src/freewaypulse/analytics/` | A01 congestion, A02 causal features, A03 MLlib, A04 Graph | `portal_conditions.py`, `features.py`, `models.py`, `graph.py`; `tests/test_analytics_ml_graph.py` |
| `src/freewaypulse/storage/` | P01 HDFS archive, canonical IDs, atomic Mongo publisher | `archive.py`, `identity.py`, `mongo.py`, `publish.py`, `service.py`; `tests/storage_acceptance.py` |
| `src/freewaypulse/dashboard/` | I03 Streamlit serving UI & bounded read-only repository | `app.py`, `repository.py`; `tests/test_dashboard.py` |
| `src/freewaypulse/experiments/` | E01 quality/recovery, E02 Spark parity, E03 reconciliation | `quality.py`, `spark.py`, `system.py`; `tests/test_experiments.py` |
| `scripts/` | Docker Spark rubric runner, K8s ops drills, Plotly demo | `run_spark_rubric.py`, `run_spark_docker.ps1`, `ops_drill.py`, `build_demo_html.py` |

#### Spark Intermediate Skills Coverage Map
Full Spark benchmark narrative, exact physical plans, and `R02` traceability are in the [R02 Spark & Optimization Report](spark.md) and `reports/E02/e08-e09-plans.txt`.
- **Complex Aggregations:** Window functions (`lag`, `lead`, `stddev_pop`, rolling 15/30/60m) in `batch/aggregates.py` and `scripts/run_spark_rubric.py`; fixed-category **Pivot & Unpivot** (`pivot()` + `stack(4, ...)`) verified in `reports/E02/results.json` (`E08d`: round-trip `19 == 19`, zero categories preserved, `E08_PIVOT_DAILY_QUALITY`); **Custom Aggregation** (`combineByKey` mergeable partial sums vs native SQL completeness-weighted mean) verified in `reports/E02/results.json` (`E08c`, 3 reps, parity ≤ `1e-9`: Native **0.2799s** vs Custom **0.3757s**).
- **Advanced Transformations:** Multi-stage chained pipeline (raw JSON → validation → metadata broadcast join → quality grid → causal weather as-of join → features) plus **Custom UDF** (`classify_speed_udf_spark`) benchmarked against native `F.when` (`classify_speed_native_spark`) in `reports/E02/results.json` (`E08b`, 3 reps, exact SHA-256 parity: Native **0.1430s** vs UDF **0.2988s**, **2.09× faster** on Linux F02 and **12.5×** on Windows; native chosen default).
- **Join Operations:** Broadcast Join (`BroadcastHashJoin`, **9.14s**), Sort-Merge Join (`SortMergeJoin`, **11.25s**), and 3-way Multi-Join (**8.63s**) measured on 4,040,480 rows (`reports/E02/*_plan.txt`), plus controlled 3-rep fixture equality check in `reports/E02/results.json` (`E06`: Broadcast **0.2064s** vs Sort-Merge **0.2437s**, SHA-256 `6a0bfd76...`).
- **Performance Optimization:** Date partition pruning (`PartitionFilters=true`, **0.40s** on 21,331 rows), Snappy Parquet (**31.34×** compression), `.cache()` cold/warm (**23.15s → 0.86s**, **26.8×** speedup on 4.04M rows) contrasted honestly with 19-row fixture caching (`E08a`: **0.6042s** cached vs **0.4412s** uncached, materialization > reuse), and **Catalog Bucketing** (`E08e`: verified `supported=true`, `bucketBy(4, detector_key)`, Spark 3.5.7, `E08_BUCKETING_TABLE_PLAN`). `StorageLevel` comparison and **Cost-Based Optimization** (`spark.sql.cbo.enabled=true`, `ANALYZE TABLE COMPUTE STATISTICS`) remain wired in `scripts/run_spark_rubric.py` awaiting the next Linux Docker Spark rerun.
- **Stream Processing:** Real Spark `readStream`/`writeStream` with 10-minute `withWatermark` and checkpoints in `streaming/engine.py` (`append` and `complete` verified in PeMS checkpoint `reports/checkpoint/`); PORTAL `append`/`update`/`complete` semantics verified in `reports/S03/results.json` and `reports/E02/results.json` (`E09`: `append: 4, update: 9, complete: 18`), and real Spark `writeStream` multi-mode + checkpoint-restart tests added in `tests/test_s03_streaming_spark.py`.
- **Advanced Analytics:** Spark MLlib (`LinearRegression`, `GBTRegressor`, `LogisticRegression`, `GBTClassifier`) on 4.04M rows (`reports/A03/mllib_results.json`; `scripts/run_spark_rubric.py` updated to enforce exact 300s timestamp intervals and separate true congestion onset from congested state on next Docker run) and Spark GraphFrames JVM (`reports/A04/graphframes_results.json`; `pageRank` and `shortestPaths` added alongside `connectedComponents`).

### 3.2 Environment-Specific Configuration
Configuration is strictly externalized outside application code via Kubernetes `ConfigMap`/`Secret` and `.env` templates (`.env.example`):

| Overlay (`deployment/overlays/`) | Namespace | StatefulSet PVCs | Intended Target & Status |
|---|---|---|---|
| `base/` | — | Kafka, HDFS, MongoDB StatefulSets + Streamlit Deployment | Shared manifest base; pins `apache/hadoop:3.4.1`, `apache/kafka:3.9.1`, `mongo:8.0.17` by SHA-256 digest |
| `dev/` | `freewaypulse-dev` | 2 GiB Kafka, 5 GiB HDFS, 2 GiB MongoDB | Verified on single-node `kind` v0.33.0 / K8s v1.37.0 (4 ready pods, 3 bound PVCs) |
| `shared-pc/` | `freewaypulse-shared` | 2 GiB Kafka, 5 GiB HDFS, 2 GiB MongoDB | Rendered & dry-run verified; awaits target-host `F03` recheck |
| `cloud/` | `freewaypulse-cloud` | 20 GiB HDFS claim (configurable storage class) | Rendered & dry-run verified; Linux Kubernetes fallback |

Credentials are never stored in Git: `freewaypulse-mongo-admin` initializes admin auth on fresh volumes, and `deployment/ops/dashboard-reader.yaml` provisions a least-privilege `freewaypulse-serving` reader verified to read data and be denied writes (`docs/operations/kubernetes-and-cloud.md`).

### 3.3 Deployment Strategy & Monitoring Setup
- **Deployment:** Single pinned worker image (`deployment/f02/Dockerfile`), offline batch/ML jobs run as bounded Kubernetes Jobs scheduled separately from online streaming, and zero-server Plotly HTML (`reports/I03/demo_dashboard.html`) serves as a network-independent classroom fallback alongside live Streamlit (`src/freewaypulse/dashboard/app.py`). See [Kubernetes and cloud runbook](../operations/kubernetes-and-cloud.md).
- **Monitoring & Recovery:** `system_status` tracks `kafka_lag`, `replay_event_time_utc` vs `observed_at_utc`, `error_count`, and status (`healthy`/`degraded`/`unavailable`/`unknown`), explicitly rendering unmeasured counters as `unavailable` rather than `0`. Executable K8s drills in `scripts/ops_drill.py` verify `mongodump`/HDFS backup checksums, pod replacement recovery, and mid-publication crash retries (`docs/operations/monitoring-recovery-runbook.md`). Live cluster alerting (Prometheus/Grafana) and external TLS endpoints remain target-host gates ([R04 operations evidence](operations.md)).

### 3.4 Consolidated Measured Results

| Experiment / Task | Dataset / Scope | Measured Evidence (`reports/`) |
|---|---|---|
| **E01 · Data Quality & Recovery** | 569,940 real PORTAL Nov rows (72 detectors, 30 files; 564,554 clean + 28,394 injected faults at 5%, seed 2026) | Natural profile: **22.64%** incomplete readings (`129,047`), **0.94%** missing speed (`5,370`), `968` invalid occupancy. Injected detection: **Precision 1.0, Recall 1.0** (`TP=28,394`). 1-step causal carry-forward recovered **8,946** missing slots (`531` long gaps unrecovered), lifting coverage **94.97% → 96.56%** with overall **MAE 2.7157 mph (RMSE 4.4385)** and congested `<40 mph` **MAE 5.6321 mph** (`reports/E01/results.json`). |
| **E02 · Spark Joins & Multi-Join** | 4,040,480 PORTAL rows + 272 detectors + weather | Broadcast Join: **9.14s** vs Sort-Merge: **11.25s**; 3-way Multi-Join: **8.63s** (`reports/E02/*_plan.txt`). |
| **E02 · Spark Cache, Pruning & Compression** | 4,040,480 PORTAL rows | Cache cold **23.15s → warm 0.86s** (**26.8×** speedup); 1-day partition-pruned read (`21,331` rows, `PartitionFilters=true`) in **0.40s**; **847.66 MB JSON → 27.05 MB Parquet Snappy (31.34×)**. |
| **E02 / R02 · Linux F02 Spark Matrix (3 reps)** | `portal_v1` fixture (PySpark 3.5.7, `local[2]`, `AQE=true`) | **Bucketing (`E08e`):** `supported=true`, 4 buckets (`E08_BUCKETING_TABLE_PLAN`). **UDF vs Native (`E08b`):** Native **0.1430s** vs UDF **0.2988s** (**2.09×** faster on Linux; **12.5×** on Windows). **Custom `combineByKey` vs Native (`E08c`):** Native **0.2799s** vs Custom **0.3757s** (parity ≤ `1e-9`). **Pivot/Unpivot (`E08d`):** `19 == 19`. **Cache (`E08a`):** 19-row negative (**0.6042s** cached vs **0.4412s** uncached). See `reports/E02/results.json` and [spark.md](spark.md). |
| **S02 / S03 · Batch & Stream Parity** | `portal_v1` fixture (PySpark 3.5.7) | Pivot/unpivot round-trip (`19 == 19`), custom `combineByKey` vs native parity, UDF vs native parity, batch/stream feature parity within `1e-9`, streaming modes (`append: 4, update: 9, complete: 18`), restart determinism (`reports/S02/results.json`, `reports/S03/results.json`). |
| **A03 · Spark MLlib (Chronological)** | Train Jun–Sep (`2,626,863`) / Val Oct (`716,942`) / Test Nov (`637,387`) | `speed_15m`: Persistence MAE **3.8709** (RMSE **7.2194**) vs **LR MAE 3.4634 (RMSE 6.3481)** vs **GBT MAE 3.5943 (RMSE 6.4282)**; `onset_15m` (prior level label `<40 mph`): **LR PR-AUC 0.8683**, **GBT PR-AUC 0.8789** (`reports/A03/mllib_results.json`; exact-grid & non-congested onset split fixed in `run_spark_rubric.py` for next Docker run). |
| **A04 · Spark GraphFrames** | PeMS District 7 (Alternative B) | `graphframes-spark` JVM: **1,933 vertices, 1,888 edges, 45 connected components** (`reports/A04/graphframes_results.json`). |
| **I02 · Vertical Slice Oracle** | `tests/fixtures/portal_v1` (in-memory Kafka/Mongo slice) | **40/40 oracle assertions passed** (`reports/I02/results.json`). |
| **P02 · Kubernetes Overlay Deploy** | Single-node `kind` v0.33.0 / K8s v1.37.0 (`dev`/`shared-pc`/`cloud`) | All 3 overlays rendered & dry-run passed; `dev` ran **4/4 ready pods** (`kafka`, `hdfs`, `mongo`, `dashboard`), **3 bound PVCs**, Kafka 2/2 exact payloads, Streamlit `ok` (`reports/P02/local-k8s/results.json`). |
| **P03 · K8s Backup, Restore & Auth** | Real MongoDB + HDFS StatefulSets (`local-k8s`) | Export **2.10s**, restore **10.28s**, SHA-256 + 2/2 indexes matched; pod replacement recovery **2.84s (MongoDB)** and **58.13s (HDFS NameNode safe mode)**; unauthenticated read **denied** (`reports/P03/local-k8s/results.json`). |
| **E03 · K8s Mid-Write Crash Retry** | Real P01 publisher Job on HDFS + MongoDB (`local-k8s`) | First pod committed 1 row and exited `42`; retry pod recovered all 3 expected batch rows in **41.18s** with **0 duplicates** and **3/3 stale stream writes rejected** (`reports/E03/local-k8s/results.json`). |

---

## 4. Lessons Learned

### Lesson 1: Data Ingestion — Streaming Large Single-Line JSON, Late Data, Duplicates & Versioning
#### Problem Description
- The 6-month PORTAL file (`I205N_2025-06_to_2025-11_5min.json`) is **847.66 MB** (4,040,480 rows) on a single JSON array line, paired with heterogeneous weather CSVs (`PDX`/`TTD`/`HIO`) and versioned metadata (`d01-v3`).
- Naive `json.load()` or Spark `multiLine=True` risks driver OOM; DST repeated local hours (`-07:00` vs `-08:00`), duplicate deliveries, and conflicting payload revisions corrupt downstream state.
#### Approaches Tried
- *Approach 1:* Full-file in-memory load with `json.load()` / `pandas` — fast on 20-row fixtures, unsafe at 847 MB–3.2 GB.
- *Approach 2:* Bounded `64 KB` chunk JSON scanner with `portal-json-v1` exact Decimal canonicalization, deterministic UTC `event_id`/`revision_id`, and a dedicated Kafka quarantine topic (`freewaypulse.portal.quarantine.v1`).
#### Final Solution
- Implemented `iter_portal_raw_rows()` and `PortalReplayProducer` (`src/freewaypulse/producer/portal.py`), streaming all **4,040,480 rows** into splittable NDJSON in ~3 minutes without OOM while routing malformed/ambiguous records to quarantine (`tests/test_portal_producer.py`).
#### Key Takeaways
- Always stream-parse monolithic raw feeds in bounded chunks, normalize timestamps to UTC while preserving offsets, and separate transport quarantine from analytical quality flags.

### Lesson 2: Data Processing with Spark — Memory Management, Partition Tuning, AQE & CBO
#### Problem Description
- Processing 4.04M rows with Spark's default `1g` driver heap and monolithic JSON input caused single-partition bottlenecks and shuffle memory pressure; uninspected join plans risked unnecessary shuffles.
#### Approaches Tried
- *Approach 1:* Default `spark.driver.memory=1g`, `multiLine=True` JSON, no statistics — poor parallelism and slow shuffles.
- *Approach 2:* Stage to splittable NDJSON/Parquet, size `spark.driver.memory=4g`, enable **AQE** (`spark.sql.adaptive.enabled=true`) and **Cost-Based Optimization (CBO)** (`spark.sql.cbo.enabled=true`, `ANALYZE TABLE ... COMPUTE STATISTICS`), and inspect `executedPlan()`.
#### Final Solution
- Completed 4.04M-row join, window, and MLlib runs smoothly on Spark 3.5.7 with `4g` driver memory and AQE (`reports/E02/spark_results.json`), verified Spark-vs-Python parity within `1e-9` (`S02`/`S03`), and added explicit CBO statistics + bucketing probes to `scripts/run_spark_rubric.py`.
#### Key Takeaways
- Convert single-line JSON to splittable formats before Spark ingestion, size heap explicitly, and combine AQE with catalog statistics (`ANALYZE TABLE`) and physical-plan verification rather than guessing optimizer behavior.

### Lesson 3: Stream Processing — Watermarking, Output Modes, State Management & Recovery
#### Problem Description
- Late-arriving sensor readings can cross 5-minute window boundaries; unbounded streaming aggregation grows state indefinitely, and cross-system exactly-once between Kafka, Spark, and MongoDB is difficult to guarantee honestly.
#### Approaches Tried
- *Approach 1:* Unbounded `complete` aggregations without watermarks — memory grows without limit.
- *Approach 2:* 10-minute event-time watermark (`withWatermark`), explicit output-mode selection (`append` for finalized windows, `update` for provisional updates, bounded `complete` for fixed detector sets), checkpointed state (`CHECKPOINT_ROOT`), and raw HDFS archival so Batch repairs late corrections.
#### Final Solution
- Implemented watermarked 5-minute windows in `src/freewaypulse/streaming/portal_streaming.py` (`reports/S03/results.json`: `append=4, update=9, complete=18`, bounded eviction verified) and PeMS checkpoint restart (`reports/checkpoint/`), plus real Spark `writeStream` multi-mode restart tests in `tests/test_s03_streaming_spark.py`, relying on idempotent `(layer_rank, revision)` sinks rather than over-claiming end-to-end exactly-once.
#### Key Takeaways
- Bound streaming state with watermarks, choose output modes deliberately (`append` vs `update` vs bounded `complete`), and pair idempotent sinks with Lambda batch reconciliation instead of claiming unverified cross-system exactly-once.

### Lesson 4: Data Storage — Storage Formats, Partitioning, Compression & Hot/Cold Data
#### Problem Description
- Raw uncompressed JSON (**847.66 MB**) forces full scans for every analytical query, while the dashboard needs fast indexed lookups of recent detector/station states.
#### Approaches Tried
- *Approach 1:* Keep raw JSON for batch queries or store all historical rows in MongoDB — slow scans or inflated hot-store footprint.
- *Approach 2:* Hot/Cold split: HDFS Cold Layer using UTC date-partitioned Parquet (`event_date=YYYY-MM-DD`, Snappy compression) paired with a MongoDB Hot Serving Layer indexed on `(entity_key, window_start_utc)` with atomic batch-over-stream precedence.
#### Final Solution
- Measured **847.66 MB JSON → 27.05 MB Parquet Snappy (31.34× compression)** and **0.40s** 1-day partition-pruned scan (`PartitionFilters=true`, 21,331 rows) in `reports/E02/pruning_plan.txt`, with HDFS/MongoDB StatefulSets and PVCs verified in `reports/P02/local-k8s/results.json`.
#### Key Takeaways
- Store immutable cold history in date-partitioned columnar Parquet for pruning and compression, and serve hot point queries from indexed NoSQL collections with deterministic precedence.

### Lesson 5: System Integration — Service Discovery, Error Handling, Backpressure & Load Balancing
#### Problem Description
- Integrating five owners' components across Windows/Linux broke on hardcoded `localhost` ports, UTF-8 BOM configs, HDFS safe-mode startup delays, and unhandled MongoDB connection failures.
#### Approaches Tried
- *Approach 1:* Hardcoded hostnames, naive retries, and checking only DataNode liveness for HDFS readiness.
- *Approach 2:* Kubernetes DNS service discovery (`freewaypulse-kafka`, `freewaypulse-hdfs`, `freewaypulse-mongo`, `freewaypulse-dashboard`) with ClusterIP Service load balancing, `utf-8-sig` config parsing, HDFS readiness probes checking both DataNode live count and NameNode safe mode, bounded producer backpressure/retry limits (with fail-fast terminal error reporting in lieu of a dedicated service-mesh circuit breaker), and graceful Streamlit error banners.
#### Final Solution
- Verified DNS service discovery and readiness across 4 K8s services (`reports/P02/local-k8s/results.json`), updated the HDFS readiness probe after the first restore trial caught NameNode safe mode blocking writes, and validated cross-component schemas in `src/freewaypulse/integration.py` (`40/40` oracle assertions).
#### Key Takeaways
- Rely on Kubernetes DNS + ClusterIP Services for discovery and pod routing, write readiness probes that verify actual writeability (e.g., HDFS exiting safe mode), and distinguish bounded retry/fail-fast handling from a full distributed circuit breaker.

### Lesson 6: Performance Optimization — Caching, Query Plans, Resource Allocation & Bottlenecks
#### Problem Description
- Repeated Spark actions over 4.04M rows recomputed window/join stages, and unguided joins risked expensive sort-merge shuffles against a tiny 272-row metadata table.
#### Approaches Tried
- *Approach 1:* Default uncached repeated passes and sort-merge join (`11.25s`).
- *Approach 2:* Explicit `F.broadcast(meta)` (`9.14s`), 3-way multi-join (`8.63s`), `.persist()`/`.cache()` with explicit `.unpersist(blocking=True)`, and physical plan verification (`broadcast_plan.txt`, `sort_merge_plan.txt`, `multi_join_plan.txt`, `pruning_plan.txt`).
#### Final Solution
- Caching cut repeated 4.04M-row window counts from **23.15s (cold)** to **0.86s (warm)** (**26.8× speedup**), Broadcast beat Sort-Merge by 18.8%, and `run_spark_rubric.py` now also benchmarks `MEMORY_ONLY` vs `MEMORY_AND_DISK`, UDF vs native SQL, custom `combineByKey` vs native SQL, and `bucketBy` catalog joins.
#### Key Takeaways
- Verify `BroadcastHashJoin` and `PartitionFilters` directly in `executedPlan()`, persist only reused intermediate DataFrames, always `.unpersist()`, and prefer native Spark SQL expressions over Python UDFs unless business logic requires custom code.

### Lesson 7: Monitoring & Debugging — Metrics, Alerts, Log Aggregation & Root Cause Analysis
#### Problem Description
- Rendering unmeasured Kafka lag as `0`, Windows `winutils.exe` crashes, `station_key=None` silent empty charts, and HDFS safe-mode write errors obscured real root causes during integration.
#### Approaches Tried
- *Approach 1:* Default missing metrics to `0` and debug solely via ad-hoc stdout logs.
- *Approach 2:* Structured `system_status` documents (`null → "unavailable"`), machine-readable JSON audit manifests (`reports/<task-id>/manifest.json`), K8s pod-UID / exit-code / step-timing capture (`scripts/ops_drill.py`), and explicit `fallback_reason` recording.
#### Final Solution
- Captured pod UIDs, exit code `42`, and recovery latencies in `reports/E03/local-k8s/results.json` and `reports/P03/local-k8s/results.json`, separated `Replay Clock` from `Wall Clock` in `DashboardRepository`, and documented alerting thresholds/Prometheus/centralized log aggregation as explicit target-host gates rather than claiming unimplemented alert rules.
#### Key Takeaways
- Never disguise unmeasured telemetry as zero; emit structured manifests with exact exit codes, UIDs, and timestamps, and tie alert thresholds to measured baseline runs before enabling automated paging.

### Lesson 8: Scaling — Horizontal vs Vertical, Auto-Scaling, Resource Planning & Cost Optimization
#### Problem Description
- Co-locating Kafka, HDFS, Spark, MongoDB, and MLlib training on a single laptop saturates RAM, while provisioning cloud VMs without baseline utilization measurements risks unnecessary cost.
#### Approaches Tried
- *Approach 1:* Run streaming, batch, and ML training simultaneously on one host.
- *Approach 2:* Schedule offline Spark batch/MLlib Jobs separately from online services, enforce explicit Kubernetes `requests`/`limits` and PVC sizing across `dev`/`shared-pc`/`cloud` overlays, and defer HPA/cloud scaling until measured multi-rate (`E10`) load curves justify extra nodes.
#### Final Solution
- Delivered portable Kustomize overlays (`deployment/overlays/{dev,shared-pc,cloud}/`) with explicit resource budgets and documented the 6-gate capacity & cloud-migration decision protocol (`docs/operations/kubernetes-and-cloud.md`). Multi-rate scaling (`E10`) and live HPA remain honest next steps for the target host.
#### Key Takeaways
- Separate offline batch/ML compute from online serving, size requests/limits before enabling HPA, and measure single-host CPU/RAM/disk/lag bottlenecks before spending on horizontal cloud scale-out.

### Lesson 9: Data Quality & Testing — Validation, Chronological Splits & Automated Testing
#### Problem Description
- Real PORTAL data exhibited **22.64% incomplete readings** (`129,047/569,940` rows) and **0.94% missing speeds** (`5,370` rows); early MLlib prototyping also uncovered two subtle methodological traps: `randomSplit` look-ahead leakage and row-index `lead(3)` jumping across missing time gaps.
#### Approaches Tried
- *Approach 1:* Drop defective rows silently, evaluate `E01` on a tiny 10-row sample, and use `randomSplit` / row-index `lead(3)` for MLlib.
- *Approach 2:* Profile natural defects separately from large-scale deterministic fault injection (`E01` on 569,940 real rows), enforce strict chronological Train/Val/Test splits (`Jun–Sep / Oct / Nov`), enforce exact 300s timestamp intervals and non-congested onset cohorts in `run_spark_rubric.py`, and run unit + contract + Spark parity tests.
#### Final Solution
- Measured real `E01` results on **569,940 rows** (`28,394` injected faults: Precision 1.0, Recall 1.0; 1-step causal carry-forward MAE **2.7157 mph** overall vs **5.6321 mph** when `<40 mph`, proving why carry-forward must stay isolated from raw truth) and verified contract/unit/Spark parity test suites.
#### Key Takeaways
- Keep natural defect profiling separate from synthetic fault injection, never use `randomSplit` or gap-blind row-index lags on time series, and pair unit/contract tests with real-scale quality experiments.

### Lesson 10: Security & Governance — Access Control, Secret Externalization & Audit Provenance
#### Problem Description
- Hardcoded MongoDB URIs, unauthenticated database reads, or accidental Git commits of `.env` files and 847 MB raw data compromise security and repository hygiene.
#### Approaches Tried
- *Approach 1:* Embed credentials in Compose/config files and connect the dashboard with admin privileges.
- *Approach 2:* Externalize credentials via Kubernetes `Secret` (`freewaypulse-mongo-admin`, `freewaypulse-serving`), enforce least-privilege RBAC (dedicated read-only MongoDB user for Streamlit verified to be denied writes), block `/data/`, `.env`, and `/secrets/` in `.gitignore`, and maintain SHA-256 provenance manifests.
#### Final Solution
- Verified unauthenticated MongoDB read denial (`unauthenticated_read_denied: true` in `reports/P03/local-k8s/results.json`) and least-privilege reader enforcement (`deployment/ops/dashboard-reader.yaml`), while explicitly scoping TLS transport encryption, at-rest encryption, credential rotation, and compliance review to the target-host/cloud deployment gate.
#### Key Takeaways
- Externalize all secrets, separate admin vs read-only database identities, record SHA-256 lineage for every dataset/backup, and state encryption/compliance boundaries explicitly rather than assuming dev transports are production-secure.

### Lesson 11: Fault Tolerance — Checkpoints, Idempotent Retries, Replication, Backup & Disaster Recovery
#### Problem Description
- Mid-write publisher crashes, stale stream replays arriving after batch corrections, pod restarts, and classroom network drops can corrupt serving data or halt demos.
#### Approaches Tried
- *Approach 1:* Non-idempotent inserts, ephemeral container storage, and live-server-only presentation demos.
- *Approach 2:* PersistentVolumeClaims for Kafka/HDFS/MongoDB StatefulSets, deterministic `_id` atomic `(layer_rank, revision)` upserts (`P01`), executable `mongodump` + HDFS SHA-256 backup/restore drills (`P03`), Kubernetes Job crash-retry drills (`E03`), and a self-contained Plotly HTML fallback (`I03`).
#### Final Solution
- Proved real K8s recovery on `local-k8s`: `P03` exported in **2.10s**, restored in **10.28s** with matching SHA-256 and indexes, and survived MongoDB (**2.84s**) and HDFS (**58.13s**) pod replacement; `E03` survived publisher exit `42` mid-batch with **0 duplicates** and **3/3 stale stream rejections** (`reports/E03/local-k8s/results.json`). Because `dev` uses `replicas: 1`, multi-node replication and whole-host disaster recovery require multi-node Kubernetes or cloud storage replication.
#### Key Takeaways
- Design every write to be idempotent under deterministic keys and layer precedence, rehearse actual pod kills and backup restores (including NameNode safe mode), and be transparent that single-node PVCs protect against pod restarts—not physical host failure.

---

## Appendix A — Course Spark Checklist (`file:line` Traceability)

Every Spark rubric item maps directly to repository code and measured evidence (full `R02` breakdown in [spark.md](spark.md)):

| Rubric Item | Source Location (`file:line`) | Verification / Measured Evidence |
|---|---|---|
| **Window functions & rolling stats** | `src/freewaypulse/batch/aggregates.py:387` (`compute_exact_grid_lags_and_windows_spark`) | `reports/S02/results.json`; `≤ 1e-9` batch/stream parity (`test_s03_streaming_spark.py:56`) |
| **Pivot & Unpivot** | `src/freewaypulse/batch/aggregates.py:480` (`pivot_and_unpivot_daily_quality_spark`) | `reports/E02/results.json` (`E08d`: `19 == 19`, zero categories preserved); `E08_PIVOT_DAILY_QUALITY` |
| **Custom aggregation (`combineByKey` vs native)** | `src/freewaypulse/batch/aggregates.py:547`, `:506` | `reports/E02/results.json` (`E08c`, 3 reps: Native **0.2799s** vs Custom **0.3757s**, parity ≤ `1e-9`) |
| **Multi-stage chained transforms** | `src/freewaypulse/batch/job.py`, `src/freewaypulse/batch/weather_join.py:78` | `reports/S02/spark-plans.txt` (`isFinalPlan=true`) |
| **Custom UDF vs Native SQL** | `src/freewaypulse/batch/aggregates.py:60` (`classify_speed_udf_spark`), `:38` (`classify_speed_native_spark`) | `reports/E02/results.json` (`E08b`, 3 reps: Native **0.1430s** vs UDF **0.2988s**, **2.09×** Linux F02 / **12.5×** Windows) |
| **Broadcast, Sort-Merge & Multi-Join** | `src/freewaypulse/batch/benchmarks.py:21`, `scripts/run_spark_rubric.py:86` | 4.04M rows: **9.14s** vs **11.25s**, 3-way **8.63s** (`reports/E02/*_plan.txt`); fixture `E06` SHA-256 equal |
| **Partition pruning** | `src/freewaypulse/batch/benchmarks.py:60`, `reports/E02/pruning_plan.txt` | `PartitionFilters=true`, 1-day read (`21,331` rows) in **0.40s**; **31.34×** Snappy Parquet compression |
| **Bucketing** | `src/freewaypulse/batch/benchmarks.py:123` (`run_bucketing_probe`) | `reports/E02/results.json` (`E08e`: `supported=true`, 4 buckets, Spark 3.5.7, `E08_BUCKETING_TABLE_PLAN`) |
| **Caching & persistence** | `src/freewaypulse/batch/benchmarks.py:99`, `scripts/run_spark_rubric.py:86` | 4.04M rows: **23.15s → 0.86s** (**26.8×**); 19-row negative (**0.6042s** vs **0.4412s**) |
| **Query plans, AQE & CBO** | `src/freewaypulse/batch/benchmarks.py:16`, `scripts/run_spark_rubric.py:292`, `reports/E02/e08-e09-plans.txt` | Finalized AQE plans verified; `ANALYZE TABLE` CBO wired in `run_spark_rubric.py` (awaiting next Docker rerun) |
| **Structured Streaming, output modes, watermark & state** | `src/freewaypulse/streaming/portal_streaming.py:68`, `:634`, `:654`; `src/freewaypulse/streaming/engine.py:145`, `:298`; `tests/test_s03_streaming_spark.py:216` | `E09` (`append: 4, update: 9, complete: 18`), `reports/S03/state-metrics.json` (+3h eviction), PeMS checkpoint (`reports/checkpoint/`); Spark `writeStream` multi-mode + restart test added |
| **Spark MLlib** | `scripts/run_spark_rubric.py:336`, `src/freewaypulse/analytics/models.py` | Chronological 4.04M rows (`reports/A03/mllib_results.json`: LR MAE **3.4634** vs Persistence **3.8709**); exact-grid + non-congested onset fixed in script for next Docker rerun |
| **Spark GraphFrames** | `scripts/run_spark_rubric.py:496`, `src/freewaypulse/analytics/graph.py` | `graphframes-spark` JVM on PeMS D7 (`reports/A04/graphframes_results.json`: **1,933** vertices, **1,888** edges, **45** components); `pageRank`/`shortestPaths` wired |
| **Statistical & time-series analysis** | `src/freewaypulse/batch/aggregates.py:387`, `src/freewaypulse/experiments/quality.py` | Rolling `stddev_pop`/means/deltas; real 569,940-row `E01` natural defect audit & carry-forward MAE (**2.72** overall vs **5.63 mph** `<40 mph`) |

---

## Appendix B — Fault-Tolerance & Replication Coverage

Replication handles node/pod availability; **replication is not backup** (deletions or buggy overwrites propagate to every replica). The table below states exactly what is verified versus out of scope in the current single-node `kind` deployment:

| Protection Area | Current Verified State | Measured Evidence | Explicit Limit / Gap |
|---|---|---|---|
| **Failure Recovery (Crash Retry)** | **Verified** | `E03` publisher Job exited `42` after 1 committed batch row; K8s retry pod completed all 3 expected batch rows in **41.18s** with **0 duplicates** and **3/3 stale stream rejections** (`reports/E03/local-k8s/results.json`). | Covers publisher pod failure; Kafka broker-offset and physical-host failure not yet tested. |
| **Pod Replacement Recovery** | **Verified** | `P03` replaced MongoDB (**2.84s**) and HDFS (**58.13s**, including NameNode safe-mode exit) pods while preserving PVC data (`reports/P03/local-k8s/results.json`). | Single-node PVCs protect against pod restart, not host disk failure. |
| **Replication** | **Single Replica (`replicas: 1`)** | `deployment/overlays/base/hdfs-site.xml` (`dfs.replication=1`), `kafka.yaml`, `mongodb.yaml` (`replicas: 1`). | No multi-DataNode or multi-broker replication verified yet; requires multi-node K8s/VMs (`cloud/` overlay). |
| **Backup & Restore** | **Verified** | `P03` `mongodump` + HDFS fixture exported (**2.10s**), SHA-256 verified, and restored (**10.28s**) into isolated DB/path with **2/2 indexes** matched; unauthenticated read **denied** (`reports/P03/local-k8s/results.json`). | Synthetic backup fixture; automated scheduled off-host backup retention pending target host. |
| **Disaster Recovery (Host Loss)** | **Not Protected** | `dev` runs on one laptop (`kind` v0.33.0) with local PVCs and manual backups. | Whole-host loss or unexported PVC corruption cannot be recovered until off-host backups and multi-node storage are provisioned. |
