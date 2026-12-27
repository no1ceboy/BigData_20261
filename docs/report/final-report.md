# FreewayPulse — Final Milestone Report (IT4043E)

FreewayPulse tracks traffic speed and warns about upcoming jams on Portland's I-205 North freeway using real 5-minute road-sensor data from PORTAL.

---

## 1. Problem Definition

### 1.1 Selected Problem
Freeway speed sensors drop readings, report invalid values, and sometimes send updates late or twice. If a system treats every number as clean (or turns missing speeds into `0`), it creates false traffic-jam alerts and bad forecasts.

FreewayPulse answers three questions every 5 minutes while keeping bad readings visible:
1. **Where is traffic slow?** Label each sensor as `free`, `moderate`, `congested`, `severe`, or `unknown`, with data-quality flags attached.
2. **How long does a jam last?** Find sustained jams (3 or more 5-minute slots in a row below 40 mph) and measure how often real sensors fail.
3. **What happens next?** Predict speed 15 minutes ahead and flag new jams before they start, trained only on past months and tested on a later month.

### 1.2 Why This Fits Big Data
- **Size:** Six months of I-205 North sensor data (`I205N_2025-06_to_2025-11_5min.json`) is **847.66 MB** with **4,040,480 rows** stored on a single JSON line. A one-month local subset (`data/portal-i205n-2026-11/`) has **569,940 rows** across 30 daily files and 72 sensors.
- **Speed:** New readings arrive continuously across dozens of sensors every 5 minutes, so the streaming layer needs a bounded late-data cutoff and low memory use.
- **Variety & Bad Data:** Traffic JSON archives, compressed daily feeds, Parquet partitions, and sensor metadata tables are combined in UTC. Across all **10,944,763 real rows** (`reports/E01/results_6months.json`, 3 corridors, 246 detectors, Jun–Nov 2025), **3,411,417 rows (31.17%)** had fewer than 15 polls, **172,971 (1.58%)** had missing speed, **3,568** had invalid occupancy, and **127** had invalid speed.

### 1.3 Scope and Limits
- The live stream replays historical data faster than real time. The dashboard shows **Replay Clock** and **Wall Clock** separately.
- Traffic `volume` units are unconfirmed, so the system does not report total vehicle counts.
- PORTAL metadata has no verified road-link table connecting one sensor to the next upstream or downstream sensor (`edges.parquet` has 0 verified links). Because of that, GraphFrames road-graph analysis was skipped, and each sensor is predicted on its own without neighbor links.
- Missing speeds stay blank (`unavailable` on the dashboard), never `0`.
- Kubernetes checks ran on a single-node local cluster (`kind` v0.33.0, Kubernetes v1.37.0) with 1 copy of each service. Multi-machine cloud deployment, Prometheus/Grafana alerting, and TLS are not configured.
- All experiments use PORTAL I-205 North data (plus small synthetic test fixtures for unit and crash checks).

---

## 2. Architecture and Design

### 2.1 Overall Lambda Architecture
FreewayPulse uses a **Lambda Architecture** with two paths that meet in MongoDB:
- **Speed path (top):** Kafka feeds Spark Structured Streaming for fast 5-minute updates with a 10-minute late-data cutoff. Results are marked provisional (`rank = 0`).
- **Batch path (bottom):** HDFS stores the original raw files and compressed daily Parquet tables. Spark Batch recomputes clean history, repairs late or corrected rows, and trains the forecasting models. Results are marked final (`rank = 1`).
- **Serving store:** MongoDB keeps one row per sensor and 5-minute window. When batch and stream both write the same window, **batch wins (`1 > 0`)**. Late stream retries are blocked so nothing is counted twice.

![FreewayPulse Lambda Architecture](figures/01_system_architecture.png)

### 2.2 Component Roles
- **Ingestion (`src/freewaypulse/producer/portal.py`):** Reads the giant single-line JSON in 64 KB chunks so memory stays small, converts timestamps to UTC, creates a deterministic key per reading, and sends broken rows to a quarantine topic instead of crashing.
- **Message Queue (`Apache Kafka 3.9.1`):** Buffers sensor events (`freewaypulse.portal.events.v1`) keyed by sensor ID and isolates broken rows (`freewaypulse.portal.quarantine.v1`).
- **Cold Storage (`Apache Hadoop HDFS 3.4.1`):** Keeps original raw files plus daily Parquet folders (`event_date=YYYY-MM-DD`, Snappy compression).
- **Processing & ML (`Apache Spark 3.5.7`):** Runs validation, joins, rolling windows, pivot/unpivot tables, custom aggregation, UDF comparison, streaming modes, and MLlib models (Linear Regression and Gradient Boosted Trees).
- **Hot Serving Database (`MongoDB 8.0.17`):** Serves fast dashboard queries with password authentication, a read-only dashboard user, and atomic write rules (`batch` beats `stream`).
- **Visualization (`src/freewaypulse/dashboard/app.py`):** A 4-tab Streamlit app (Overview, Traffic, Quality, System) showing KPI cards, charts, auto-discovered datasets, and clear `unavailable` labels. A standalone HTML snapshot (`reports/I03/demo_dashboard.html`) covers offline demos on all 4,040,480 rows.

### 2.3 Data Flow
```mermaid
sequenceDiagram
    participant P as Replay Producer
    participant K as Kafka
    participant S as Spark Streaming
    participant H as HDFS (Cold Store)
    participant B as Spark Batch + ML
    participant M as MongoDB (Hot Store)
    participant D as Streamlit Dashboard

    P->>H: Save immutable raw payload + checksum
    P->>K: Send UTC event (bad rows go to quarantine)
    K->>S: Group into 5-min window (10-min late cutoff)
    S->>M: Write provisional result (rank = 0)
    H->>B: Read date-partitioned Parquet
    B->>M: Write final result (rank = 1, overwrites stream)
    S-->>M: Late stream retry (rank = 0) -> rejected ("stale")
    D->>M: Read-only bounded query (<= 1,000 rows)
```

---

## 3. Implementation Details & Experiments

### 3.1 Source Code Map

| Folder / Script | What It Does | Main Files |
|---|---|---|
| `src/freewaypulse/producer/` | Streams PORTAL JSON in 64 KB chunks into Kafka | `portal.py`, `replay.py` |
| `src/freewaypulse/streaming/` | Input validation and 5-min watermarked streaming | `portal_validation.py`, `portal_streaming.py`, `engine.py` |
| `src/freewaypulse/batch/` | Windows, pivot/unpivot, joins, caching | `aggregates.py`, `benchmarks.py`, `job.py` |
| `src/freewaypulse/analytics/` | Congestion episode rules, features, MLlib wrappers | `portal_conditions.py`, `features.py`, `models.py` |
| `src/freewaypulse/storage/` | HDFS archive, stable IDs, atomic MongoDB writer | `archive.py`, `identity.py`, `mongo.py`, `publish.py` |
| `src/freewaypulse/dashboard/` | 4-tab Streamlit UI and read-only query layer | `app.py`, `repository.py` |
| `src/freewaypulse/experiments/` | Quality audit (`E01`) and Spark benchmark matrix (`E02`) | `quality.py`, `spark.py`, `system.py` |
| `scripts/` | Docker Spark runner, K8s drills, HTML demo, charts | `run_spark_rubric.py`, `ops_drill.py`, `build_demo_html.py`, `generate_report_figures.py` |

### 3.2 Environment Configuration
Passwords and endpoints stay outside application code via `.env` templates (`.env.example`) and Kubernetes overlays under `deployment/overlays/`:

| Profile | Namespace | Persistent Disks | Status |
|---|---|---|---|
| `base/` | — | Kafka, HDFS, MongoDB + Streamlit base specs | Pins image versions by SHA-256 hash |
| `dev/` | `freewaypulse-dev` | 2 GiB Kafka, 5 GiB HDFS, 2 GiB MongoDB | Verified on local `kind` v0.33.0 / K8s v1.37.0 |
| `shared-pc/` | `freewaypulse-shared` | 2 GiB Kafka, 5 GiB HDFS, 2 GiB MongoDB | Dry-run rendered; not yet run on target PC |
| `cloud/` | `freewaypulse-cloud` | 20 GiB HDFS claim (configurable) | Dry-run rendered; not deployed to cloud |

Resource budgets in `deployment/overlays/base/*.yaml` total roughly 1.8 GiB requested and 3.8 GiB limit across the 4 pods (Kafka `384–768Mi`, HDFS `768–1536Mi`, MongoDB `512–1024Mi`, Streamlit `192–768Mi`).

### 3.3 Deployment and Monitoring
- **Single worker image:** `deployment/f02/Dockerfile` packages Python and Spark dependencies together.
- **Health tracking:** MongoDB's `system_status` collection records Kafka lag, Replay Clock, Wall Clock, error count, and service state (`healthy`, `degraded`, `unavailable`, or `unknown`). Unmeasured values show as `unavailable`, never `0`.
- **Recovery drills:** `scripts/ops_drill.py` tests backup/restore checksums, pod kills, and mid-write job crashes against real Kubernetes pods. See [operations.md](operations.md), [kubernetes-and-cloud.md](../operations/kubernetes-and-cloud.md), and [monitoring-recovery-runbook.md](../operations/monitoring-recovery-runbook.md).
- **Offline fallback:** `reports/I03/demo_dashboard.html` displays the full 4,040,480-row dataset (87 detectors, June–November 2025, mean speed `56.6 mph`, `56,840` missing speeds, `1,400,255` incomplete readings) with no server required.
- **Not deployed:** Prometheus/Grafana alerts, centralized log shipping, and TLS certificates.

### 3.4 Measured Experiments and Charts

#### E01 — Real Data Quality & Simple Gap-Filling
Run on all 30 real local November 2026 files (**569,940 rows**, 72 detectors, `reports/E01/results.json`).
- **Natural defects:** `129,047` incomplete readings (**22.64%**), `5,370` missing speeds (**0.94%**), `5,370` zero-volume rows, `968` invalid occupancy rows, `16` invalid speed rows.
- **Rule-check sanity test:** Injecting `28,394` synthetic faults (5% rate: `9,477` missing, `9,489` negative, `9,428` too high; `seed=2026`) into `564,554` clean rows caught **28,394 / 28,394** (Precision `1.0`, Recall `1.0`). Because the rule checker matches the fault rules, this confirms wiring rather than model skill.
- **1-step carry-forward (copying the exact 5-min prior speed):** Recovered **8,946** missing slots and left **531** longer gaps blank, raising coverage from **94.97% to 96.56%**. Overall error was **2.72 mph MAE** (**4.44 mph RMSE**), but jumped to **5.63 mph MAE** during jams (`< 40 mph`, `704` rows). Copying the last speed hides sudden slowdowns, so filled values are kept separate from raw measurements.

![E01 Data Quality Audit](figures/02_data_quality_e01.png)

#### E02 — Spark Speed & Optimization Benchmarks
Run in Docker on the shared 10-core / 32 GB PC on **all 4,040,480 real rows** (`reports/E02/spark_results.json`, commit `a504df9`, PySpark 3.5.7, `2026-12-27T09:32:38Z`).
- **Storage & pruning:** Converting `847.66 MB` of JSON to Snappy Parquet shrank disk size to **`27.05 MB` (`31.34×` smaller)**. Reading a single day (`2025-06-01`, `21,331` rows) took **`0.14s`** with date filtering active (`PartitionFilters=true`).
- **Joins (4.04M rows):** Broadcast join finished in **`4.07s`** vs sort-merge join in **`4.72s`** (13.7% faster).
- **Caching (4.04M rows):** `MEMORY_AND_DISK` dropped from **`7.91s` cold to `0.39s` warm (`20.3×` faster)**. `MEMORY_ONLY` dropped from **`6.85s` cold to `0.30s` warm (`23.2×` faster)**.
- **Built-in SQL vs Python code (200,000 rows):** Built-in speed labeling ran in **`0.14s`** vs **`1.01s`** for a Python UDF (**`7.07×` faster**, exact match). Built-in weighted average ran in **`0.38s`** vs **`2.72s`** for custom `combineByKey` (**`7.07×` faster**, `0.0` difference across `788` groups).
- **Pivot/Unpivot (4.04M rows):** Round-trip row count matched (`4,040,480 == 4,040,480`) in **`7.15s`**.
- **Bucketing & CBO (200,000 rows, 8 buckets):** Both supported on Spark 3.5.7 (`SelectedBucketsCount: 8 out of 8`). CBO recorded table statistics (`499354 bytes, 200000 rows`), and the bucketed aggregation plan (`reports/E02/cbo_plan.txt`) had **no shuffle `Exchange` step**.
- **Controlled 3-run fixture matrix (`reports/E02/results.json`, [spark.md](spark.md)):** On Linux F02 (`local[2]`, SHA-256 verified), Broadcast (`0.2064s`) beat Sort-Merge (`0.2437s`), built-in SQL (`0.1430s`) beat Python UDF (`0.2988s`, `2.09×` faster), and caching a tiny 19-row table was **slower** (`0.6042s` cached vs `0.4412s` uncached) because setup cost outweighed reuse.

![E02 Spark Benchmarks](figures/03_spark_optimizations_e02.png)

#### A03 — Spark MLlib 15-Minute Forecasting
Trained chronologically on **exact 5-minute grid intervals** (`300s / 600s / 900s` verified) with **no random split**: Train Jun–Sep (`2,562,903` rows), Validation Oct (`699,605` rows), Test Nov (`626,625` rows) (`reports/A03/mllib_results.json`).
- **15-minute speed prediction:** Keeping the current speed gave **3.76 mph MAE / 6.95 RMSE**. **Linear Regression** won with **3.36 mph MAE / 6.14 RMSE** (val `3.65 / 6.65`). **GBT** scored **3.49 mph MAE / 6.20 RMSE** (val `3.77 / 6.68`).
- **New jam warning (`onset_15m`):** Tested only on rows where traffic was currently moving (`speed >= 40 mph` and previous slot `>= 40 mph`), predicting whether all 3 slots 15 min later drop below `40 mph`. Across `542,541` eligible rows (`19,705` new jams, **3.63%** base rate): **GBT** reached **0.369 PR-AUC (`10.2×` random guess)** and **0.913 ROC-AUC**, ahead of Logistic Regression (**0.336 PR-AUC, `9.3×` random**, **0.887 ROC-AUC**).
- **Why separating new jams matters:** Predicting whether traffic is *already or still* jammed (`congested_state_15m`) scored **0.861 PR-AUC (LR)** and **0.871 PR-AUC (GBT)** simply because jams persist. Separating new jams tests true early warning.

![A03 Spark MLlib Results](figures/04_mllib_forecasting_a03.png)

#### P02, P03 & E03 — Kubernetes Deployment, Backup & Crash Drills
Measured on local single-node Kubernetes (`kind` v0.33.0, K8s v1.37.0, 1 replica per service):
- **Deployment (`P02`, `reports/P02/local-k8s/results.json`):** 4/4 pods ready (`kafka`, `hdfs`, `mongo`, `dashboard`), 3 bound persistent volumes (`2Gi` Kafka, `5Gi` HDFS, `2Gi` MongoDB), Kafka round-trip **2/2 exact messages**, Streamlit health `ok`.
- **Backup & pod replacement (`P03`, `reports/P03/local-k8s/results.json`):** Backup exported in **`2.10s`** and restored into an isolated database/path in **`10.28s`** with matching SHA-256 hashes and **2/2 indexes**. Unauthenticated MongoDB read was **denied**. After killing pods, MongoDB returned ready in **`2.84s`**, and HDFS returned ready in **`58.125s`** (waiting for NameNode safe mode to turn off so writes work again).
- **Crash mid-write (`E03`, `reports/E03/local-k8s/results.json`):** A publisher Job wrote 1 of 3 batch rows and exited with code `42`. Kubernetes started a retry pod 10 seconds later, finished all 3 expected batch rows in **`41.18s`** with **0 duplicates**, and rejected **3/3 stale stream writes**.

![Kubernetes Recovery and Backup Timings](figures/05_k8s_recovery_p03_e03.png)

#### I03 — Live Shared-PC Multi-Corridor Deployment (Tailscale HTTPS)
Son's PC serves the live Streamlit app over Tailscale Funnel HTTPS with 3 auto-discovered datasets (`portal-2025-jun-nov`, `portal-2026-jan-nov`, `synthetic-phase03`) and 3 Portland corridors (`I-205N`, `I-5N`, `I-84E`). On `portal-2025-jun-nov`: `57.3 mph` avg speed, `6,366` congested windows out of `157,429`, `96.3%` coverage, `157,429B / 0S` (batch won on overlap). Tab 2 serves `persistence-anchor-v1` (distinct from offline MLlib LR/GBT in `A03`); Tab 4 shows `kafka`, `mongodb`, and `spark_streaming` all `healthy` with `0` errors.

![Live Streamlit Dashboard over Tailscale HTTPS](figures/07_live_dashboard_tailscale.png)

#### S02, S03, I02 & E04 — Streaming Semantics, Parity & 2-DataNode HDFS Failover
- **Batch vs Stream parity (`reports/S02/results.json`, `reports/S03/results.json`):** All 15 shared features matched within `1e-9`. Python simulator (`BoundedPortalStreamProcessor`) verified `append` (`4`), `update` (`9`), and bounded `complete` (`18`, `5` drops), dropping `1` duplicate and `6` late rows; advancing the clock 3 hours evicted idle state (`3 → 1`). In-memory slice check (`reports/I02/results.json`) passed **40/40 assertions**.
- **Real PySpark 3.5.7 Structured Streaming (`reports/S03/spark_streaming_results.json`, `269e4ad`):** `append` held the open `08:00` window (`0` rows on batch 1), emitted the finalized window (`55.0 mph`, `n=2`) past watermark, and dropped late `07:40` (`4.59s`). `update` emitted immediately (`1` row), resumed from checkpoint on batch 2 (`1` row), and dropped late `07:40` (`1.04s`). `complete` retained all 3 windows (`1 → 3`, `0.58s`) per Spark semantics. All `3/3` PySpark streaming unit tests passed (`13.98s`).
- **2-DataNode HDFS failover (`reports/E04/hdfs_replication_results.json`, `56dc2c7`):** Isolated Hadoop 3.4.1 stack (`1` NameNode + `2` DataNodes, `dfs.replication=2`) booted in `8.55s` and verified `2` live replicas across `2` distinct DataNodes via `hdfs fsck` (`1 MiB` synthetic fallback). Killing `datanode1` kept immediate failover reads working in **`1.73s`** with exact SHA-256 match (vs `58.125s` single-DataNode restart), and NameNode flagged `1 live / 1 dead` in `21.14s`. Single-host Docker Compose scope survives DataNode crash, not physical host loss.

---

## 4. Lessons Learned

### Lesson 1: Data Ingestion — Single-Line Giant JSON, Duplicates & Bad Rows
#### Problem Description
- The 6-month PORTAL file is **847.66 MB on a single JSON line** (`4,040,480` rows). Loading it all at once risks running out of memory. Duplicate deliveries, timezone shifts (DST), and broken rows also corrupt downstream totals.
#### Approaches Tried
- *Approach 1:* Load the full file into memory with `json.load()`. Simple on small samples, unsafe at 847 MB.
- *Approach 2:* Stream in 64 KB chunks, convert timestamps to UTC, hash payloads for stable IDs, and route bad records to a separate Kafka quarantine topic.
#### Final Solution
- `iter_portal_raw_rows()` and `PortalReplayProducer` (`src/freewaypulse/producer/portal.py`) processed all **4,040,480 rows** cleanly without OOM and kept malformed messages isolated in `freewaypulse.portal.quarantine.v1`.
#### Key Takeaways
- Never load large raw JSON feeds into RAM. Always normalize timestamps to UTC and quarantine bad messages early.

### Lesson 2: Data Processing with Spark — Built-In SQL Beats Python & Stats Remove Shuffles
#### Problem Description
- Default Spark settings (`1g` driver memory, single-line JSON) bottlenecked reads, while Python UDFs and custom RDD aggregations added heavy JVM-to-Python copying overhead.
#### Approaches Tried
- *Approach 1:* Run Python UDFs and custom `combineByKey` directly on unindexed JSON with default heap.
- *Approach 2:* Split input to Parquet, allocate `4g` driver memory, turn on AQE and CBO table statistics, and replace Python UDFs/RDD loops with built-in Spark SQL expressions.
#### Final Solution
- On 200,000 rows (`reports/E02/spark_results.json`), built-in SQL ran **`7.55×` faster** than the Python UDF (`0.35s` vs `2.67s`) and **`8.02×` faster** than custom `combineByKey` (`0.77s` vs `6.15s`), with exact output match. With 8 buckets and CBO enabled, the bucketed query plan (`reports/E02/cbo_plan.txt`) eliminated shuffle `Exchange`.
#### Key Takeaways
- Use built-in Spark SQL functions whenever possible, convert raw JSON to Parquet first, and confirm shuffle removal directly in the execution plan.

### Lesson 3: Stream Processing — Bounded State, Late Data & Output Modes
#### Problem Description
- Late sensor events cross 5-minute window boundaries. Keeping every old window in memory forever causes memory to grow without limit.
#### Approaches Tried
- *Approach 1:* Keep all windows forever in `complete` mode.
- *Approach 2:* Apply a 10-minute event-time cutoff (`withWatermark`), pick the right output mode per use case (`append` for final windows, `update` for live revisions, bounded `complete` for fixed sensor sets), and archive raw rows to HDFS so Batch can fix anything arriving past 10 minutes.
#### Final Solution
- `BoundedPortalStreamProcessor` verified all three modes (`append: 4, update: 9, complete: 18`), dropped `6` late rows past the cutoff, and freed idle state (`3 → 1` active detectors) when the clock moved ahead 3 hours (`reports/S03/results.json`). Real Spark `writeStream` multi-mode tests exist in `tests/test_s03_streaming_spark.py` (awaiting a Docker run).
#### Key Takeaways
- Always bound streaming state with a watermark and pair fast streaming with batch repair instead of claiming perfect cross-system exactly-once delivery.

### Lesson 4: Data Storage — Cold Parquet vs Hot MongoDB
#### Problem Description
- Reading `847.66 MB` of raw JSON for every query was slow, while putting years of raw history in MongoDB would bloat the serving database.
#### Approaches Tried
- *Approach 1:* Query raw JSON directly or put everything into one store.
- *Approach 2:* Split storage: HDFS holds compressed date-partitioned Parquet (`event_date=YYYY-MM-DD`, Snappy) for batch scans; MongoDB holds indexed recent summaries for the dashboard.
#### Final Solution
- Parquet compressed **`847.66 MB → 27.05 MB` (`31.34×` smaller)**. A 1-day pruned read scanned `21,331` rows in **`0.39s`** (`reports/E02/spark_results.json`).
#### Key Takeaways
- Columnar compressed Parquet partitioned by date is ideal for history scans; indexed NoSQL is ideal for fast UI reads.

### Lesson 5: System Integration — Writeable Readiness Checks & Service Names
#### Problem Description
- Connecting services across laptops broke on hardcoded `localhost` ports and an HDFS pod that reported "running" while NameNode safe mode was still blocking all writes.
#### Approaches Tried
- *Approach 1:* Hardcode addresses and only check whether the HDFS container started.
- *Approach 2:* Use Kubernetes DNS names (`freewaypulse-kafka`, `freewaypulse-hdfs`, `freewaypulse-mongo`, `freewaypulse-dashboard`) and update the HDFS readiness probe to check both DataNode liveness and safe mode OFF.
#### Final Solution
- All 4 Kubernetes services discovered each other cleanly (`reports/P02/local-k8s/results.json`), and HDFS pod recovery (`58.125s`) only flipped ready once writes succeeded (`reports/P03/local-k8s/results.json`).
#### Key Takeaways
- A running container is not always a writeable service. Readiness checks must test the real failure mode (like HDFS safe mode).

### Lesson 6: Performance Optimization — Measure Caching Before Turning It On
#### Problem Description
- Re-running window counts on 4.04M rows recomputed everything from disk each time, wasting ~20 seconds per action.
#### Approaches Tried
- *Approach 1:* Cache everything blindly, even small tables.
- *Approach 2:* Compare `MEMORY_AND_DISK` and `MEMORY_ONLY` on 4.04M rows and also test caching on a tiny 19-row table.
#### Final Solution
- Caching delivered **`18.3×` speedup** (`MEMORY_AND_DISK`: `23.81s → 1.30s`) and **`27.7×` speedup** (`MEMORY_ONLY`: `17.71s → 0.64s`) on 4.04M rows. On 19 rows, caching was **slower** (`0.6042s` vs `0.4412s`).
#### Key Takeaways
- Only cache DataFrames that are reused at large scale, unpersist when finished, and always measure small tables instead of assuming caching helps.

### Lesson 7: Monitoring & Debugging — Show Missing Data Honestly
#### Problem Description
- Displaying unmeasured Kafka lag as `0` made broken or stopped pipelines look healthy. Silent failures obscured which step broke during integration.
#### Approaches Tried
- *Approach 1:* Default missing metrics to `0` and check ad-hoc console logs.
- *Approach 2:* Emit JSON manifests with exact row counts, pod UIDs, exit codes, and timings, and display missing metrics as `unavailable`.
#### Final Solution
- `DashboardRepository` separates Replay Clock from Wall Clock and renders nulls as `unavailable`. `scripts/ops_drill.py` recorded exact pod UIDs, exit code `42`, and recovery times in `reports/E03/local-k8s/results.json` and `reports/P03/local-k8s/results.json`.
#### Key Takeaways
- Never disguise missing telemetry as `0`. Save structured run manifests so every number can be traced back to a command and timestamp.

### Lesson 8: Scaling — Separate Heavy Batch Jobs From Online Services
#### Problem Description
- Running Kafka, HDFS, MongoDB, Spark batch/ML, and Streamlit together on one laptop pushes RAM near its limit (`F03` snapshot showed `31.82 GiB` total RAM with only `2.86 GiB` free at the time, and `9.36 GiB` free on `C:`).
#### Approaches Tried
- *Approach 1:* Run everything continuously with no memory limits.
- *Approach 2:* Run Spark batch/ML as one-shot jobs separate from online serving pods, and set explicit CPU/RAM limits and disk sizes in `deployment/overlays/{dev,shared-pc,cloud}/`.
#### Final Solution
- Kustomize overlays cap the 4 online pods at `~3.8 GiB` combined limit with `9 GiB` of persistent volumes in `dev/`. Multi-node cloud scaling and autoscaling remain outside the current verified run.
#### Key Takeaways
- Keep heavy batch/ML jobs separate from serving containers and cap memory limits explicitly before attempting multi-node scaling.

### Lesson 9: Data Quality & Testing — Avoid Time Leakage & Gap Blindness
#### Problem Description
- Early forecasting prototypes risked two common mistakes: splitting randomly across time (letting the model peek at future months) and jumping across missing 5-minute rows when using `lead(3)` (turning a 15-minute forecast into a 45-minute forecast).
#### Approaches Tried
- *Approach 1:* Random train/test split and row-count `lead(3)` labels.
- *Approach 2:* Strict calendar split (`Jun–Sep` train, `Oct` val, `Nov` test), exact timestamp-difference checks (`300s / 600s / 900s`), and a separate target for *new* jams vs *already-jammed* state.
#### Final Solution
- On `626,625` test rows, Linear Regression beat the persistence baseline (`3.36` vs `3.76` mph MAE). On `542,541` currently moving rows, GBT flagged new jams at `0.369 PR-AUC` (`10.2×` random guess) vs `0.871 PR-AUC` for the easier already-jammed label (`reports/A03/mllib_results.json`).
#### Key Takeaways
- Always split time-series data by date, verify exact timestamp spacing before computing lags/leads, and test on rare *new* events rather than persistent states alone.

### Lesson 10: Security & Governance — Separate Read-Only & Admin Access
#### Problem Description
- Leaving MongoDB open without passwords or giving the dashboard admin write access exposes data to accidental edits or leaks. Raw files and `.env` secrets must never enter Git.
#### Approaches Tried
- *Approach 1:* Hardcode connection strings in code and use one shared admin account.
- *Approach 2:* Keep credentials in Kubernetes Secrets, block `/data/` and `.env` via `.gitignore`, and give Streamlit a dedicated read-only MongoDB user.
#### Final Solution
- `P03` confirmed unauthenticated reads are **denied** (`unauthenticated_read_denied: true`), and `deployment/ops/dashboard-reader.yaml` enforces read-only access for the dashboard. TLS encryption and credential rotation are not enabled in local `dev/`.
#### Key Takeaways
- Use least-privilege accounts even on dev clusters, keep secrets and large datasets out of Git, and document what security controls are missing.

### Lesson 11: Fault Tolerance — Idempotent Writes, Backups & Recovery Drills
#### Problem Description
- If a batch job crashes halfway through writing to MongoDB, a naive retry writes duplicates. A pod restart or laptop network drop can also wipe in-memory data or stall a live demo.
#### Approaches Tried
- *Approach 1:* Plain inserts, container-local storage, and live-server-only demos.
- *Approach 2:* Deterministic row IDs with `batch > stream` atomic upserts, persistent volumes, tested backup/restore scripts, crash-retry drills, and a static HTML fallback.
#### Final Solution
- `E03` crashed a batch job at row 1 (`exit 42`) and recovered all 3 rows in **`41.18s`** with **0 duplicates** and **3/3 stale stream rejections**. `P03` exported backups in **`2.10s`**, restored in **`10.28s`** with matching SHA-256 and indexes, and survived MongoDB (**`2.84s`**) and HDFS (**`58.125s`**) pod kills.
#### Key Takeaways
- Make every write safe to retry, actually test pod kills and restores, and remember that single-node disks survive pod restarts — **not** physical laptop loss.

---

## Appendix A — Spark Checklist (`file:line` Traceability)

| Requirement | Code Location | Measured Result |
|---|---|---|
| **Windows & rolling stats** | `src/freewaypulse/batch/aggregates.py:387` | Exact 300s/600s/900s grid lags verified; `<= 1e-9` batch/stream parity (`reports/S02/results.json`) |
| **Pivot & Unpivot** | `src/freewaypulse/batch/aggregates.py:480` | `4,040,480 == 4,040,480` round-trip in `7.15s` (`reports/E02/spark_results.json`) |
| **Custom aggregation (`combineByKey`)** | `src/freewaypulse/batch/aggregates.py:547`, `:506` | `200k` rows, `788` groups: Native `0.38s` vs Custom `2.72s` (`7.07×` faster native, `0.0` diff) |
| **Multi-stage chained transforms** | `src/freewaypulse/batch/job.py`, `src/freewaypulse/batch/aggregates.py` | Validation → metadata join → quality grid → features (`reports/S02/spark-plans.txt`) |
| **Custom UDF vs Native SQL** | `src/freewaypulse/batch/aggregates.py:60`, `:38` | `200k` rows: Native `0.14s` vs UDF `1.01s` (`7.07×` faster native, exact match) |
| **Broadcast & Sort-Merge Joins** | `src/freewaypulse/batch/benchmarks.py:21`, `scripts/run_spark_rubric.py:86` | `4.04M` rows: Broadcast `4.07s` vs Sort-Merge `4.72s` |
| **Partition pruning & compression** | `src/freewaypulse/batch/benchmarks.py:60`, `reports/E02/pruning_plan.txt` | `PartitionFilters=true`, 1-day `21,331` rows in `0.14s`; `847.66 MB → 27.05 MB` (`31.34×`) |
| **Bucketing** | `src/freewaypulse/batch/benchmarks.py:123` | `supported: true`, Spark 3.5.7, `8` buckets, `200k` rows (`reports/E02/bucketing_plan.txt`) |
| **Caching & persistence** | `src/freewaypulse/batch/benchmarks.py:99`, `scripts/run_spark_rubric.py:86` | `4.04M` rows: `MEMORY_AND_DISK` `20.3×` (`7.91s → 0.39s`), `MEMORY_ONLY` `23.2×` (`6.85s → 0.30s`); `19`-row negative (`0.6042s` vs `0.4412s`) |
| **Query plans, AQE & CBO** | `src/freewaypulse/batch/benchmarks.py:16`, `scripts/run_spark_rubric.py:292` | `cbo_enabled: "true"`, `499354 bytes, 200000 rows`, zero `Exchange` in bucketed plan (`reports/E02/cbo_plan.txt`) |
| **Structured Streaming, modes & watermark** | `src/freewaypulse/streaming/portal_streaming.py:68`, `:634`, `:654`; `src/freewaypulse/streaming/engine.py:145`, `:298` | Python simulator `E09` (`append: 4, update: 9, complete: 18`), +3h eviction (`3 → 1`). Real Spark `writeStream` test added in `tests/test_s03_streaming_spark.py` (not yet executed in Docker) |
| **Spark MLlib** | `scripts/run_spark_rubric.py:336`, `src/freewaypulse/analytics/models.py` | Chronological `4.04M` run: LR `3.36` vs baseline `3.76` mph MAE; new jam GBT PR-AUC `0.369` (`10.2×` base), ROC `0.913` |
| **GraphFrames** | — | Skipped. PORTAL metadata has `0` verified directed road links between detectors |
| **Statistical & time-series analysis** | `src/freewaypulse/batch/aggregates.py:387`, `src/freewaypulse/experiments/quality.py` | Rolling stats + real `569,940`-row `E01` audit (`22.64%` incomplete, `2.72` vs `5.63 mph` jam MAE) |

---

## Appendix B — Fault-Tolerance & Replication Coverage

**Replication is not backup:** replication keeps a service running if one pod fails, whereas backups recover deleted or corrupted data.

| Area | Current State | Evidence | Gap |
|---|---|---|---|
| **Crash Recovery** | Verified | `E03` exit `42` retry finished 3/3 rows in `41.18s`, `0` duplicates, `3/3` stale blocked | Tested on publisher Job; broker crash not tested |
| **Pod Restart** | Verified | `P03` MongoDB (`2.84s`) and HDFS (`58.125s`, safe mode exit) kept PVC data | Survives pod kill, not laptop disk failure |
| **Replication** | `replication=2` (isolated); `1` (K8s dev) | Isolated 2-DataNode drill: `2` replicas (`fsck`), `1.73s` failover read (SHA-256 match), dead node detected in `21.14s` | Both DataNodes share one host; K8s `dev` remains `replicas: 1` |
| **Backup & Restore** | Verified | `P03` export `2.10s`, restore `10.28s`, SHA-256 + `2/2` indexes matched | Manual drill on small fixture; no scheduled off-host backup |
| **Host-Loss DR** | Not covered | Local single-node `kind` cluster | Whole-laptop loss loses local PVCs |
