# FreewayPulse (IT4043E) — Code-Reading, Presentation & Q&A Guide

Sync to the latest `main` (`56dc2c7`) before reading:

```bash
git checkout main && git pull origin main
```

Each member only needs to read **3–4 files (~20 min)** to own their slice of the presentation and defend Q&A cold.

---

## 1. Presentation Flow (10 Minutes Total)

1. **Tuong Minh (1.5 min):** Problem, Big Data fit & Lambda Architecture overview
2. **Le Anh Son (2 min):** PORTAL Data Quality (`E01`, `569,940` real rows) & Dataset Limits
3. **Nguyen Tuan Minh (2 min):** Spark Speed & Optimization (`E02`/`E08`, `4.04M` rows), Execution Plans & Streaming
4. **Nguyen Tat Thanh (2 min):** HDFS/MongoDB Reconciliation (`batch > stream`) & Kubernetes Recovery Drills
5. **Hoang Nguyen Long (1.5 min):** Kafka Ingestion (`I01`) & Live Dashboard Demo (`Streamlit` + `reports/I03/demo_dashboard.html`)
6. **Tuong Minh (1 min):** MLlib Forecasting (`A03`), Top Real Lessons & Honest Limits

---

## 2. Per-Member Reading List & Talking Points

### 2.1 Tuong Minh (Leader) — Big Picture, MLlib & Limits
- **Read ONLY:**
  1. `docs/report/final-report.md` (Sections 1–2, 3.4, Appendices A & B)
  2. `scripts/run_spark_rubric.py` (`run_a03_mllib()`)
  3. `src/freewaypulse/analytics/portal_conditions.py` (congestion episodes `>= 3` consecutive 5-min intervals `< 40 mph`)
- **Key facts to know cold:**
  - **Why Lambda Architecture:** Streaming gives fast provisional 5-minute updates with a 10-minute late cutoff; Batch recomputes late/corrected history from HDFS and trains MLlib models.
  - **Chronological ML split (no random split, exact 300s/600s/900s grid):** Train Jun–Sep (`2,562,903`), Val Oct (`699,605`), Test Nov (`626,625`).
    - **15-min speed:** Persistence `3.76` MAE / `6.95` RMSE → **Linear Regression `3.36` MAE / `6.14` RMSE** → GBT `3.49` MAE / `6.20` RMSE.
    - **New jam warning (`onset_15m`, currently ≥ 40 mph):** `542,541` eligible rows, `19,705` new jams (`3.63%` base rate). **GBT PR-AUC `0.369` (`10.2×` base), ROC `0.913`** vs LR PR-AUC `0.336` (`9.3×` base), ROC `0.887`. (Contrast: already-jammed state gets GBT PR-AUC `0.871`.)
  - **No GraphFrames:** PORTAL metadata has `0` verified directed road links between detectors, so GraphFrames was skipped and detectors are predicted independently without neighbor links.
- **Likely Q&A:**
  - *"Why Lambda instead of Kappa?"*
  - *"Why didn't you build a road graph?"* (No verified road links in PORTAL metadata; better to skip than invent fake edges.)
  - *"What are the system's real limits?"*

### 2.2 Le Anh Son — Data Sources, Data Quality (`E01`) & Live Demo Host
- **Read ONLY:**
  1. `src/freewaypulse/experiments/quality.py` (`run_portal_quality_experiment`)
  2. `reports/E01/results.json`
  3. `reports/D01/v2/weather-decision.json` (summary & `limitations`)
- **Key facts to know cold:**
  - **Natural defects on `569,940` real PORTAL Nov rows (72 detectors, 30 days):** **22.64%** incomplete readings (`129,047` with `< 15` polls), **0.94%** missing speed (`5,370`), `5,370` zero volume, `968` invalid occupancy, `16` invalid speed.
  - **Synthetic fault check (`28,394` injected faults at 5%, `seed=2026`):** Precision/Recall `1.0` confirms the deterministic checks fire as wired.
  - **1-step carry-forward:** Recovered **`8,946`** missing slots (`531` long gaps kept blank), lifting coverage `94.97% → 96.56%`, with **MAE `2.72 mph`** (`RMSE 4.44`) overall vs **MAE `5.63 mph` during jams (`< 40 mph`, `n=704`)** — proving filled speeds must stay separate from raw truth.
  - **Never fill missing speeds with `0`:** `0 mph` creates a false traffic jam.
- **Likely Q&A:**
  - *"Why is Precision/Recall 1.0?"* (Synthetic rule faults checked by deterministic rules; the real insight is natural defect rate + error doubling in jams.)
  - *"Why didn't you fill long gaps?"*

### 2.3 Hoang Nguyen Long — Kafka Ingestion (`I01`) & Dashboards (`I03`)
- **Read ONLY:**
  1. `src/freewaypulse/producer/portal.py` (`iter_portal_raw_rows`, `build_canonical_transport_event`, `PortalReplayProducer`)
  2. `src/freewaypulse/dashboard/app.py` (4-tab Streamlit UI)
  3. `src/freewaypulse/dashboard/repository.py` (`current_conditions`, `predictions`, `format_metric`)
- **Key facts to know cold:**
  - **64 KB chunk streaming:** The 6-month PORTAL JSON is **`847.66 MB` on one line**; reading incrementally avoids out-of-memory crashes.
  - **Quarantine & UTC identity:** Broken JSON / missing timezones go to `freewaypulse.portal.quarantine.v1`; valid records normalize to UTC and are keyed by `detector_key`.
  - **Dashboard rules:** Queries capped at `<= 1,000` rows, `null → "unavailable"` (never `0`), **Replay Clock vs Wall Clock** shown separately. Offline fallback (`reports/I03/demo_dashboard.html`) covers all **4,040,480 rows** (`87` detectors, mean `56.6 mph`).
- **Likely Q&A:**
  - *"Is this live traffic?"* (No — accelerated historical replay using event time.)
  - *"What happens when a bad JSON message arrives?"*

### 2.4 Nguyen Tuan Minh — Spark Validation, Optimizations (`E02`/`E08`) & Streaming
- **Read ONLY:**
  1. `docs/report/spark.md` (`R02` summary & traceability)
  2. `src/freewaypulse/batch/aggregates.py` (windows `:387`, pivot/unpivot `:480`, custom `combineByKey` `:547`, native vs UDF `:38`/`:60`)
  3. `src/freewaypulse/batch/benchmarks.py` (joins `:21`, pruning `:60`, cache `:99`, bucketing `:123`)
  4. `src/freewaypulse/streaming/portal_streaming.py` (`BoundedPortalStreamProcessor`, `build_portal_window_agg_stream_df`)
- **Key facts to know cold:**
  - **4.04M-row Docker Spark run (`reports/E02/spark_results.json`, `a504df9`, Son's 10-core PC):**
    - Joins: Broadcast **`4.07s`**, Sort-Merge **`4.72s`**, 3-way Multi-Join **`3.08s`**.
    - Cache: `MEMORY_AND_DISK` **`20.3×`** (`7.91s → 0.39s`), `MEMORY_ONLY` **`23.2×`** (`6.85s → 0.30s`).
    - Pruning & compression: 1-day (`21,331` rows) in **`0.14s`** (`PartitionFilters=true`), Snappy Parquet **`31.34×`** smaller (`847.66 MB → 27.05 MB`).
    - Pivot/Unpivot: **`4,040,480 == 4,040,480`** in `7.15s`.
    - Built-in SQL vs Python (`200k` rows): **`7.07×` faster** than UDF (`0.14s` vs `1.01s`), **`7.07×` faster** than `combineByKey` (`0.38s` vs `2.72s`, `0.0` diff).
    - Bucketing & CBO (`200k` rows, 8 buckets): `supported=true`, `499354 bytes, 200000 rows`, **zero shuffle `Exchange`** in `reports/E02/cbo_plan.txt`.
  - **Linux F02 3-rep fixture matrix (`E08`):** Native `2.09×` faster than UDF (`0.1430s` vs `0.2988s`), honest **19-row cache negative** (`0.6042s` vs `0.4412s`).
  - **Streaming:** 10-min watermark, raw archive *before* stateful operators, `append: 4, update: 9, complete: 18` (Python simulator), batch/stream parity `<= 1e-9`, plus **real PySpark 3.5.7 `writeStream` verified** (`reports/S03/spark_streaming_results.json`): `append` held `0 → 1` finalized (`55.0 mph`), late `07:40` dropped in `append`/`update`, `update` checkpoint restart `1 → 1`, `complete` retained `1 → 3`.
- **Likely Q&A:**
  - *"Why was built-in SQL faster than the Python UDF?"* (JVM–Python copying overhead.)
  - *"Why did caching hurt on 19 rows?"* (Setup cost > reuse savings.)

### 2.5 Nguyen Tat Thanh — HDFS/MongoDB Reconciliation & Kubernetes Recovery
- **Read ONLY:**
  1. `docs/report/operations.md` and `docs/operations/kubernetes-and-cloud.md`
  2. `src/freewaypulse/storage/publish.py` (atomic `(layer_rank, revision)` rule)
  3. `deployment/overlays/base/hdfs.yaml` and `deployment/ops/dashboard-reader.yaml`
  4. `scripts/ops_drill.py` (`P03` backup/restore + `E03` exit-42 crash retry)
- **Key facts to know cold:**
  - **Cold vs Hot:** HDFS keeps raw files + date-partitioned Parquet (`31.34×` smaller); MongoDB serves indexed queries.
  - **No double-counting rule:** Deterministic `_id` + conditional upsert ordered by `(layer_rank, revision)` where **`batch (1) > stream (0)`**.
  - **Real K8s drills (`kind` v0.33.0 / K8s v1.37.0):** 4/4 pods ready, 3 bound PVCs (`9 GiB` total); `P03` backup export **`2.10s`**, restore **`10.28s`** (SHA-256 + 2/2 indexes matched), unauthenticated read **denied**, pod restarts: Mongo **`2.84s`**, HDFS **`58.125s`** (caught NameNode safe mode blocking writes); `E03` exit-42 crash retry finished 3/3 rows in **`41.18s`** with **`0` duplicates** and **`3/3` stale writes rejected**.
  - **Replication ≠ Backup:** K8s `dev` uses `dfs.replication=1` (`replicas: 1`); an isolated **2-DataNode drill (`E04`, `dfs.replication=2`)** verified `2` live replicas (`fsck`), **`1.73s` failover read** after killing `datanode1` (exact SHA-256, vs `58.125s` single-node restart), and dead-node detection in `21.14s`. Replication covers node availability on one host; `P03` backups cover deletion/corruption.
- **Likely Q&A:**
  - *"How do you stop Batch and Stream from double-counting?"*
  - *"Is HDFS replication a backup?"* (No.)
  - *"What real bug did your K8s drill catch?"* (NameNode safe mode blocking writes even when the DataNode was live.)

---

## 3. Verified Drill Evidence

Both isolated drills completed on Son's PC (`56dc2c7`):
- `reports/S03/spark_streaming_results.json` (PySpark 3.5.7 `writeStream` + watermark + checkpoint restart)
- `reports/E04/hdfs_replication_results.json` (1 NameNode + 2 DataNodes, `dfs.replication=2`, `1.73s` failover read)
