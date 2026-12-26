# R02 — Spark Batch, Streaming, and Feature Processing Report

> For the complete R02 Spark/streaming report (formulas, 3-repetition Linux F02 benchmarks, requirement-to-artifact matrix, and Lessons 2, 3, and 6), see [spark.md](spark.md) and `reports/R02/`.

## 1. Architecture & Processing Summary
- **Validation & Silver (`S01`, `src/freewaypulse/streaming/portal_validation.py`):** Enforces `portal-json-v1` identity, effective-dated metadata joins, `quality-v1` flags, and quarantine routing without overwriting raw measurements.
- **Batch Processing (`S02`, `src/freewaypulse/batch/`):** Recomputes historical windows, applies causal as-of weather joins, and implements pivot/unpivot quality summaries and completeness-weighted diagnostic means (`src/freewaypulse/experiments/spark.py`).
- **Streaming State (`S03`, `src/freewaypulse/streaming/portal_streaming.py`):** Maintains bounded watermarks, late-data retention for batch correction, and checkpointed state.
- **Shared Features (`A02`, `src/freewaypulse/analytics/features.py`):** Enforces strict causal cutoffs (`interval_end <= I`, `available_at_utc <= I`, `replay_available_at_utc <= I`) and deterministic `feature_snapshot_hash`.

## 2. Measured Evidence (`reports/E02/`, `reports/A03/`, `reports/A04/`)
- **Unit & Spark Parity Tests:** **28/28 pytest tests & 38 subtests passed**, confirming batch/stream feature parity within `1e-9` tolerance.
- **Spark Join, Cache & Pruning Benchmarks on 4,040,480 Real PORTAL Rows (`reports/E02/spark_results.json`):**
  - Broadcast Join: **9.1361s** vs Sort-Merge Join: **11.2478s**; 3-Way Multi-Join (`traffic + detectors + weather`): **8.6338s** (`broadcast_plan.txt`, `sort_merge_plan.txt`, `multi_join_plan.txt`).
  - Cache Benchmark (Window lag): Cold **23.1534s** → Warm **0.8632s** (**26.8× speedup**).
  - Partition Pruning & Compression (`pruning_plan.txt`): `PartitionFilters=true`, 1-day filter (`2025-06-01`, `21,331` rows) in **0.3974s**; **847.66 MB raw JSON → 27.05 MB Parquet Snappy (31.34× compression)**.
- **Spark MLlib Chronological Evaluation (`reports/A03/mllib_results.json`):**
  - Strict chronological split: Train Jun–Sep (**2,626,863**), Val Oct (**716,942**), Test Nov (**637,387**).
  - `speed_15m`: Persistence MAE **3.8709** (RMSE **7.2194**) vs LinearRegression MAE **3.4634** (RMSE **6.3481**) vs GBTRegressor MAE **3.5943** (RMSE **6.4282**).
  - `onset_15m`: LogisticRegression PR-AUC **0.8683**, GBTClassifier PR-AUC **0.8789**.
- **Spark GraphFrames (`reports/A04/graphframes_results.json`):** Executed on `graphframes-spark` JVM — **1,933 vertices, 1,888 edges, 45 connected components** (PeMS Alternative B).
