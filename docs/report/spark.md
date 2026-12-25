# R02 — Spark Batch, Streaming, and Optimization Report

Owner: Nguyen Tuan Minh (`S01`, `S02`, `S03`, `E02`, `R02`).
Baseline verified runtime: Python `3.11.14`, OpenJDK `17`, Apache Spark / PySpark `3.5.7` (F02 Linux container `freewaypulse-f02`, `spark.sql.session.timeZone=UTC`).

---

## 1. Problem and Motivation

Freeway loop-detector observations from PORTAL arrive with unreliable measurements (negative speeds, implausible spikes $>120\text{ mph}$, occupancy $>100\%$, negative volumes with unresolved units, incomplete readings), daylight-saving local timestamps, exact duplicate deliveries, out-of-order/late arrivals, and conflicting revisions for the same detector interval. Treating all raw values as trusted or letting provisional streaming aggregates drift from historical batch recomputation causes false congestion alerts, double counting, and data leakage into 15-minute forecasts.

Within FreewayPulse's Lambda Architecture, the Spark layer (`S01`–`S03`) solves three coupled engineering problems:
1. **Shared canonical validation (`S01`):** independently verify transport identity, UTC offsets, and exact-decimal hashes without trusting producer-supplied enrichment, while preserving raw values and routing only malformed envelopes/identities to quarantine.
2. **Historical batch reconciliation and shared transforms (`S02`):** recompute affected UTC date partitions from frozen manifests, resolve approved conflicts, publish P01-compatible `traffic_windows` / `quality_windows` plus tombstones for removed keys, and provide shared causal weather joins and advanced Spark operations.
3. **Bounded streaming state and late-event handling (`S03`):** archive all incoming records before stateful operators, bound memory with a 10-minute watermark and 60-minute feature-context eviction, track pending corrections, isolate `append` / `update` / bounded `complete` output modes, and freeze immutable as-of feature snapshots matching batch to $\le 10^{-9}$.

---

## 2. Chosen Methods and Formal Definitions

### 2.1 Deterministic Identity and Quality Policy (`S01`)

For every raw PORTAL JSON row, `S01` (`src/freewaypulse/streaming/portal_validation.py`) parses numbers directly into exact `Decimal` values (never binary floats before hashing) under `portal-json-v1` and verifies:
$$\text{event\_id} = \text{detector\_key}\;|\;\text{event\_time\_utc}\;|\;300,\qquad \text{revision\_id} = \text{event\_id}\;|\;\text{SHA256}(\text{portal-json-v1})$$
- **Field ownership:** any producer-supplied silver fields (`station_key`, `usable_speed_mph`, `usable_occupancy_pct`, `quality_flags`, `expected_readings`, `policy_version`) are stripped before effective-dated half-open metadata enrichment $[t_{\text{from}}, t_{\text{to}})$.
- **Usability vs. preservation (`quality-v1`):** raw fields are never overwritten. Usable speed requires $0 \le s \le 120\text{ mph}$; usable occupancy requires $0 \le o \le 100\%$. `unknown_metadata` sets `station_key = null` while preserving detector-only eligibility; overlapping effective intervals mark only the overlapping interval `ambiguous_metadata`.
- **Conflict resolution:** exact `revision_id` duplicates are deduplicated; multiple distinct revisions for one `event_id` are flagged `conflicting_revision` and excluded (`trusted_analytics_eligible = false`) unless an approved decision satisfies $\text{decided\_at\_utc} \le t_{\text{cutoff}}$.

### 2.2 Batch Serving Aggregates, Tombstones, and Diagnostic Mean (`S02`)

- **Serving station equal-detector mean (`src/freewaypulse/batch/aggregates.py`):** for station active membership size $N$ and $n$ detectors with trusted usable speeds $\{s_i\}_{i=1}^n$,
  $$\bar{s} = \frac{1}{n}\sum_{i=1}^{n} s_i \quad (n > 0),\qquad c = \frac{n}{N} \quad (N > 0)$$
  Station `traffic_state` (`SEVERE` $<20$, `CONGESTED` $[20,40)$, `MODERATE` $[40,55)$, `FREE` $[55,120]$) is published only when $N$ is known and $c \ge 0.5$; otherwise `UNKNOWN`. Volume is never summed. Every emitted `traffic_windows` and `quality_windows` row (and every tombstone for removed keys: `tombstone=true`, `traffic_state="UNKNOWN"`, null means/coverage) is validated directly against `freewaypulse.storage.schema.normalize()`.
- **Separate completeness-weighted diagnostic mean:** where verified expected readings $e_i > 0$ and $\text{countreadings}_i \ge 0$ exist,
  $$w_i = \min\!\left(1,\; \max\!\left(0,\; \frac{\text{countreadings}_i}{e_i}\right)\right),\qquad \bar{s}_w = \frac{\sum w_i s_i}{\sum w_i}$$
  with $\bar{s}_w = \text{null}$ when $\sum w_i = 0$. Rows with missing/unknown $e_i$ are excluded and counted separately. This diagnostic output is stored separately (`reports/S02/diagnostic-weighted-speed.json`) and never replaces the serving equal-detector mean.
- **Causal as-of weather join (`src/freewaypulse/batch/weather_join.py`):** broadcast-joins effective-dated station mapping and left-joins IEM ASOS weather strictly requiring $\text{observed\_at} \le I$, $\text{available\_at} \le I$, $\text{arrival\_at} \le I$, and $\text{decision\_at} \le I$, selecting the greatest $\text{observed\_at}$ per `(detector_key, I)` and marking `weather_stale=true` (nulling numeric features) when $I - \text{observed\_at} > 7200\text{ s}$. Missing/excluded weather safely triggers traffic-only fallback (`weather_missing=true`) without dropping traffic rows.

### 2.3 Bounded Streaming State, Watermarks, and Output Modes (`S03`)

`BoundedPortalStreamProcessor` and Spark Structured Streaming builders (`src/freewaypulse/streaming/portal_streaming.py`):
- **Archive before stateful operators:** every validated, late, and conflicting row is persisted to the pre-stateful archive before watermark filtering so `S02` batch can reconcile late history.
- **Watermark and eviction:** `watermark_seconds = 600` (10 min) gates late arrivals against the watermark committed prior to the current microbatch; `feature_context_seconds = 3600` (60 min) bounds per-detector feature buffers, dedup revisions, and dormant detector state (evicting state older than $\text{watermark} - 3600\text{ s}$).
- **Output mode isolation:** `append` emits finalized windows ($\text{window\_end} \le \text{watermark}$) and evicts them; `update` emits provisional updates for touched windows; `complete` is explicitly constrained to a bounded domain (`allowed_complete_detectors`, `max_complete_windows`) rather than falsely claiming watermarks bound complete-mode state.
- **Immutable as-of features & Kafka safety:** `issue_features_at()` freezes features once per `(detector_key, I)` so subsequent late arrivals/corrections never mutate issued snapshots; `build_portal_kafka_source()` enforces `failOnDataLoss="true"` to prevent silent offset loss.

---

## 3. Measured Evidence and Optimization Comparisons (`E02`)

All comparisons verified exact canonical SHA-256 output equality (`output_hash_equal = true`) before comparing runtimes.

### 3.1 Large-Scale Real PORTAL Benchmarks (4,040,480 Rows — `reports/E02/spark_results.json`)

| Experiment | Strategy / Operation | Rows / Scope | Measured Time | Physical Plan / Compression Evidence |
|---|---|---:|---:|---|
| **E06** | Broadcast Join (`traffic + detectors`) | 4,040,480 | **9.1361 s** | `reports/E02/broadcast_plan.txt` (`BroadcastHashJoin`) |
| **E06** | Sort-Merge Join (`traffic + detectors`) | 4,040,480 | **11.2478 s** | `reports/E02/sort_merge_plan.txt` (`SortMergeJoin`) |
| **E06** | 3-Way Multi-Join (`traffic + detectors + weather`) | 4,040,480 | **8.6338 s** | `reports/E02/multi_join_plan.txt` |
| **E08a** | Cache Benchmark (Window lag — Cold → Warm) | 4,040,480 | **23.1534 s → 0.8632 s** | **26.8× speedup** on warm reuse |
| **E07** | Date Partition Pruning + Snappy Parquet | 21,331 (1 day: `2025-06-01`) | **0.3974 s** | `reports/E02/pruning_plan.txt` (`PartitionFilters=true`); **847.66 MB JSON → 27.05 MB Parquet (31.34× compression)** |

### 3.2 Controlled 3-Repetition Linux F02 Matrix (`reports/E02/results.json`, Spark 3.5.7, `local[2]`, `AQE=true`, `seed=2026`)

| Experiment | Comparison | Output Equality | Cold (s) | Warm Median (s) | Plan Anchor (`reports/E02/e08-e09-plans.txt`) |
|---|---|---|---:|---:|---|
| **E06** | Broadcast vs. Sort-Merge Join (fixture) | SHA-256 `6a0bfd76...` (equal) | 0.2266 vs. 0.4022 | **0.2064** vs. 0.2437 | `E06_BROADCAST_JOIN`, `E06_SORT_MERGE_JOIN` |
| **E07** | Local Date Partition Pruning (`2026-11-02`) | `row_count=2`, `PartitionFilters=true` | 0.2757 | 0.2757 | `E07_LOCAL_PRUNING` |
| **E08a** | Uncached vs. Cached + `unpersist()` (19 rows) | SHA-256 equal | 0.8356 vs. 0.7003 | **0.4412** vs. 0.6042 | Honest negative on 19-row fixture (setup > reuse) |
| **E08b** | Speed Classification: **Native SQL** vs. Python UDF | SHA-256 equal | 0.1669 vs. 0.3599 | **0.1430** vs. 0.2988 | `E08_CLASSIFY_NATIVE`, `E08_CLASSIFY_UDF` (**2.09× faster** native) |
| **E08c** | Completeness Diagnostic: **Native SQL** vs. Custom `combineByKey` | SHA-256 equal ($\le 10^{-9}$) | 0.3981 vs. 0.6533 | **0.2799** vs. 0.3757 | `E08_DIAGNOSTIC_NATIVE`, `E08_DIAGNOSTIC_CUSTOM` |
| **E08d** | Fixed-Category Pivot / Unpivot Round-Trip | `19 == 19` (zeros kept) | — | — | `E08_PIVOT_DAILY_QUALITY` |
| **E08e** | Spark Catalog Bucketing (`bucketBy(4, detector_key)`) | `supported=true`, 19 rows | — | — | `E08_BUCKETING_TABLE_PLAN` |
| **E09** | Streaming Modes (`append` / `update` / bounded `complete`) | `archived_rows=20` | — | — | Emitted: `4` / `9` / `18` (`5` bounded drops in `complete`) |
| **E04e** | Feature-Prep Scaling (1× / 2× / 4× synthetic unique IDs) | Deterministic hashes | 1.025 / 1.348 / 0.959 | 0.887 / 0.804 / 0.937 | `E04E_FEATURE_PREP_1X` (`21.4 → 47.3 → 81.2 rows/s`) |

### 3.3 Batch / Stream Correctness & Parity Evidence

- **S01:** 7/7 unit tests + 2/2 PySpark tests passed; F01 exact-decimal vectors (6/6) and rejects (4/4) match `I01`; CLI `--engine spark` passed (`reports/S01/manifest.json`, `results.json`).
- **S02:** 4/4 PySpark tests passed; all 4 `station_windows` in `expected.json` match; every `traffic_windows`, `quality_windows`, and tombstone row passes `P01` `storage.schema.normalize()`; finalized plans (`isFinalPlan=true`) saved in `reports/S02/spark-plans.txt`.
- **S03:** 6/6 unit tests + 2/2 PySpark parity tests passed; 15/15 numeric features + weather flags match between `S02` Spark batch and `S03` streaming within $\le 10^{-9}$; checkpoint restart matches uninterrupted run identically; +3h clock advance evicts dormant detectors (`3 → 1` active detectors, `13` evicted revisions).

---

## 4. Requirement-to-Artifact Traceability Matrix

| Rubric Requirement (`docs/requirements-coverage.md`) | Implementation Module | Verification Command / Test | Measured Evidence & Plan Artifact | Status / Scope |
|---|---|---|---|---|
| **Apache Spark (shared typed transforms)** | `streaming/portal_validation.py`, `batch/` | `python -m unittest discover -s tests -p "test_s01_*.py" -v` | `reports/S01/manifest.json`, `results.json` | Verified (Spark 3.5.7) |
| **Multiple-stage / chained transformations** | `S01 → S02 → A02` (`batch/job.py`) | `python -m freewaypulse.batch.job --config configs/s02_batch_fixture.json` | `reports/S02/spark-plans.txt` (`isFinalPlan=true`) | Verified |
| **Complex aggregations / analytical window functions** | `batch/aggregates.py` (`compute_exact_grid_lags_and_windows_spark`) | `test_s02_batch_spark.py`, `test_s03_streaming_spark.py` | `reports/S02/results.json`, `reports/E02/e08-e09-plans.txt` | Verified ($\le 10^{-9}$ parity) |
| **Pivot and unpivot** | `batch/aggregates.py` (`pivot_and_unpivot_daily_quality_spark`) | `test_s02_batch_spark.py`, `experiments/spark.py` | `E08_PIVOT_DAILY_QUALITY` (`19 == 19`, zero categories preserved) | Verified |
| **Custom aggregation** | `batch/aggregates.py` (`compute_completeness_weighted_custom_spark`) | `test_s02_batch_spark.py`, `experiments/spark.py` | `E08_DIAGNOSTIC_CUSTOM` vs `E08_DIAGNOSTIC_NATIVE` + `reports/S02/diagnostic-weighted-speed.json` | Verified (separate from serving mean) |
| **Custom UDFs** | `batch/aggregates.py` (`classify_speed_udf_spark` vs native) | `test_s02_batch_spark.py`, `experiments/spark.py` | `E08_CLASSIFY_UDF` vs `E08_CLASSIFY_NATIVE` (native chosen default: 2.09× faster) | Verified |
| **Broadcast & Sort-Merge & Multi-Join** | `batch/benchmarks.py`, `experiments/spark.py` | `docker run ... freewaypulse-f02 python -m freewaypulse.experiments.spark --config configs/e02_spark_benchmark.json` | `reports/E02/broadcast_plan.txt`, `sort_merge_plan.txt`, `multi_join_plan.txt`, `results.json` | Verified (fixture + 4M rows) |
| **Partition pruning** | `batch/benchmarks.py` (`run_partition_pruning_benchmark`) | Same F02 Docker E02 command | `reports/E02/pruning_plan.txt` (4M rows, 31.34× compression) + `E07_LOCAL_PRUNING` | Verified on Linux F02 |
| **Bucketing** | `batch/benchmarks.py` (`run_bucketing_probe`) | Same F02 Docker E02 command | `E08_BUCKETING_TABLE_PLAN` (`supported=true`, 4 buckets, Spark 3.5.7) | Verified on Linux F02 (Windows lacks `winutils.exe`) |
| **Caching / persistence** | `batch/benchmarks.py`, `experiments/spark.py` | Same F02 Docker E02 command | `reports/E02/spark_results.json` (26.8× warm speedup on 4M rows) + `results.json` (explicit `unpersist`) | Verified |
| **Query optimization / execution plans** | `batch/benchmarks.py` (`capture_physical_plan`) | `batch/job.py` + `experiments/spark.py` | `reports/S02/spark-plans.txt` + `reports/E02/e08-e09-plans.txt` | Verified |
| **Structured Streaming / output modes** | `streaming/portal_streaming.py` | `test_s03_streaming.py`, `portal_streaming --config configs/s03_stream_fixture.json` | `reports/S03/state-metrics.json`, `reports/E02/results.json` (`append`/`update`/bounded `complete`) | Verified (complete mode domain bounded) |
| **Watermarking / late data / state management** | `streaming/portal_streaming.py` | `test_s03_streaming.py` (6/6), `test_s03_streaming_spark.py` (2/2) | `reports/S03/pending-corrections.json`, `state-metrics.json` (+3h eviction: 3→1 detectors) | Verified |
| **Multiple sources / weather as-of join** | `batch/weather_join.py` | `test_s02_batch_spark.py`, `test_s03_streaming_spark.py` | Verified on `ml_weather_v2.json` oracle + traffic-only fallback | Verified (D01 weather decision currently recommends traffic-only fallback) |

---

## 5. Engineering Lessons Learned (`R02`: Lessons 2, 3, and 6)

### Lesson 2 — Spark Processing (Memory, Partitions, Joins, and Actual Plans)
- **Problem / context / impact:** Default Spark settings (`local[*]` with 200 shuffle partitions and binary-float `from_json`) caused excessive Python worker socket churn on Windows (16 simultaneous workers failing on 20 rows), risked distorting exact-decimal F01 revision hashes, and produced unfinalized AQE plans (`isFinalPlan=false`) when inspected before action materialization.
- **Approaches tried and trade-offs:** Using Spark's built-in `from_json` is faster than a Python UDF but converts JSON numbers through binary float and silently ignores duplicate keys, breaking `portal-json-v1`. For joins, Sort-Merge avoids driver memory pressure on large right-hand sides but adds shuffle/sort overhead for small metadata tables.
- **Implemented solution and measurements:** Isolated exact-decimal `portal-json-v1` parsing at the ingestion boundary (`S01`) while keeping all downstream quality scoring, windowing, and classification in native Spark SQL. Broadcast join outperformed Sort-Merge on both 4M real rows (**9.14 s vs. 11.25 s**) and controlled 3-repetition fixture runs (**0.206 s vs. 0.244 s**) with identical SHA-256 outputs. Capturing plans after `collect()` yielded finalized AQE plans (`isFinalPlan=true`).
- **Key takeaways and limits:** Always prove output-hash equality before comparing timings, set `spark.sql.shuffle.partitions` proportional to workload scale, and run Hadoop/catalog-dependent Spark operations (Parquet pruning, bucketing) inside the pinned Linux F02 container rather than bare Windows without `winutils.exe`.

### Lesson 3 — Stream Processing (Windows, Watermarks, State, and Recovery)
- **Problem / context / impact:** In live-like replay, out-of-order and late events beyond the 10-minute watermark, duplicate deliveries, and conflicting revisions can corrupt provisional windows or cause unbounded state growth across multi-hour runs. Additionally, applying the *new* microbatch's watermark to filter rows in that same microbatch prematurely dropped on-time rows during microbatch 0.
- **Approaches tried and trade-offs:** Dropping late rows before persistence loses historical truth permanently; using `complete` output mode simplifies snapshot replacement for tiny finite demos but retains unbounded groups in continuous operation.
- **Implemented solution and measurements:** Persisted all incoming rows to an archive *before* stateful operators (`20/20` archived), aligned late-data gating strictly to the previously committed watermark (`prev_watermark`), tracked late/conflicting keys in `pending-corrections.json`, evicted dormant detectors and expired revisions after `watermark - 3600s` (verified `+3h` clock advance: `3 → 1` active detectors, `13` revisions evicted), and proved checkpoint restart equality against an uninterrupted run with `failOnDataLoss="true"`. Batch and streaming as-of features matched to $\le 10^{-9}$ across all 15 numeric features.
- **Key takeaways and limits:** Streaming provides prompt provisional visibility and bounded state, not final historical truth; batch reconciliation (`S02`) plus P01 per-key conditional upserts remain mandatory for late corrections. Complete-mode state is never bounded by watermarks alone and must be restricted to an explicitly bounded domain.

### Lesson 6 — Performance Optimization (Cache, Native vs. UDF/Custom, and Bottlenecks)
- **Problem / context / impact:** Python UDFs and RDD-based custom aggregations serialize every row across the JVM–Python boundary, while indiscriminate `.cache()` calls on small DataFrames add materialization overhead that outweighs reuse savings.
- **Approaches tried and trade-offs:** Compared native Spark SQL expressions against Python UDF classification (`E08b`), native SQL against custom mergeable RDD `combineByKey` (`E08c`), and uncached vs. cached repeated aggregations (`E08a`) across both 19-row fixtures and 4M real PORTAL rows.
- **Implemented solution and measurements:** On Linux F02, native SQL classification beat Python UDF by **2.09×** (`0.143 s` vs. `0.299 s`; **12.5×** on Windows due to higher process/socket overhead), and native diagnostic sums beat custom `combineByKey` (`0.280 s` vs. `0.376 s`). Caching showed a **26.8× speedup** on 4M rows (`23.15 s → 0.86 s`), whereas on 19 rows it was slower (`0.604 s` vs. `0.441 s`)—confirming that cache pays off only when reuse cost exceeds materialization cost and must always be paired with explicit `.unpersist()`.
- **Key takeaways and limits:** Keep production transformations in native Spark SQL/Catalyst whenever possible; reserve custom UDFs/RDD aggregators for justified edge cases (such as exact-decimal JSON canonicalization or E08 baseline comparisons). Single-node `local[2]` scaling (`21.4 → 81.2 rows/s` across 1×/2×/4× synthetic unique IDs) measures single-host overhead amortization, not multi-host cluster scaling.

---

## 6. Explicit Limitations and Remaining Scope Outside R02

- **Live integrated cluster pipeline:** `S01`–`S03` and `E02` are verified on PySpark 3.5.7 (local & Linux F02 container) with direct P01 schema validation, while live end-to-end Kafka → Spark → HDFS → MongoDB → Streamlit execution belongs to `I02` / `P02` / `P03`.
- **Weather inclusion:** `S02`/`S03` implement and verify the full causal as-of weather join against `ml_weather_v2.json`, but `D01` currently recommends traffic-only fallback pending project-lead approval due to unmapped detector coordinates.
- **Final dataset scale:** Real 4M-row E06/E07/cache measurements are preserved from PR #7 (`reports/E02/spark_results.json`), while E08/E09/E04e controlled matrix runs use bounded fixtures and synthetic unique-ID scaling on a single host.
