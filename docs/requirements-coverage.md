# Current professor requirement coverage

The system must solve unreliable traffic-data processing and demonstrate the required engineering techniques with evidence. This matrix assigns each technique a practical use and a correctness check; **planned coverage is not completed implementation**. The [Phase 01 matrix](archive/phase01/requirements-coverage.md) is historical. The [experiment plan](experiment-plan.md) controls comparisons and evidence; its E01–E12 are experiment IDs, distinct from task IDs E01–E03.

| Requirement | Meaningful use | Responsible owner / tasks | Experiment and independent correctness test | Required evidence |
|---|---|---|---|---|
| Lambda Architecture | Provisional stream conditions corrected by historical batch after late/conflicting observations | Tuan + Thanh / S02,S03,P01 | E12 delayed/revised/removed-key fixture; selected values match single-run truth | Before/after values, frozen manifests, discrepancy/retry log |
| Apache Spark | Shared typed traffic/weather transformations and features | Tuan / S01,S02,S03 | I02 manual raw-to-silver/window outputs | Executed jobs, stage schemas/counts, version/config |
| Kafka/message queue | Bounded historical replay with failure/delivery verification | Long / I01,I02 | E10,E11 acknowledged IDs reconciled with sink IDs; broker/producer interruption | Delivery vs sink throughput, errors/retries, partitions/offsets |
| HDFS/distributed storage | Durable raw, partitioned silver/gold, checkpoint/model storage | Thanh / P01,P02 | E07,E11 read/write/checksum/restore | Configured replicas, storage bytes, read plans, recovery limits |
| NoSQL | Indexed current conditions and immutable issued predictions | Thanh / P01 | E11,E12 concurrent allocation/upsert and prediction conflicts | Mongo index/query plans, race logs, stable keys |
| Kubernetes/cloud | Reproducible shared-PC deployment and cloud fallback | Thanh + Son / F02,F03,P02 | E10,E11 six deployment gates and external access | Image digests, rendered/applied manifests, CPU/RAM/disk/network traces |
| Complex aggregations / analytical window functions | Exact-grid lags, trailing mean/std, recurrence and quality by detector/day | Tuan + lead / S02,A01,A02 | E02,E03 manual small-window/gap/threshold oracle | Spark window plans and expected/actual tables |
| Pivot and unpivot | Wide daily quality-category summary and long-form reporting | Tuan / S02,E02 | E08 fixed-category round-trip including zero/null groups | Input/pivot/unpivot counts and equality |
| Custom aggregation | Completeness-weighted diagnostic with verified reading expectations | Tuan / S02,E02 | E08 hand mean/zero denominator; merged partial sums vs native sums | Formula, implementation, plans/cost; separate from serving mean |
| Multiple-stage / chained transformations | Parse, resolve, metadata join, quality grid, weather as-of join, features | Tuan + lead / S01,S02,A02 | E06 cardinality/key checks at each stage | Stage counts, lineage, plans and final oracle equality |
| Custom UDFs | Explain/test speed classification against native expressions | Tuan / S02,E02 | E08 thresholds/nulls equal native result | UDF/native plans, total elapsed/Python transfer cost, chosen default |
| Broadcast joins | Small effective-dated metadata/weather mapping | Tuan / S02,E02 | E06 resolved membership/left-row preservation vs reference | Actual BroadcastHashJoin plan, size/shuffle/timing |
| Sort-merge joins | Large detector-time grid/traffic/label join | Tuan / S02,E02 | E06 equal key/value multiset and no duplicate labels | Actual SortMergeJoin plan, shuffle/spill/time |
| Multiple-join optimization | Filter dates/resolve identities before metadata/weather/labels | Tuan / S02,E02 | E06 reordered strategies return equal nulls/keys/values | Plans, intermediate cardinality, runtime/resource comparison |
| Partition pruning | Date-scoped batch correction and historical query | Thanh + Tuan / P01,S02,E02 | E07 same selected rows as full scan | PartitionFilters, files/bytes read, elapsed time |
| Bucketing | Repeated detector joins on supported batch catalog | Tuan + Thanh / F02,S02,E02 | E08 bucketed/unbucketed equivalent joins | Catalog/version, bucket plan, setup and repeated-join cost; explicit blocker if unsupported |
| Caching / persistence | Reused filtered features during comparisons | Tuan + lead / S02,A02,E02 | E08 cached/uncached equal; cleanup verified | Cache materialization + reuse total, memory/spill/unpersist |
| Query optimization / execution plans | Choose joins/partitions using actual plans and statistics | Tuan / S02,E02 | E06–E08 output equality with AQE/settings controlled | Formatted plans, statistics, repeated time/shuffle/spill |
| Structured Streaming / output modes | Append finalized windows; update provisional output; bounded complete-mode demo | Tuan / S03,E02 | E09 mode-specific known microbatches using compatible sinks | Query plans/progress, output sequences; complete-mode state limits |
| Watermarking / late data | Bound live windows while retaining late input for batch | Tuan / S03 | E09 below/above/boundary lateness and out-of-order cases | Watermark/event/arrival timeline, included/dropped/archived IDs |
| State management | Dedup/window/feature buffers with eviction and durable checkpoint | Tuan / S03 | E09 long clock advance, inactive detector eviction and restart | State rows/bytes, eviction/recovery logs and bounded-domain caveats |
| Exactly-once guarantees within tested boundaries | Idempotent per-key publication despite replay/partial writes | Thanh + Tuan / P01,S02,S03,P03 | E11,E12 crashes/races/retries vs uninterrupted reference | Key/value equality, failure matrix, acknowledged unproven/cross-document boundaries |
| Spark MLlib | Speed regression and congestion-onset classifiers | Lead / A02,A03 | E03 exact labels, chronological cutoff, save/load and as-of parity | Model/feature/split manifests, baselines, MAE/RMSE/PR metrics, coverage/runtime |
| GraphFrames | Directed connectivity coverage and paths on verified separate network | Lead / A04 | E05 known reachable/disconnected/direction cases | Edge provenance, graph output/runtime; professor disposition if only synthetic |
| Statistical computations | Quality/gap distributions, recurrence, mean/variance/error analysis | Son + lead / D02,A01,A02,E01 | E01–E04 known defect counts and hand-calculated statistics | Denominators, error/coverage tables, natural vs injected distinction |
| Time-series analysis | Exact lags, missing runs, chronological labels and onset lead intervals | Lead + Tuan / A01,A02,S02 | E03,E04 gaps/DST/availability/split-crossing oracle | Feature lineage, purged/excluded counts, interval-bounded lead time |
| Multiple sources / weather | Traffic + metadata + historical IEM observations, traffic-only fallback | Son + Tuan + lead / D01,D03,S02,A02,A03 | E04 observed/available/arrival as-of checks; paired weather ablation | Source/mapping/coverage decision, normalized fields, paired samples and fallback counts |

## Eleven required lessons

Each report lesson must state **problem/context/impact → approaches tried and trade-offs → implemented solution and measurements → key takeaways/limits**. Do not fill categories with a technology list. The experiment plan has the complete evidence protocol.

| Category | Owner / report tasks | Required investigation and evidence |
|---|---|---|
| 1. Data ingestion | Son, Long / R01,R03 | Source diversity, quality, late arrivals, duplicates/revisions; D01/D03/I01/E01/E09/E11 |
| 2. Spark processing | Tuan / R02 | Memory, partition tuning, joins and cost-based/actual query plans; E06/E08 |
| 3. Stream processing | Tuan / R02 | Windows, watermarks, state, recovery and scoped exactly-once; E09/E11/E12 |
| 4. Data storage | Thanh / R04 | Formats, compression, partitioning, hot/cold retention and restore; E07/E11 |
| 5. System integration | Long, Thanh / R03,R04 | Service discovery, error handling, bounded retries/circuit-breaking decision, balancing rationale; I02/P02/E11 |
| 6. Performance optimization | Tuan, Thanh / R02,R04 | Cache, queries, resources and bottlenecks; E06/E08/E10 |
| 7. Monitoring and debugging | Thanh / R04 | Metrics, alerts, correlated logs and root cause of a controlled failure; P03/E11 |
| 8. Scaling | Thanh / R04 | Vertical vs worker/multi-machine scaling, auto-scaling decision, resource/cost planning; E10 |
| 9. Data quality and testing | Son / R01 | Validation, fixtures/integration/performance, recovery and controlled defects; E01/E02/I02 |
| 10. Security and governance | Son, Thanh / R01,R04 | Access/usage basis, authentication, encryption configuration, audit logs; D01/P03 access tests |
| 11. Fault tolerance | Thanh / R04 | Recovery, actual replica configuration, backup and disaster-recovery limits; E11 |

## Mandatory work and conditional results

All listed professor techniques require implementation/evidence or an explicit recorded professor-approved disposition. Weather evaluation is required if its feasibility gate passes; a failed gate produces a measured exclusion decision and traffic-only results. Spatial features remain optional; GraphFrames coverage itself is not silently optional. Bucketing incompatibility is a blocker to that requirement until resolved or accepted as an exception. Extra horizons, incidents, larger hyperparameter grids, GPU models and new services are outside the required work.

R05 maintains the final evidence/status audit. Until runtime experiments execute, rows above are **planned**, not PASS. This update checks specification consistency and synthetic oracles only.
