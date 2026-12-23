# Experiments and rubric coverage

## Why measure

The project's contribution is how unreliable data and distributed processing are handled. Compare against simple baselines, prove result correctness first, then measure performance. All experiments below are planned; no result is implied by a specification.

For every run record git SHA, dataset/metadata/decision hashes, dependency versions, machine/worker resources, timezone, Kafka partitions, Spark shuffle partitions/AQE settings, watermark, sink configuration, model seed and exact command. Freeze input and configuration between paired runs except the tested variable. Use at least three timed repetitions for performance comparisons where feasible, report cold/warm runs separately and all failures. Keep compact manifests, result tables and plans in `reports/<task-id>/`; keep bulk outputs outside Git. Natural defects and injected defects must be reported separately. Use synthetic input until acquisition conditions permit the larger data.

## Deployment feasibility protocol — 3 December 2026

Primary target is Son's shared PC (reported 32 GB RAM); Linux cloud VMs are fallback. See [deployment strategy](deployment-strategy.md) for six acceptance gates. F03 inventories CPU/OS/storage/network and availability; Thanh's P02 records initial feasibility and representative PORTAL results. Other members still measure their components. No PC capacity or successful cloud migration is claimed yet.

Before testing, declare input slice/hash, replay rate/duration, latency/lag targets, storage retention/free-space reserve and host resource limits. Begin with the synthetic slice, then an existing permitted November I-205 north sample that includes representative detector/time/quality conditions. Explain sampling and limits; do not bulk-acquire for feasibility. Measure idle and peak host/service CPU/RAM, disk capacity/growth/I/O, Spark spill/state, Kafka lag and end-to-end latency. Test training and streaming separately first. Preserve output correctness checks across resource changes.

Extend E10 to compare measured demand with the host's available capacity; extend E11 to authenticated remote access, service restart, persistent-volume recovery, model export/reload and compatible checkpoint restore or raw replay. Rehearse from an external/classroom-like network. A single host cannot demonstrate host-level redundancy even with several pods. Gate completion requires resource traces, workload manifest, correctness checks, restart/access results and a bottleneck decision. If insufficient, optimize and rerun the same workload or recommend Linux-VM resources from measurements. Cloud overlay rendering verifies configuration only; an unexecuted fallback remains untested. No paid provisioning or irreversible changes without approval.

## Experiment specifications

Each row inherits the reproducibility controls above. Completion requires the stated evidence and a passing independent correctness check; an honest negative result is acceptable.

| ID / question | Baseline → alternative | Input and controlled configuration | Correctness checks | Metrics and completion evidence | Implementation / evaluation |
|---|---|---|---|---|---|
| E01 Can quality checks detect defects and improve recovery? | Keep missing / raw values → flags plus isolated causal carry-forward | Synthetic labelled faults; mask known-good sample values, fixed seed and defect rates; natural profile separately | Exact injected labels; estimated values never overwrite truth; no use of future values | Precision/recall by defect, recovery MAE, retained coverage, long-gap failures; injection manifest and truth/prediction table | D02 / E01 |
| E02 Does coverage-aware station aggregation prevent misleading conditions? | Mean without quality gating → usable-field mean with membership and coverage threshold | Same detector grid, fixed missing lanes and extreme values; thresholds 0.5 and 0.75 | Manual two-lane means and namespaces; count only unique resolved events; null when no usable speed | Aggregate error against complete synthetic truth, state changes, coverage and threshold sensitivity | A01,D02 / E01 |
| E03 Do models improve speed forecasts and onset warnings? | Speed persistence/historical average → LR/GBT; onset historical rate → Logistic/GBT classification | Frozen dataset/split/exposure manifest, eligible targets and seed; fixed grid selected on validation only | Target interval starts issuance+900s and ends +1200s; availability-filtered features, complete interval/label-availability split purges, saved/load parity | MAE/RMSE overall and low target speed, coverage, training/inference time; split/model manifests and held-out table | A02,A03 / A03 |
| E04 Which features help reliably? | Traffic baseline → occupancy/quality → approved weather; controlled gaps and optional verified neighbors | Same model grid, split and common eligible targets | Train-only preprocessing, arrival-cutoff causality and column audit | Paired MAE/RMSE, availability, training cost; ablation table including no-improvement outcomes | A03 / A03 |
| E05 What does the verified graph support? | Independent detector analysis → components/paths on verified directed edges | Priority A verified PORTAL, B separately verified existing PeMS, C labelled synthetic; fixed graph/source version | Hand-checked reachable/disconnected pairs and edge evidence; synthetic/physical separation | Verified vertex/edge coverage, runtime, path checks; provenance and limitation report | A04 / A04 |
| E06 Which joins reduce shuffle safely? | Ordinary joins → broadcast metadata, sort-merge large joins and reordered multi-joins | Same data and query, fixed resources; record AQE and broadcast thresholds | Equal key/value multisets and no overlapping memberships; actual physical strategies shown | Runtime, shuffle, spills, plans and result hashes | S02 / E02 |
| E07 Which storage layout reduces reads? | JSON/unpartitioned Parquet → compressed date-partitioned Parquet | Same rows and one-day query; fixed codec per comparison | Round-trip nulls/IDs/values; equal selected rows | Stored bytes, files/bytes scanned, time; PartitionFilters plan and query evidence | P01,S02 / E02 |
| E08 Which optimization pays for repeated analysis? | Uncached/unbucketed → cache/persist and batch bucketing; native expressions versus custom UDF/aggregate | Repeated joins/queries on frozen batch data; same resources; include preparation/materialization cost | Equal outputs, hand-calculated custom aggregate, pivot/unpivot round-trip with null categories | Total time including setup, memory/spill/shuffle; plans and cleanup logs; explicit catalog compatibility limit if bucketing unavailable | S02 / E02 |
| E09 How do lateness and output mode affect state/results? | Ordered append → out-of-order, duplicates, update/complete where supported | Synthetic microbatches with controlled event times; fixed 10-minute watermark and query-specific checkpoints | Expected included/late records, final windows and revision dedup; separate continuous from finite snapshot semantics | State rows/bytes, latency, dropped/archived records; progress logs and mode-specific sink outputs | S03 / E02 |
| E10 Where does the system saturate? | One worker and low replay rate → multiple workers/increasing rate | Frozen bounded data, then approved larger data or explicitly synthetic scale workload; fixed topology except tested factor | Output key/count/value equality; synthetic workload labelled and cannot establish traffic representativeness | End-to-end p50/p95/p99 latency from ingress to selected sink, throughput, lag, CPU/RAM/disk and cost; repeated resource traces | F03,P02,P03 / E03 |
| E11 What survives a failure? | Uninterrupted run → stop consumer/broker/sink; crash mid-write; restore backup | Same fixture and checkpoints; record failure instant, replica count and persistent volumes | Compare selected keys/values to uninterrupted oracle; test unauthorized access separately | Loss/duplicates, alert delay, recovery time, backup age and restored coverage; fault logs and exports | P03 / E03 |
| E12 Can batch repair stream history without double counting? | Stream-only provisional view → completed batch plus stale stream retry | Same data, late correction, unresolved conflict then explicit decision; failures before/after manifest publish | Exact fixture keys; batch wins, invalid incomplete run hidden, repeated writes idempotent | Discrepancy counts, convergence time, pending correction counts; manifest and serving snapshots | S02,P01 / E03 |

Exactly-once claims are limited to tested input/sink/failure boundaries. Checkpoint restart alone does not prove atomicity across HDFS and MongoDB. If an experiment cannot run within available resources, retain it as blocked with reason and obtain lead/professor disposition; never invent results.

## Every professor requirement has an owner and evaluation

| Requirement | Implementation task | Evaluation / evidence |
|---|---|---|
| Lambda end-to-end | S02,S03,P01,I02,I03 | E12 plus integration acceptance |
| Spark, HDFS, Kafka, NoSQL, Kubernetes/cloud | F02,P01,I01,P02 | I02,E07,E10,E11 and deployment record |
| Window functions and advanced aggregation | S02,A01 | E02,E08, lag/percentile fixture |
| Pivot/unpivot | S02 | E08 round-trip with declared categories |
| Custom aggregation | S02 | E08 coverage-weighted test metric against manual oracle; never use unresolved volume as weights |
| Multiple transformations and chained operations | S01,S02,S03 | I02 and E06/E08 stage counts/plans |
| Custom UDF | S02 | E08 classification UDF versus equivalent native expression; production choice justified |
| Broadcast, sort-merge and multi-join optimization | S02 | E06 physical plans and correctness |
| Partition pruning and bucketing | P01,S02 | E07,E08; real supported catalog required for bucketing claim |
| Cache/persistence, query optimization and execution plans | S02 | E08 cold/warm totals and plans |
| Structured Streaming and output modes | S03 | E09 append/update/complete using compatible sinks |
| Watermarks, late data and state | S03 | E09 bounded state and explicit late handling |
| Exactly-once guarantees | P01,S02,S03,P03 | E11,E12 scoped failure results; document unproven boundaries |
| MLlib | A02,A03 | E03,E04 held-out metrics |
| GraphFrames | A04 | E05; mechanics on synthetic graph if topology blocked, professor approval needed for scope exception |
| Statistical computations and time series | D02,A01,A02 | E01,E02,E03 missingness, recurrence and exact-horizon evaluation |

## Eleven lessons and report owners

| Lesson | Evidence experiment | Report task |
|---|---|---|
| Ingestion: source diversity, quality, lateness, duplicates/versioning | E01,E09; traffic plus metadata and planned weather subject to early feasibility; incidents optional | R01,R03 |
| Spark: optimization, memory, partitions, cost-based plans | E06,E08 | R02 |
| Streaming: window/state/recovery/exactly-once scope | E09,E11 | R02 |
| Storage: formats, partitions, compression, hot/cold retention | E07,E11; P01 retention/backup rationale | R04 |
| Integration: discovery/errors/circuit breaking/load balancing | E11; P02 topology and bounded retry, justify absent circuit breaker/load balancer | R03,R04 |
| Performance: cache/resources/bottlenecks | E08,E10 | R02,R04 |
| Monitoring/debugging: metrics/alerts/logs/root cause | E11 and P02 remote access/persistent storage; P03 model export and checkpoint recovery | R04 |
| Scaling: horizontal/vertical/resource/cost planning | E10; manual scaling baseline, explain whether autoscaling is warranted | R04 |
| Quality/testing: validation/unit/integration/performance | E01,E02,I02 | R01 |
| Security/governance: access/encryption/audit/conditions | P03 access tests, deployment TLS configuration verification, D01 provenance/rights | R01,R04 |
| Fault tolerance: recovery/replication/backup/disaster recovery | E11; document replication actually configured and restore limits | R04 |

Each lesson uses: problem/context/impact → approaches and trade-offs → implemented solution with measurements → lessons and limitations. R05 assembles the evidence into the final narrative and checks unresolved rubric items with the professor.

## Final-evidence gates

D03 adds the approved immutable final dataset and actual acquisition/coverage evidence; it is not a prerequisite for fixture development or November pilot experiments. A03 and full-dataset E01/E02/E03 final claims require D03 acceptance, with an explicitly approved reduced scope if necessary. Use the exact split/exposure policy in analytics-design.md; November is already inspected. Freeze choices before final target release. E03/E04 forecasting experiments use issuance-to-target-start 15 minutes, interval-end+lag availability, the same batch/stream as-of features and recomputed baselines. Record 0/5/10-minute availability sensitivity and actual emission delay; do not equate replay simulation with live service accuracy. E05 follows A04's PORTAL/PeMS/synthetic alternatives without joining unrelated networks.

## Detailed analytical comparisons (E03/E04)

These extend the existing experiments, not the task list. The [ML feature contract](ml-feature-contract.md) owns formulas, model grids and labels; the [weather contract](weather-contract.md) owns source and as-of semantics. Lead owns E03/E04, Son supplies source/quality evidence and Tuan measures shared Spark feature preparation. Every row uses frozen dataset, split/exposure, availability, model grid, seed 2026 and common paired eligible IDs. Keep all traffic-only coverage separately. Validation selects models/thresholds; final targets remain sealed until the fitted model/config hashes are frozen.

| Comparison / question | Baseline → alternative | Input / controlled variable | Independent correctness check | Metrics / evidence | Limits |
|---|---|---|---|---|---|
| E03a: forecast exact future speed? | Persistence + training historical mean → regularized LR / GBT regression | Same speed target [I+15,I+20), chronological splits; only model changes | Hand target/time fixture; no future labels in training features; save/load equality | MAE/RMSE overall, target-speed<40 and anchor-speed<40; counts, model manifest, training/inference time | Simulation availability is not actual historical publication; prior November exposure disclosed |
| E03b: warn of onset? | Training historical onset rate → Logistic / GBT classification | Same online anchor>=40 and complete retrospective eligibility/three-slot labels; validation-only threshold grid | Known onset/negative/missing/already-congested fixtures; label availability purge | Precision/recall/F1/PR-AUC, TP/FP/FN, false warnings per 100 ticks/detector-day, interval lead bounds, coverage/exclusions | Strict conditional evaluation excludes incomplete/currently-congested truth; report these exclusions and warnings separately; single-class AUC undefined |
| E04a: do occupancy/quality help? | Temporal speed/calendar → +occupancy → +quality/history features | Same LR/GBT and Logistic/GBT candidate grids and eligible cohort | Feature column/lineage audit; expanding historical features cannot use own/future labels | Paired speed/onset metrics, coverage and compute cost per feature set | Ablations may show no improvement; do not choose design from final score |
| E04b: does weather add value? | Traffic-only → traffic+approved weather | Frozen mapping/fields/as-of lag; compare common eligible rows and full traffic-only set | Future observation/availability/arrival exclusion; stale/missing retains traffic; units/trace oracle | Paired overall/wet/low-visibility/cold/unknown-stratum metrics, matched N, fallback rate and join cost | Airport weather is regional; gates/50 sampled observations do not establish full coverage; conditional on D01/D03 acceptance |
| E04c: tolerate missing input? | Unmasked input → missing flags + training median; separate optional isolated causal carry-forward variant | Seed 2026; mask 5/10/20% known usable inputs, sparse gaps and 2/6-slot blocks; labels untouched, fixed selected models | Injection manifest against known values; no target contamination, no future carry-forward | Speed/onset degradation, prediction availability, coverage by gap length; truth/mask/prediction table | Synthetic defects measure controlled resilience, not natural defect frequency; carry-forward never becomes measured truth |
| E04d: consistent timing/parity? | Default traffic lag5/weather lag15 → traffic0/5/10 and weather5/15/30 minutes | Same data/model procedure with versioned anchor/feature alignment for each policy; all changes declared | Batch vs microbatch snapshot values to 1e-9; delayed/conflicting/DST/missing context oracle | Mismatch count/max difference, excluded IDs, emission delay, metrics sensitivity | Sensitivity is not latency calibration; no actual publication bound established |
| E04e: cost of feature preparation? | Small uncached baseline → 2x/4x input, measured cache/partition/join choices | Same transformation/schema/hardware; scale approved data or clearly named synthetic unique IDs/times; 3 runs | Independent fixture and equal sorted key/value outputs across strategies | Rows/s, elapsed, shuffle read/write, peak memory/spill, plan, output size, setup-inclusive time | One-PC worker scaling is not multi-host scaling; replicated/synthetic rows do not add independent traffic evidence |

Additional horizons and spatial feature ablation are optional. Verified-edge GraphFrames experiment E05 remains mandatory unless an exception is accepted. Weather failure ends repeated probing at the documented gate: record exclusion and proceed traffic-only rather than adding a new source indefinitely. Small experiments establish correctness first; the bounded model grids avoid uncontrolled compute costs.

## Engineering experiment execution limits

E01/E02 quality experiments compare naturally observed defects separately from injected ground truth. E06 uses measured metadata sizes and actual broadcast/sort-merge plans; filter/prune before the large traffic/label join, then compare multi-join orders. E07 includes JSON, unpartitioned Parquet and date-partitioned compressed Parquet with byte/scan equality. E08 includes setup/materialization costs for bucketing/cache, native/custom aggregation and UDF comparisons. Formulas/category policy are in [implementation handoff](implementation-handoff.md).

E09 append/update/complete queries use supported sinks and separate checkpoints. Complete-mode groups may be retained indefinitely: constrain its demonstration domain and report the limitation. Test explicit state eviction with a clock advancing beyond the maximum feature context and watermark; do not infer boundedness from one short run.

E10 begins at three declared bounded replay rates and at least two worker configurations within the measured host budget; record attempted/delivered producer rate and unique selected-sink throughput separately. Define p50/p95/p99 latency from actual ingress wall-clock to sink selection, plus logical issuance/emission delay separately. Declare duration, disk/memory reserve and stop conditions before load. If the host cannot sustain the matrix, report the measured limit instead of silently dropping failures.

E11/E12 include concurrent revision allocation, same-run binding, stale/equal payload conflicts, input-generation races, partial Mongo writes, checkpoint restart and backup/model reload. Single-document atomicity and stable keys do not imply cross-document atomicity or exactly-once acquisition. Verify final key/value equality against uninterrupted truth and state the exact tested failure boundary. Cloud overlay rendering alone is configuration evidence, not deployment/recovery evidence.

Every major experiment inherits question, baseline/alternative, frozen input/controls, independent correctness checks, metrics, evidence and limitations above. Missing resource counters are recorded as unmeasured, not zero. Report honest negative results. [Current requirement mapping](requirements-coverage.md) assigns every professor item and eleven lessons to these experiments and owners.
