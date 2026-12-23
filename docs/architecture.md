# Architecture and ownership

## Why Lambda

Streaming gives prompt provisional results, while batch recomputes history after late data or corrections. Both must apply the same quality, identity and aggregation rules. For traffic/quality aggregates, a batch result replaces a provisional result for the same key; the dashboard must never sum both.

```mermaid
flowchart LR
  P[PORTAL JSON and metadata] --> R[Immutable HDFS raw zone]
  W[IEM weather CSV and station metadata] --> R
  R --> K[Traffic replay to Kafka]
  K --> S[Spark streaming validation and inference]
  R --> B[Spark batch correction and ML training]
  S --> V[Versioned Parquet results]
  B --> V
  B --> M[Saved MLlib pipeline]
  M --> S
  V --> N[MongoDB idempotent serving writer]
  N --> D[Streamlit dashboard]
```

This diagram is the target. Existing main implements PeMS replay, Kafka, Spark validation/windowing and local Parquet. PR #4 adds finite demo orchestration, summaries and verification. HDFS, MongoDB, PORTAL adapters, model training/inference and dashboard are implementation tasks, not completed components.

## Interfaces and reconciliation

Use [data contract](data-contract.md) everywhere. Batch chooses resolved revisions from immutable observations. Streaming deduplicates revision IDs and writes provisional window results; late/corrected records remain in raw storage even if excluded from live computation. Watermark starts at 10 minutes as a testable policy, not an acquisition guarantee. No silent offset-loss continuation in the PORTAL path.

For each aggregate key, select the highest published batch revision if present, otherwise the highest stream revision. Writers cannot overwrite a batch result with a stream retry. A batch run first writes immutable Parquet under a unique run ID, validates counts, and publishes a completion manifest; only complete runs may be served. MongoDB uses conditional atomic upserts per document. This is per-key consistency, not a claim that all dashboard rows change atomically. Store selected layer, run ID, revision and update time. A new correction triggers a new batch revision; the dashboard marks pending corrections. Test failure before/after manifest publication and during MongoDB writes.

## Versions and environments

Keep repository Python 3.11, Spark/PySpark 3.5.7 and container Java 17 baseline. [Spark 3.5.7 documentation](https://spark.apache.org/docs/3.5.7/) supports Python 3.8+ and Java 8/11/17; host Java 21 is not the verified project baseline. Kafka Compose currently declares 3.9.1. Keep Spark Kafka connector aligned with Spark version and actual Scala build. Existing Python pins remain unchanged; installation compatibility is not established by syntax validation.

[GraphFrames installation documentation](https://graphframes.io/02-quick-start/01-installation.html) provides separate Spark-major/Scala artifacts and a Python package. F02 must resolve and smoke-test matching artifacts against the actual Spark build before pinning. HDFS, MongoDB client/server, Streamlit and monitoring versions also require F02 compatibility evidence; none is newly pinned in this preparation. Record image digests, Python/JVM/Scala versions and lock resolution. Do not install the entire stack on each laptop.

Primary deployment candidate: Son's shared PC with reported 32 GB RAM, running reproducible Kubernetes deployment; CPU, disk, OS, network and actual capacity remain unverified. Fallback: Linux cloud VMs using the same code/images and environment-specific manifests. Laptops use lightweight component configurations; classroom demonstration uses secure remote access. CI and the shared PC handle bounded integration. Schedule batch ML separately from streaming. Final PC acceptance requires all six measured gates in [deployment strategy](deployment-strategy.md), including representative PORTAL input, resource use, restart/persistence and remote access. No paid provisioning or irreversible system changes without approval.

Keep service endpoints, credentials, storage paths and resource settings external to application code. Use one Kubernetes manifest base with development/shared-PC/cloud configurations, not separate application forks. Backup, model export, compatible checkpoint recovery or raw replay, and cloud migration procedures are specified in the deployment strategy. These are implementation requirements, not claims of deployment readiness.

## Ownership and structure

| Owner | Owned modules (new paths are proposals) | Shared coordination |
|---|---|---|
| Le Anh Son | `src/freewaypulse/data/`, metadata manifests, quality policy/fixtures | Manages physical PC/availability and verifies hardware, disk and networking (F03); coordinates secure access with Thanh and quality rules with Spark owner |
| Project Lead — Dang Thinh Tuong Minh | `analytics/`, proposed `ml/`, decisions and evaluation | Approves contracts and acceptance |
| Nguyen Tuan Minh | `streaming/`, proposed `batch/`, shared Spark transforms | Owns Spark schemas with lead review |
| Hoang Nguyen Long | `producer/`, proposed `dashboard/` | Kafka contract with Thanh; dashboard queries with lead |
| Nguyen Tat Thanh | `platform.py`, proposed `storage/`, deployment and monitoring | Owns Kubernetes/storage/MongoDB/monitoring, initial feasibility and cloud fallback; coordinates secure access with Son |

`config.py`, `.env.example`, dependency files, Compose/Dockerfile, CI, data contract and shared fixtures require coordinated review by Thanh and the affected owner; contract changes additionally require lead approval. Host availability, storage and remote-access changes require coordination with Son and Thanh; other members remain responsible for their components and resource evidence. Keep existing modules; new modules are created by assigned tasks only. Do not move Phase 00 scripts or raw data as part of implementation convenience.

## Failure and observability

Preserve malformed records with reason/provenance; retry transient delivery failures with bounded backoff and report terminal failures. Do not acknowledge successful processing before durable output. Use separate checkpoints per query, schema/policy version and dataset namespace. Monitor Kafka lag, processed/invalid/missing counts, watermark, state rows, batch duration, sink failures and disk use. Alerts need documented thresholds from baseline measurements. Recovery resumes from checkpoints or recomputes a completed raw manifest; idempotent writes prevent replay duplication. Backup/restore, access controls and failure drills are tasks, not current guarantees.

## Final preparation corrections

Canonical transport fields are created by I01; S01 validates them and adds metadata/quality/usable silver fields, as specified in data-contract.md. A02's one as-of builder is shared by batch and streaming; issued forecasts use only information available at issuance. Aggregate correction may rewrite history but never mutate issued predictions. P01 atomically applies aggregate layer/revision precedence, detects equal-revision conflicts and publishes tombstones for removed keys. Predictions use immutable keys rather than batch-wins publication. Dataset versions and decision manifests isolate reproducible runs; D03 supplies approved final acquisition without blocking fixture/November development.

## Planned weather and analytical interfaces

[Weather contract](weather-contract.md) specifies IEM source semantics, Son's early feasibility decision, canonical weather storage and effective-dated station mapping. Weather ingestion is a secondary batch source into the same HDFS system. S02 normalizes and joins it; S03 uses the same A02 as-of function over a bounded weather archive, filtering every issuance by observation/availability/arrival time. This does not require another service or weather Kafka topic. Traffic continues when weather is missing, stale or excluded.

[ML feature contract](ml-feature-contract.md) defines speed forecasting and onset warning, both with Spark MLlib and shared batch/stream features. Tuan supplies Spark transforms, Son supplies source/quality/mapping evidence, and the lead owns labels, feature freeze and model evaluation. Thanh schedules batch training separately from streaming; Long displays model objective, provenance, warning probability and weather fallback. [Implementation handoff](implementation-handoff.md) defines artifact locations, configuration and planned execution interfaces. [Requirements coverage](requirements-coverage.md) maps each required technique to a real use case and evidence.
