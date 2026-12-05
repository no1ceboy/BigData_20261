# Implementation interfaces and execution handoff

## Purpose and status

Members need reproducible inputs and outputs before implementing separate components. This document fixes handoff locations and execution procedures; the data, weather and ML contracts define field meanings. All interfaces marked **planned** must be implemented by their owners. They are not available merely because they appear here. Existing PeMS commands remain unchanged.

## Configuration and artifact locations

`ROOT` is the configurable storage root (default HDFS `/freewaypulse/v1`), `D` an immutable dataset version, and `R` a run ID. Local component tests mirror the layout in temporary storage. Paths below are templates, not checked-in data.

Planned configuration: `FREEWAYPULSE_ROOT`, `DATASET_VERSION`, `METADATA_VERSION`, `DECISION_MANIFEST`, `WEATHER_MANIFEST`, `MODEL_MANIFEST`, `MONGODB_URI` (secret), `MONGODB_DATABASE`, existing `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `REPLAY_EVENTS_PER_SECOND`, `SPARK_WATERMARK`; also `SPARK_SHUFFLE_PARTITIONS`, `SPARK_EXECUTOR_MEMORY`, `SPARK_EXECUTOR_CORES`, `CHECKPOINT_ROOT`, `REPORTS_DIR`. Owners validate and record effective values. Required missing configuration fails startup; unavailable optional weather selects the explicitly logged traffic-only model. F02/P02 measure resource settings. No IP, credential or machine-specific path belongs in code or public evidence.

| Artifact | Location and required content | Producer → consumer |
|---|---|---|
| Traffic raw | `ROOT/D/raw/acquisition_id=<id>/`: original JSON bytes and request manifest; preserve all source fields | D03 → I01,S01,S02 |
| Metadata | `ROOT/D/metadata/version=<version>/detectors.parquet`, `stations.parquet`, `edges.parquet`, `manifest.json`; effective-dated schemas in data contract | D01 → all data consumers |
| Weather | Raw CSV, canonical records, station metadata and mapping paths in [weather contract](weather-contract.md) | D01/D03 → S02,A02,S03 |
| Silver/quarantine | `ROOT/D/silver/event_date=<date>/run_id=R/`; `ROOT/D/quarantine/run_id=R/` with raw_ref, reason, observed_at_utc; silver schema in data contract | S01 → D02,S02,S03,A01 |
| Estimates | `ROOT/D/gold/estimates/event_date=<date>/run_id=R/`: detector_key, event_time_utc, estimated_speed_mph, method, age_seconds, source_revision_id, policy_version | D02 → quality comparison; never replace targets |
| Traffic/quality gold | `ROOT/D/gold/<traffic_windows or quality_windows>/event_date=<date>/run_id=R/`; existing contract schemas and completed manifests | S02/S03/A01 → P01,I03 |
| Episodes/recurrence | `ROOT/D/gold/<episodes or recurrence>/event_date=<date>/run_id=R/`; episode fields: entity_key,start_utc,end_utc,duration_seconds,ongoing,policy_version; recurrence: entity_key,local_weekday,local_time_bin,utc_offset_minutes,congested_days,eligible_days,rate,policy_version | A01 → I03,E01 |
| ML features/labels | `ROOT/D/gold/<features or labels>/event_date=<date>/run_id=R/`; separate schemas in [ML feature contract](ml-feature-contract.md) and split manifest | A02 → A03 |
| Models/predictions | `ROOT/D/models/<model_id>/` PipelineModel plus manifest; predictions collection and `gold/predictions/...` with objective-specific contract | A03 → S03,P01,I03,P03 |
| Graph | `ROOT/D/gold/graph/run_id=R/`: vertices(id,source,status,evidence_ref), edges(src,dst,status,evidence_ref), components(id,component), paths(src,dst,path as array of IDs); separate network namespace in manifest | A04 → R05; only verified PORTAL edges may support A02 |
| Evidence | `reports/<task-id>/manifest.json`, `results.json`, tables/plans/logs. Manifest fields: task_id,run_id,git_sha,command,started_at_utc,environment,input_hashes,config_hash,seed,status,output_refs,limitations. Result fields: check_id,expected,actual,passed; metric fields: name,value,unit,sample_count | Each owner → downstream reviewer,R01–R05 |

Report tasks reference original evidence instead of copying bulk outputs. Every handoff includes schema version, hashes, row counts, unresolved conditions and a reproducible command. The receiving owner verifies hashes and runs the smallest fixture. No credentials or bulk observations in Git.

## Son's traffic acquisition procedure

Start with existing `data/portal-i205n-2026-11/`, local metadata snapshots and Phase 00 reports; discover filenames from recorded manifests. On a fresh checkout request the immutable manifest and authorized data location from Son. Source: `https://new.portal.its.pdx.edu/highways/api/freewaydata/`; recorded parameters: `start_date`, `end_date`, `highway_id`, `resolution=00:05:00`, `format=json`. Resolve highway IDs/directions from recorded highway metadata, never numeric ordering or display station IDs.

D01 records exact metadata request URLs/checksums from investigation artifacts and verifies responses through bounded pilots. Preserve detector/station IDs, source namespace/agency, highway/direction, lane, milepost, geometry/CRS, active dates and source-view evidence. Missing fields stay null. Qualified mainline membership requires effective dates and matching evidence. A ramp and freeway sharing a numeric station ID are distinct objects. Detector-only eligibility may survive unknown station membership. Mileposts support review but do not uniquely identify membership or prove adjacency.

D03 starts with one corridor/day chunk, one request in flight, at least 1 second between requests, 30-second timeout and at most 3 retries (2/4/8 seconds; honor longer Retry-After). These are conservative project settings, not verified PORTAL quotas. Stop on persistent denial/rate limiting. First probe start/end inclusion and response envelope with adjoining short requests; record returned minimum/maximum times. Do not assume half-open API bounds: preserve responses, then filter to approved UTC bounds and deduplicate boundary events. Validate source offset, 300-second resolution, detector membership and schema before completion. Unknown envelope or truncated JSON is a failed chunk, never an empty success.

Preserve `id, detector_id, starttime, resolution, speed, occupancy, volume, countreadings, complete` when supplied, plus all unknown fields. `complete` remains raw evidence with unverified meaning; do not manufacture an observed-data percentage. Expected readings remain null without source/device evidence; volume units remain unresolved. Record request, response hash, bytes, rows, retrieval time, elapsed seconds, returned dates/detectors and metadata version. Write partial files, verify, then atomically rename; journal completed hashes. Retry verifies existing bytes instead of appending. Changed bytes create a new acquisition/version.

Proposed final scope remains June–November 2026, I-205 NB/I-5 NB/I-84 EB, subject to explicit approval, source conditions, eligibility and storage measurements. Budget raw + processed + temporary shuffle + checkpoints + backup and reserve; 14.3 million is an estimate. Son gives Long raw manifests, Tuan metadata/quality/weather inputs, Thanh storage estimates, and the lead split/exposure/weather decisions. Weather uses its separate documented endpoint; incidents remain optional.

## Planned execution interfaces

These commands are **planned**, not runnable production commands today. Every new entry point supports `--help`, validates JSON configuration, records effective settings and returns nonzero on failed acceptance. Config files reference the artifacts above and contain no secrets. Run unit fixtures before service integration or approved larger workloads. Owners may reuse an existing entry point, but must update this table and their brief together.

| Task | Planned command or procedure | Required configuration |
|---|---|---|
| F01 | Existing `python -m unittest discover -s tests -p "test_phase03_*.py"`; review both parents and candidate diff | Base/merge SHAs, diff hash, contract versions, review decision |
| F02 | Implemented component harness: `python scripts/f02.py --config deployment/f02/dev.json`; see [F02 environment](f02-environment.md). Local success is not shared-PC acceptance. | Image digests, Python/JVM/Scala/connector versions, dev/deploy profiles; F03 for shared-PC acceptance |
| F03 | Read-only OS inventory and authenticated network test on Son's host | CPU/core/RAM/OS/disk/free bytes, bandwidth/latency, NAT, availability |
| D01 | `python -m freewaypulse.data.metadata --config <metadata.json>`; `python -m freewaypulse.data.weather --config <weather-pilot.json> --probe` | Source manifests, approved pilot bounds, metadata version, weather gates |
| D02 | `spark-submit <quality-job.py> --config <quality.json>` | Active membership, quality-v1, carry-forward age 300 seconds, seed 2026 |
| D03 | `python -m freewaypulse.data.acquire --config <acquisition.json> --resume`; weather module with approved scope | Approval, corridors/dates, journal, storage/retry limits, split versions |
| I01 | `python -m freewaypulse.producer.portal --config <replay.json>` | Manifest, topic, event limit/rate, arrival schedule, delivery timeout |
| I02 | `python -m freewaypulse.integration --config <slice.json>` | Fixtures, temporary namespace, services, timeout, expected outputs |
| I03 | `streamlit run <dashboard-entry.py> -- --config <dashboard.json>` | Mongo database, dataset, issued/evaluation selection, page limit 1000, freshness thresholds |
| S01 | `spark-submit <validation-job.py> --config <validation.json>` | Raw/canonical input, metadata/decisions, quality-v1, quarantine root |
| S02 | `spark-submit <batch-job.py> --config <batch.json>` | Frozen input/generation, date bounds, run, weather mapping, join strategy |
| S03 | `spark-submit <stream-job.py> --config <stream.json>` | Topic, watermark 10 minutes, initial trigger 5 seconds, checkpoints, model/weather manifests |
| A01 | `spark-submit <analytics-job.py> --config <analytics.json>` | Speeds 20/40/55 mph, coverage 0.5, episode 3 intervals, recurrence minimum 5 days |
| A02 | `spark-submit <features-job.py> --config <features.json>` | Feature/weather versions, 300-second ticks, availability-v1, split/exposure, objectives |
| A03 | `spark-submit <train-job.py> --config <training.json>`; separate inference smoke | Model grid/seed 2026, split, features, forecast/onset objective |
| A04 | `spark-submit <graph-job.py> --config <graph.json>` | Namespace, verified effective-date edges, provenance, known paths |
| P01 | Implemented `python -m freewaypulse.storage.publish --config <publish.json>`; real acceptance: `python scripts/p01.py`; [API/runbook](storage-p01.md) | Completed manifest, external HDFS/Mongo settings, dataset/layer/revision/generation; bounded owner-supplied gold |
| P02 | `kubectl kustomize deployment/overlays/<dev or shared-pc or cloud>`; approved host applies it | Same image digests, endpoints/secrets, resources, persistent volumes |
| P03 | Written backup/restore and scoped failure drill | Backup hashes, target/time, recovery namespace, alert/access settings |
| E01 | `python -m freewaypulse.experiments.quality --config <experiment.json>` | E01/E02 inputs, seed 2026, defects, methods, independent truth |
| E02 | `python -m freewaypulse.experiments.spark --config <experiment.json>` | E06–E09 matrix, cold/warm, 3 repetitions, plans/resources, Spark settings |
| E03 | `python -m freewaypulse.experiments.system --config <experiment.json>` | E10–E12 rates/workers/duration, failure points, deployed config, truth |
| R01–R05 | Review manifests, reproduce one selected table, rehearse section/demo | Claim-to-evidence table, unresolved/approved exceptions |

Existing `.env.example` is the reusable PeMS profile until F02 adds PORTAL configuration. Missing planned commands are implementation work, not a reason to invent passing evidence.

## Shared Spark processing details

S02 chains validation → revision resolution → effective-dated metadata join → quality grid → availability-filtered weather join → aggregates/features. Broadcast only measured small metadata/weather partitions; use sort-merge for large traffic/grid/label joins. Check cardinality and row preservation after each stage; compare join order with equal outputs.

Pivot daily quality counts by fixed categories `usable, missing, invalid, conflict`; unpivot to detector/date/category/count and compare counts including zero categories. Custom completeness-weighted diagnostic mean: for usable speed `s_i` and verified positive expected readings `e_i`, weight `w_i=min(1,max(0,countreadings_i/e_i))`; mean is `sum(w_i*s_i)/sum(w_i)`, null at zero total weight. Missing counts/unknown expectations are excluded and counted. Test mergeable partial sums against hand calculations. This diagnostic never replaces the equal-detector station mean. Compare custom aggregation with native sums and a classification UDF with native case expressions; include Python/JVM transfer costs. No unresolved volume weights.

E02 tests date pruning, compression, supported catalog bucketing, cache/persist with unpersist, shuffle partitions and actual physical plans/AQE, including setup costs. Unsupported bucketing needs version/error evidence and an explicit disposition, not a completion claim.

S03 separates aggregation/dedup state from the feature buffer. Retain 60 minutes of eligible traffic context plus the declared lateness allowance per detector; evict expired windows/revisions and dormant detector state. Keep compact episode/recurrence summaries separately. Archived weather may be preloaded for a bounded replay period, but every issuance must filter observation, availability and replay-arrival timestamps. Append/update/complete demonstrations use compatible bounded queries/sinks and separate checkpoints. Complete mode may retain all groups: bound that demonstration's domain rather than claiming watermarks automatically bound its state. Persist late/conflicting raw input before the stateful query for batch correction.
