# Data contract v1 — preparation baseline

## Purpose and compatibility

This target contract prevents five members from independently interpreting detector IDs, missing values or corrections. It does not describe the current PeMS wire format. New PORTAL topics and schema versions isolate migration. Changes require lead review. JSON uses UTF-8, explicit null, finite numbers and no NaN/Infinity; timestamps are ISO 8601 strings on the wire and Spark UTC TimestampType after parsing. Long means signed 64-bit integer; double means finite floating point.

## Raw source and canonical event

Preserve complete source JSON responses byte-for-byte plus acquisition manifest `{uri, sha256, retrieved_at_utc, request_parameters, source, schema_observed, row_count}`. PORTAL row shape includes `id`, `detector_id`, `starttime` with offset, `resolution` (`00:05:00`), `speed`, `occupancy`, `volume`, `countreadings` and optional derived fields. Do not discard unknown source fields; do not presume response-envelope stability. Adapter locates rows from the recorded envelope and rejects undocumented shapes.

| Canonical field | Type / nullable | Meaning |
|---|---|---|
| schema_version | int / no | 1 |
| event_id | string / no | `portal:detector:<id>\|<UTC ISO seconds Z>\|300`; literal separators, no spaces |
| revision_id | string / no | event_id + `\|` + payload_sha256 |
| payload_sha256 | string / no | SHA256 of original row under `portal-json-v1` below; includes source id and all original fields, excludes envelope/derived fields |
| source | string / no | `portal` |
| source_record_id | string / yes | source id converted to string; not the logical event key |
| detector_key | string / no | `portal:detector:<id>` |
| station_key | string / yes | `portal:freeway:<id>` or `portal:ramp:<id>` only through effective-dated resolved membership |
| event_time_utc | timestamp / no | measurement interval start, normalized to UTC; identity unchanged |
| interval_end_utc | timestamp / no | event_time_utc + resolution_seconds; interval is half-open |
| source_published_at_utc | timestamp / yes | verified publication instant if supplied; never invented |
| available_at_utc | timestamp / no | declared availability in source/replay timeline; see timing rule |
| availability_basis | string / no | `verified_publication` or `assumed_end_plus_5min` |
| availability_policy_version | string / no | `availability-v1`; included in dataset/feature manifests |
| original_starttime | string / no | original timestamp including numeric offset |
| original_offset_minutes | int / no | e.g. -420 or -480 |
| resolution_seconds | int / no | 300 in v1; other resolutions rejected for this path |
| speed_mph | double / yes | original speed; invalid/suspicious value retained here |
| occupancy_pct | double / yes | original occupancy percentage; do not divide twice |
| volume_raw | double / yes | uninterpreted source value |
| volume_unit | string / no | `unresolved` until a versioned source decision |
| countreadings | long / yes | reported number of underlying readings |
| expected_readings | long / yes | only from verified source/device metadata; never assume 15 globally |
| metadata_version | string / yes | immutable metadata manifest identifier |
| quality_flags | array<string> / no | sorted unique flags; empty permitted |
| usable_speed_mph | double / yes | quality-policy-selected value, not replacement of raw speed |
| usable_occupancy_pct | double / yes | null when missing or outside 0–100 |
| policy_version | string / no | `quality-v1` |
| ingested_at_utc | timestamp / no | ingestion instant; excluded from payload hash |
| raw_ref | string / no | immutable source URI + row locator |

Original source bytes remain authoritative when JSON canonicalization changes numeric formatting. Identical payload hash is an exact duplicate of a logical event. Different hashes for one event are conflicting revisions: retain all, flag `conflicting_revision`, and exclude the key from trusted analytics until a resolution record selects a revision. Do not invent a source revision order from acquisition time. Resolution schema: `{event_id, selected_revision_id, decision_id, decided_at_utc, reason}`; only an approved decision or documented source revision semantics resolves a conflict. Batch reads a fixed decision manifest; streaming issues a pending-correction marker.

Bad identity, missing offset, malformed timestamp/resolution or non-finite numbers route the entire row to quarantine with raw_ref and reason; field-level invalidity only nulls the usable field. Unknown metadata does not invalidate detector-only analysis. DST repeated local hours with different offsets are different instants and different IDs. No naive local timestamp joins. No PeMS `observed_percent` field is manufactured.

## Metadata and quality

Detector metadata Parquet: `detector_key:string, station_key:string?, highway:string?, direction:string?, lane:int?, effective_from_utc:timestamp, effective_to_utc:timestamp?, classification_status:string, evidence_ref:string, expected_readings:long?, metadata_version:string`. Intervals are half-open; no overlapping accepted memberships per detector. `classification_status` is `source_view_matched`, `verified`, `uncertain` or `synthetic`; unknown/ambiguous membership yields null station_key.

Station metadata: `station_key:string, highway:string, direction:string, milepost:double?, longitude:double?, latitude:double?, crs:string?, effective_from_utc:timestamp, effective_to_utc:timestamp?, evidence_ref:string, metadata_version:string`. Only declared EPSG:4326 coordinates populate lon/lat; preserve unknown source geometry separately. Graph edges: `src:string, dst:string, effective_from_utc:timestamp, effective_to_utc:timestamp?, status:string, evidence_ref:string`; physical analysis uses only verified current edges.

Flags: `missing_speed`, `invalid_speed_negative`, `suspicious_speed_high` (>120 mph provisional), `invalid_occupancy`, `negative_volume`, `invalid_countreadings`, `incomplete_readings`, `unknown_expected_readings`, `unknown_metadata`, `ambiguous_metadata`, `volume_units_unresolved`, `conflicting_revision`. Duplicate/delayed status belongs to delivery audit, not payload identity. Missing intervals are generated by comparing active metadata membership to a UTC five-minute grid, never by inserting fake observations.

## Transport, storage and serving

Kafka topics: `freewaypulse.portal.events.v1` canonical transport events (base fields below); `freewaypulse.portal.quarantine.v1` `{raw_ref, reason, ingested_at_utc}`. Key is detector_key UTF-8; values JSON. Preserve event time separately from Kafka arrival time. Partition counts and retention are environment configuration recorded by deployment; changing key/partition assumptions requires review. Raw persistence precedes replay, so late/drop outcomes remain recoverable.

HDFS root `/freewaypulse/v1/<dataset_id>/`: `raw/acquisition_id=<id>/`, `metadata/version=<id>/`, `silver/event_date=<UTC YYYY-MM-DD>/run_id=<id>/`, `gold/<product>/event_date=<date>/run_id=<id>/`, `models/<model_id>/`, `manifests/<run_id>.json`, `checkpoints/<query_id>/<policy_version>/`. Raw JSON; silver/gold Parquet. Dataset and run IDs must be path-safe. Avoid partitions per detector or tiny window. Local tests mirror layout under a temporary root.

Spark silver schema is the canonical event table plus resolved revision decision. Aggregate schema: `entity_key:string, window_start_utc:timestamp, window_end_utc:timestamp, mean_speed_mph:double?, mean_occupancy_pct:double?, expected_detector_count:long?, received_detector_count:long, usable_speed_count:long, coverage:double?, traffic_state:string, persistent_congestion:boolean?, policy_version:string, layer:string, revision:long, run_id:string, updated_at_utc:timestamp`. Five-minute windows are half-open. No sum of volume. Null coverage when expected membership is unknown.

MongoDB collections: `traffic_windows`, `predictions`, `quality_windows`, `system_status`, `run_manifests`. Unique `_id` for traffic/quality is `<dataset_id>|<entity_key>|<window_start_utc>|<window_seconds>|<policy_version>`; reconciliation uses exactly the same key. Store `layer` (`stream`/`batch`), monotonic dataset/layer revision allocated atomically and bound to run manifest, run ID and values. Publish conditional upserts according to architecture precedence. Separate dataset IDs for synthetic tests and acquired observations. Never combine opposite directions or namespace-colliding station IDs.

## Features, predictions and dashboard

The time contract distinguishes measurement time from knowledge and execution time:

| Time | Meaning |
|---|---|
| event_time_utc / interval_end_utc | Start/end of the five-minute measured interval |
| available_at_utc | Earliest permitted use in the declared availability model |
| issuance_time_utc | Scheduled decision instant on a five-minute UTC grid in the source/replay timeline; features are frozen here |
| target_interval_start_utc / target_interval_end_utc | Speed: [issuance+15 min, issuance+20 min); onset: [issuance, issuance+15 min), with three complete future intervals |
| kafka_arrived_at_utc | Actual consumer-observed arrival wall clock; not historic publication time |
| replay_available_at_utc | Simulated availability/arrival instant in the replay timeline, including injected delays |
| processed_at_utc / generated_at_utc | Actual processing/emission wall clocks; never replaced by a historical timestamp |

Publication times are absent in the inspected historical source. Default `availability-v1` assumes availability **five minutes after interval end**. This is a deliberately delayed simulation assumption, not proof of the provider's delay upper bound. Run lag sensitivity at 0/5/10 minutes and report that historical backfills/publication delays are unknown. A verified publication time must be >= interval end; an earlier inconsistent time is rejected for availability use. Retrieval time in 2026 is not the publication time of an older interval.

A feature may use a measurement only if interval_end <= issuance AND available_at <= issuance AND replay_available_at <= issuance AND it was received before the feature snapshot. At equal timestamps use deterministic arrival-before-tick ordering. A batch builder simulates the same ticks, availability and arrival policy as streaming; it must not scan the entire historical table without this filter. A delayed microbatch cannot retroactively insert newly arrived records into an already issued forecast. Keep input revision IDs and the frozen feature snapshot hash. Late corrections can change historical traffic summaries, but never rewrite issued predictions or their original features. Unknown historical revision publication prevents claims of true point-in-time reconstruction: exclude known conflicts until a decision is available and label remaining results as retrospective availability simulation on a frozen source vintage.

The **nominal 15-minute horizon is issuance to target interval start**, not measurement-start to target-start and not issuance to interval end. Historical replay advances a logical decision clock after eligible events have been processed. Wall-clock runtime may be accelerated and does not describe a live forecast lead. Store `emission_delay_seconds` against the mapped scheduled replay tick. For an unaccelerated/live demonstration, report actual target-start minus actual emission time as effective lead; delayed emission is not a full 15-minute live prediction and must be labelled (suppress if target has begun). No live-source forecast guarantee is made here.

Example (UTC): [08:00,08:05) speed 60 becomes assumed available at 08:10; [08:05,08:10) is not available until 08:15. At issuance 08:10, only the first and earlier available intervals can contribute. Target is [08:25,08:30), exactly 15 minutes from issuance to target start. Its truth becomes assumed available at 08:35. At the next issuance 08:15, target is [08:30,08:35). Missing [08:25,08:30) means the first prediction has no evaluable target; never substitute the next observed interval.

Feature row and labels: use [ML feature contract v2](ml-feature-contract.md) for exact names, types, windows and objective-specific labels. It supersedes the former minimal v1 feature list; the raw transport schema remains v1. Exact-grid anchors/lags, availability/arrival/decision cutoffs, missing-value preservation and saved training-only preprocessing remain mandatory. Keep label tables out of inference. Weather metadata, units, revision identity and as-of joins follow [weather contract](weather-contract.md).
Speed prediction: `{prediction_objective:speed_15m, dataset_version, detector_key, issuance_time_utc, target_interval_start_utc, target_interval_end_utc, horizon_seconds:900, prediction_mph, model_id, feature_version, availability_policy_version, feature_snapshot_hash, generated_at_utc, emission_delay_seconds, quality_flags, run_id}`. `_id` is `<dataset_version>|<detector_key>|<issuance_time_utc>|900|<model_id>|<feature_version>|<prediction_scope>`. `prediction_scope` is `issued` or `evaluation:<evaluation_run_id>` as defined below. Issued predictions are immutable: identical retries are no-ops; different payload under the same key is a conflict. Retrospective model reruns use a new model/run evaluation namespace and never replace issued forecasts via batch precedence. Save MLlib pipeline + manifest with feature/availability versions, exact split boundaries, dataset version, dependency versions and evaluation reference.

Dashboard reads MongoDB through a small repository/query module: `current_conditions(dataset_id, as_of_utc)`, `history(dataset_id, entity_key, start_utc, end_utc)`, `predictions(dataset_id, detector_key, start_utc, end_utc)`, `quality(...)`, `system_status(dataset_id)`. Return documents above, sorted by UTC time, bounded by configured row limit with pagination. Show replay clock separately from wall clock, layer, freshness, missing coverage and model ID. Missing values appear as unavailable, never zero. No separate HTTP API required initially.

Examples and manually specified expected outputs: [synthetic fixtures](../tests/fixtures/portal_v1/README.md). Integration acceptance: [acceptance specification](integration-acceptance.md).

## Supporting serving schemas

All MongoDB timestamps use BSON Date UTC; `_id`, dataset IDs, policy/model IDs and references are strings. Counts/revisions are integers, measurements are doubles, unavailable fields are null. API-free dashboard query functions return these types; serialization for exports uses ISO UTC strings.

- `quality_windows`: same aggregate identity/time/layer/revision fields as traffic_windows, plus `expected_record_count:long?`, `received_record_count:long`, `usable_speed_count:long`, `missing_record_count:long?`, `invalid_occupancy_count:long`, `suspicious_speed_count:long`, `incomplete_readings_count:long`, `conflicting_event_count:long`, `coverage:double?`. Counts describe distinct logical events after exact deduplication; received includes unresolved conflicts, usable excludes them. Expected/missing counts are null where membership is unknown. Count duplicate deliveries separately in ingestion metrics.
- `system_status`: `_id=<dataset_id>|<component>`, `dataset_id`, `component`, `observed_at_utc:timestamp`, `status:string` in healthy/degraded/unavailable/unknown, `replay_event_time_utc:timestamp?`, `kafka_lag:long?`, `last_success_utc:timestamp?`, `error_count:long`, `details:string?`. Never represent an unmeasured metric as zero. Historical status evidence goes to monitoring logs.
- `run_manifests`: `_id=<dataset_id>|<run_id>`, `dataset_id`, `run_id`, `layer`, `revision:long`, `status:string` in pending/complete/failed, `input_manifest_refs:array<string>`, `metadata_version`, `decision_manifest_ref:string`, `policy_version`, `output_refs:array<string>`, `row_counts:map<string,long>`, `started_at_utc`, `completed_at_utc:timestamp?`, `commit_sha:string`. Only complete manifests authorize publication.

Dataset splits must contain issuance and the entire target interval; a target ending exactly at the exclusive split end is permitted. The following feature instants belong to the next split. See analytics design for exact boundaries and knowledge cutoffs.

## Field creation, validation and publication ownership

I01 (Long) creates canonical transport/base fields: identity/hash/source/raw_ref, original measurements, offset/interval bounds, acquisition timestamp and declared availability policy. These fields plus schema_version are the Kafka payload; station membership, expected_readings, metadata_version, policy_version, quality_flags and usable fields are **silver enrichment fields**, created by S01 (Tuan Minh) using D01 metadata and Son's quality policy. They are not required in producer messages and producer-supplied enrichment must not override Spark validation. S01 independently recomputes/checks identity/time/units, adds consumer arrival/processing clocks and emits one shared silver schema. Malformed transport rows are quarantined with raw_ref. A02 owns one feature builder for batch and streaming; A03 owns model inference, with S03 invoking that same builder against a frozen as-of state.

Acquisition and dataset manifests include immutable dataset_version, parent_version if any, chunk status/count/hash, metadata/decision/availability versions, approved scope and source conditions. Use dataset_version in the existing dataset_id storage namespace and aggregate keys: changing source bytes or scope creates a new version. P01/P03 own storage/publication, Son owns acquisition manifests, lead owns split/model decisions.

Batch precedence applies to traffic/quality aggregates only. P01 allocates monotonically increasing revisions per dataset/layer; a run uses its allocated revision for every aggregate key it publishes. Atomically accept greater `(layer_rank, revision)` (batch=1, stream=0); equal rank/revision+payload is a retry, different payload is a conflict. Validate manifest complete before upsert. A batch snapshot that removes a formerly published aggregate must publish a tombstone/unknown result for that key, preventing an older valid value from surviving. A pending late correction is visible in status until a later completed batch revision replaces it. Cross-document visibility is not atomic; expose run ID; readers needing a consistent whole-run snapshot must use immutable Parquet through a completed manifest, because the current-value MongoDB collection can temporarily mix per-key revisions. Metadata/decision versions and input cutoffs belong in each run manifest. Preserve all raw revisions even when stream watermark excludes them.

## F01 deterministic identity and publication protocol

These rules resolve the preparation ambiguities without changing the architecture. The synthetic oracle is in `tests/fixtures/portal_v1/f01_identity.json`; it is not a production implementation.

### Revision hashing: portal-json-v1

Hash the complete original source row, including `id` and unknown source fields. Exclude acquisition envelope, Kafka metadata and all derived canonical/silver fields. Consequently a changed source id or unknown source field is a different revision, even if speeds agree; this is a deliberate provenance-preserving choice. Retain the original response-byte checksum in the acquisition manifest separately.

Parse JSON numbers directly into exact decimal values, never via binary floats. Reject duplicate object keys, NaN/Infinity, malformed JSON and unpaired Unicode surrogates. Serialize recursively: sort object keys by Unicode scalar value; preserve array order; use JSON strings with \" for quotes, \\ for backslashes, short JSON escapes for backspace/formfeed/newline/carriage-return/tab, lowercase \u00xx for other U+0000–001F controls, UTF-8 characters otherwise (no ASCII escaping or Unicode normalization); booleans/null are lowercase JSON literals. Use no whitespace outside strings. Numbers use fixed-point base ten, no exponent, no leading plus, strip fractional trailing zeros and a redundant decimal point; all numerical zeros become `0`. Thus 1, 1.0 and 1e0 hash identically, while different Unicode code-point sequences remain different. Exact decimal parsing is required across implementations. SHA-256 of these UTF-8 bytes is lowercase hex. Source raw values/bytes are never rewritten by this normalization.

`event_id` still uses detector + UTC interval start + 300, independent of source row id. `revision_id = event_id + '|' + payload_sha256`. Two revisions of one event require conflict resolution; metadata lookup does not alter payload hashing. S01 recomputes using the same canonicalization as I01. Both owners must pass the supplied byte/hash vectors.

### Issued predictions versus retrospective evaluation

Use one existing `predictions` collection with disjoint key suffixes: `issued` for the operational forecast; `evaluation:<evaluation_run_id>` for a retrospective run. Add `prediction_scope:string`, `evaluation_run_id:string?` (null for issued). Evaluation IDs are assigned once per evaluation manifest; retries reuse the ID, a new rerun gets a new ID. Dashboard current/predicted views query only `issued`; evaluation views explicitly select a run. Identifier components controlled by this project must be nonempty and must not contain `|`; timestamps use UTC seconds with Z.

Retry equality compares SHA-256 of portal-json-v1 serialization of exactly the common fields: prediction_objective, dataset_version, detector_key, issuance_time_utc, target_interval_start_utc, target_interval_end_utc, horizon_seconds, model_id, feature_version, availability_policy_version, feature_snapshot_hash, sorted unique quality_flags, prediction_scope and evaluation_run_id. For speed_15m additionally include prediction_mph; for onset_15m additionally include onset_probability, warning and decision_threshold. Reject fields belonging to the other objective. Exclude generated_at_utc, emission_delay_seconds and processing run_id. First insert preserves those original audit fields. Use unique `_id` and insert-only behavior: duplicate ID + equal semantic hash is a no-op; different hash is a reported conflict, never an overwrite. Do not recompute a frozen forecast merely to retry its write. Batch aggregate precedence never applies to predictions.

### Concurrent revision allocation and aggregate publication

P01 is the logical publication owner; multiple worker processes use MongoDB atomic operations, not local counters. Within `run_manifests`, reserve `_id = counter|<dataset_version>|<layer>` control records with `next_revision:long`. Initialize with an idempotent upsert; retry duplicate-key initialization races. Allocate using single-document atomic `findOneAndUpdate` with `$inc: {next_revision: 1}`, returning the incremented value. Different concurrent calls get different numbers. Sequence gaps are allowed and never reused.

For `_id = <dataset_version>|<run_id>`, bind a reserved revision using atomic set-if-absent; a retry reads and reuses the stored revision. If two processes race on the same run, only the first binding wins; the unused number is a permitted gap. A bound run's input/metadata/decision manifests, layer, policy, revision and output hashes cannot change. Reserve only after inputs are frozen. Reprocessing older inputs is a new explicitly labelled historical run and must not publish into the current serving namespace; a completed-current run must include the latest accepted corrections at its frozen cutoff. Revisions order publication runs, not source truth or a source correction priority.

Write immutable Parquet, validate it, then atomically transition the bound manifest from pending to complete with output hashes. Failed or pending runs cannot publish. Every sink writer verifies this binding/completion before writing. For an aggregate unique `_id`, use a conditional single-document update matching stored lower `(layer_rank, revision)`; batch rank 1 outranks stream rank 0. For absent documents insert with the unique key; on an insertion race reread and retry the comparison. Equal rank/revision with equal semantic output hash is a retry; differing hash is a conflict. Higher stored rank/revision means stale write, ignored and counted. Timestamps/audit fields are excluded from the semantic output hash; metric values, key, policy, tombstone and input lineage are included. Persist tombstones as unknown results at the new revision.

A detected unresolved conflict/late correction immediately sets a pending marker in quality/system status for affected keys; preserve the prior served result with that warning until a completed batch replaces/tombstones it. Record pending decision/input generation; clear a marker only when the published batch covers that generation, using a conditional update so a concurrent newer marker is not lost. MongoDB operations are per-document; no cross-document exactly-once claim. P01 must failure-test allocation, run binding, unique-key races, stale/equal revision writes and pending-marker races on the selected deployment before claiming runtime correctness. Counter gaps, partial sink progress and restarts are repaired by replaying the same completed manifest with stable keys/revisions.

Manifest extension for this protocol: `next_revision:long` only on counter control records; ordinary runs add `input_generation:long` and `semantic_output_hashes:map<string,string>`. The publisher assigns an increasing input generation when accepting a new correction/decision manifest, in run_manifests via the same atomic-counter pattern. Pending markers carry the highest required generation; a batch can clear only markers <= its bound generation. Independent workers must not invent generations from wall clocks. Recovery compares generation and manifests; a later allocated revision cannot authorize an older generation to replace newer current input. The conditional aggregate write also rejects a lower input_generation within the same layer, even when its revision is higher. Cross-layer batch precedence remains subject to the completed batch covering the affected pending corrections.

## Objective-specific prediction extension

The raw traffic schema remains unchanged; new predictions have `prediction_schema_version=2`. Include this version in semantic hashing. Common fields and existing key/scope rules remain mandatory. `prediction_objective` is `speed_15m` or `onset_15m`. Speed uses prediction_mph and target [I+900,I+1200); onset uses onset_probability in [0,1], decision_threshold in [0,1], warning=(probability>=threshold), and target [I,I+900). Use exact field names `target_interval_start_utc` and `target_interval_end_utc` for both. horizon_seconds=900 describes time to speed target start or length of onset window, as identified by the objective. Models are namespaced speed-/onset-; validators reject mismatches. V1 oracle fixtures remain historical protocol examples; new v2 tests verify objective/version-aware hashing. Issued records remain immutable, audit-only retries do not conflict, and evaluation reruns use their own scope.

Weather/model provenance is bound by model/feature manifests and feature_snapshot_hash. Snapshot digest is SHA-256 of portal-json-v1 applied to feature_version, dataset_version, detector_key, issuance_time_utc, availability_policy_version, weather_dataset_version, mapping_version, weather_policy_version, the ordered feature name/value object, and sorted contributing traffic/weather revision IDs plus applicable decision IDs. Nullable weather keys are explicit null. Preserve the frozen serialized snapshot for retries; do not reconstruct it from a later Spark run. Numeric parity tolerance verifies separate batch/stream calculations; equal frozen payload bytes are required for retry identity. Record any floating point normalization as a new feature version rather than silently changing hashing.
