# P01 — immutable storage and serving publication

Owner: Nguyễn Tất Thanh. This implements the approved F01 storage/publication
protocol on the pinned F02 environment. It preserves PeMS code and shared data,
weather and ML contracts. Inputs are owner-supplied gold records or Spark frames;
the writer does not invent measurements, train models or acquire observations.

## Problem and approach

Independent streaming and batch processes can race, restart or fail mid-write.
An unconditional Mongo upsert could replace a completed batch with a stale
stream retry; a retry could duplicate output or mutate an issued prediction.
P01 uses immutable HDFS artifacts plus a completed run gate, atomic MongoDB
counters/run binding and per-document compare-and-set. Per-key consistency is
intentional: an entire dashboard snapshot is not a cross-document transaction.

The F01 oracle remains an independent fixture; `storage.identity` is the actual
portal-json-v1 serializer. It uses exact Decimal parsing, rejects duplicate keys,
nonfinite values and unpaired surrogates, and passes the frozen byte/hash vectors.

## Configuration and public interfaces

Keep endpoints/secrets outside code. `StorageSettings.read()` requires
`FREEWAYPULSE_ROOT` (HDFS URI), `DATASET_VERSION`, `MONGODB_URI` and
`MONGODB_DATABASE`. Optional `P01_MAX_RUN_ROWS` defaults10000;
`P01_QUERY_LIMIT` defaults100, maximum1000. The secret URI is excluded from
settings repr and reports. Use an existing UTC Spark session and PyMongo client:

```python
settings = StorageSettings.read()
store = MongoStore(client[settings.database], settings.dataset)
store.create_indexes()
archive = HadoopArchive(spark, settings.root, settings.dataset, settings.max_rows)
service = StorageService(store, archive)

# inputs identifies frozen input manifests, metadata, decisions and quality policy.
service.prepare_frames(run_id, "stream", inputs,
                       {"traffic_windows": gold_frame}, commit_sha)
outcomes = service.publish(run_id)
```

Imports are from `freewaypulse.storage.settings`, `.mongo`, `.archive`, `.service`.
`prepare` accepts bounded dictionaries instead of Spark frames. The Spark adapter
accepts unassigned null run/layer/revision audit columns; actual bound values
are supplied by P01. Non-null mismatches fail. Neither adapter silently truncates
oversized input: split it into explicit bounded runs. Current implementation
collects up to the configured budget for independent hashing/validation; it is
not an unbounded distributed publisher or a six-month capacity demonstration.

`prepare` writes typed, date-partitioned Parquet under
`ROOT/D/gold/<collection>/event_date=<UTC date>/run_id=<run>`.
Traffic, quality and objective-specific prediction columns follow the contract.
Raw/weather/model zones are initialized under the same dataset namespace.
`archive.put_bytes`/`put_file` preserve original bytes and reject differing retries;
`write_frame` performs a value-checked immutable Parquet round trip for other
owner-supplied tables. The local file helper is limited to64 MiB per chunk;
acquisition/resumable bulk transfer remains D03's responsibility.

HDFS output is staged in a unique temporary path and renamed without overwrite
through FileContext. Existing output is verified and reused, never overwritten.
Spark uses the session's Parquet compression settings (default Snappy). Manifest
validation records each file URI, length and SHA256, checks all logical row
keys/values, and rejects added, missing or corrupted files.

## Publication protocol

1. `accept_inputs` assigns/reuses an input generation through atomic MongoDB
   counters and an immutable input binding. Do not derive generations from time.
2. `bind_run` reserves a dataset/layer revision and atomically binds one winning
   revision to the run. Concurrent losers reuse that binding or report a conflict.
   Counter gaps are allowed. Changed inputs/output digests cannot reuse the run.
3. Parquet values, counts and hashes must match the bound output plan. An immutable
   HDFS manifest is written, then the Mongo run transitions pending-to-complete.
   A crash before this gate leaves unservable artifacts; retry resumes safely.
4. `publish` rechecks completed bindings and physical/logical artifacts. Aggregate
   writes use per-document CAS with observed values/pending generation, unique
   IDs and `(batch rank, revision)` precedence. Lower generations cannot replace
   newer input. Equal revision/equal digest is retry; differing digest is conflict.
5. `mark_pending(collection, key, accepted_generation)` preserves the selected
   value with a warning. Batch results must cover that generation. Concurrent
   newer markers survive an older batch; late older markers cannot resurrect
   warnings already covered by a newer batch. Status bookkeeping is replayable.
6. Batch owners explicitly declare `removed_keys` from their frozen snapshot diff;
   P01 creates typed tombstones. It does not interpret missing rows in a partial
   input as permission to delete unrelated keys. Queries return UNKNOWN for the
   tombstone rather than falling back to an older valid window.
7. Prediction v2 IDs distinguish speed/onset, models/features and issued/evaluation
   scopes. First insert wins. Audit-only retry preserves the original emission
   fields; changed speed/probability conflicts. Prediction equality never uses
   batch-wins rules. Supply actual emission delay rather than filling unknown0.

Use `StorageService` for publication. Low-level `MongoStore` operations implement
the protocol for trusted storage code; they do not replace the HDFS validation
gate. Historical aggregate runs cannot publish into current serving; retrospective
prediction records use explicit evaluation scopes. Cross-document selected rows
may temporarily contain different run revisions; consistent whole-run readers
must use immutable Parquet from a completed manifest.

## CLI and queries

`python -m freewaypulse.storage.publish --help` works without starting services.
Inside the configured F02/P01 image:

```bash
python -m freewaypulse.storage.publish --config publish.json
```

Configuration is JSON with `action` (`stage`, `publish`, `stage-and-publish`) and
`run_id`. Staging also requires `layer`, `inputs`, `records` (collection-to-row
arrays) and actual `commit_sha`; optional `removed_keys` and `historical` apply
as above. Endpoints/credentials come from environment, not this file. A publish
retry needs only `{"action":"publish","run_id":"<completed-run>"}`. Optional
`report_dir` stores a new result file and refuses to overwrite existing evidence.
Unknown settings, bad schemas, incomplete manifests and conflicts return nonzero.

`ServingQueries(store, limit=100)` exposes `history`, `quality`, `predictions`,
`current_conditions` and `system_status`. Dataset namespace is fixed by store;
timestamps are BSON Date UTC. History/prediction bounds are half-open. Time pages
sort by `(UTC time,_id)` and accept `after=(time,key)`; status pages use `after_id`.
Predictions default to issued only; evaluation pages require an explicit scope.
Indexes support entity/time history and objective-independent model/scope keys.

## Reproduce actual acceptance and handoff

```powershell
$env:PYTHONPATH = 'src'
python -m unittest discover -s tests -p test_storage_identity.py -v
python scripts/p01.py
```

Use Python3.11 and Linux Docker/Compose. The harness builds from F02's pinned
images/dependency lock, creates an isolated synthetic namespace and runtime-only
credentials, tests actual Mongo processes/threads and HDFS, exercises the public
publish CLI, then recreates HDFS/Mongo containers with the same named volumes and
checks persisted hashes/selected values with a fresh worker. Finally it removes
only its isolated fixture project/volumes. No production volume or user dataset
is formatted or deleted. HDFS initialization briefly fixes permissions on that
new volume then runs HDFS as the image's nonroot hadoop user. Internal services
have no published host ports; production TLS/ACLs belong to P02/P03.

Original per-run reports/logs/resources live under `reports/P01/runs/` (ignored);
the reviewed compact evidence is [P01 results](../reports/P01/README.md).
`backup_inventory` lists immutable hashes and Mongo indexes for P03; it is not a
backup or a verified off-host restore. The single-host volume test does not prove
physical-host failover, Kafka checkpoint recovery or cloud readiness. Audit
counters are separate writes; a crash can omit an audit increment even though
replaying the completed manifest restores selected data correctly.

Tuan Minh receives `prepare_frames`/`publish` and frozen manifest rules; Long
receives bounded query/index interfaces; P02/P03 receive durable-volume and
backup inventory requirements. Downstream/lead review is separate from the
executed local acceptance. No shared-PC or final-data result is claimed.

Implementation references: [MongoDB atomic conditional updates](https://www.mongodb.com/docs/manual/core/write-operations-atomicity/)
and [Hadoop FileContext rename semantics](https://hadoop.apache.org/docs/current/api/org/apache/hadoop/fs/FileContext.html).
