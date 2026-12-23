# Small PORTAL acceptance specification

This is a future test specification, not an implemented full pipeline. Run synthetic fixtures under dataset `synthetic-phase03`, isolated topics/paths/collections and a disposable checkpoint root. Never overwrite real data or reuse live offsets.

1. Persist synthetic raw JSON and acquisition/metadata manifests; replay `cases.json` in listed arrival order. Preserve the duplicate and conflicting revisions in raw storage.
2. Canonicalize IDs/timestamps and apply the supplied synthetic metadata. Check every case against `expected.json`: namespace distinction, repeated DST hour, null speed, invalid field handling and unknown volume semantics.
3. Deduplicate identical revisions, mark unresolved conflict, and compare active interval grid to received keys. Validate station means/coverage against the hand-calculated fixture.
4. Write silver/gold Parquet to HDFS, including invalid raw values and separate usable values. Publish a stream revision to MongoDB and display it in Streamlit with synthetic/replay labels.
5. Batch recompute from the same frozen inputs/decision manifest, publish complete manifest, upsert a batch revision and verify it supersedes stream for the same key. Retry the old stream write and confirm batch persists. Do not add both values.
6. Introduce a late correction and explicit resolution; expect a new batch revision and updated dashboard. Compare entire selected serving key set and values with an independent fixture oracle.
7. Restart from checkpoint and retry a sink write. Confirm no duplicate serving keys or lost approved corrections. Separately interrupt during write; save observed outcomes rather than assuming exactly-once.

Acceptance evidence: raw and unique counts, every expected fixture assertion, HDFS manifest/Parquet schema, MongoDB key/value exports without credentials, restart/failure logs and dashboard screenshots. Numeric comparisons tolerance 1e-9 for these synthetic means, exact strings/counts/keys. Run ID, commit, configuration and service versions required. Container startup alone is not a pass. Forecast acceptance additionally checks the issuance/availability/target-interval oracle in `forecast_timeline.json` and feature parity after model load; that later test is owned by A02/A03.

For E09 use a separate synthetic query: microbatch 1 has event time 08:00; microbatch 2 has 08:20; microbatch 3 has 08:25. Wait for each batch completion and record actual watermark progress before sending microbatch 4 with new keys at 08:05 and 08:22. With a confirmed watermark of at least 08:10 and below 08:22, the 08:05 window is late and the 08:22 window remains eligible. If Spark progress differs, do not infer a drop from arrival order: wait/advance a controlled tick and record the watermark, then assert against observed progress. Both records remain available in raw storage for batch repair. Use separate IDs from the main fixture so this scenario does not change its counts. Test duplicate and conflicting revisions separately from lateness to isolate the mechanism.

## Deployment acceptance boundary

Passing this synthetic fixture is gate 2 input, not final approval of Son's PC. P02 must also execute all [deployment gates](deployment-strategy.md): hardware/network verification, measured CPU/RAM/disk, representative PORTAL workload, secure remote access, restart/persistent storage and bottleneck assessment. Use unchanged application/images with environment configuration; final classroom rehearsal accesses the deployed dashboard remotely.

Forecast integration additionally checks future/delayed revisions excluded at issuance, identical batch/stream feature snapshot hashes and immutable issued predictions after aggregate corrections. Publication tests include removed-key tombstones and equal-revision different-payload conflicts. These are planned runtime acceptance tests; preparation arithmetic tests do not execute the pipeline.
