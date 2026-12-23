# F02 — reproducible component environment

F02 establishes a compatible component stack before P01 and the PORTAL slice.
Its approved base is `98ce1a0bad1eb0200ec5a83805ec9e666e9fc245`, which records
F01 acceptance of `2ba5ccc8d5bf1ad478f1fb54f78e3229fcaf1fab`.

## Environments and boundaries

- Lightweight laptop: Python 3.11 standard library for fixture tests and the
  runner. No Spark/Java/HDFS/MongoDB installation on the host is necessary.
- Integration component image: Python 3.11, Java 17, Spark 3.5.7, matching
  Scala 2.12 Kafka connector, GraphFrames Python/JVM artifacts, MongoDB client
  and Streamlit. Keep the existing PeMS dependency files and Dockerfile intact.
- `deployment/f02/dev.json` and `deploy.json` separate resource settings from
  application behavior. These limits are bounded trial configurations, not
  measured capacity recommendations. Both use a single local Spark driver.
- Kafka, HDFS and MongoDB run in an isolated Compose project with no published
  host ports. MongoDB credentials are generated per run and passed only at
  runtime. No credentials or source observations are embedded in the image.
- This single-host component harness is not P02's Kubernetes deployment,
  F03 inventory, production security, or a throughput benchmark.

## Run

From the repository root, use Python **3.11**:

```powershell
python scripts/f02.py --help
python scripts/f02.py --check-config
python -m unittest discover -s tests -p test_f02_runner.py -v
python scripts/f02.py --run-id f02-development-01
```

The last command requires a running Linux Docker engine with Compose v2 and
network access for the first build. It builds the image, starts isolated
services, runs the fixture, records resources, and tears down only that run's
project and disposable volumes. It does not use the PeMS Compose stack or
production volumes. Use a new run ID for every run; existing evidence and
existing isolated projects are never overwritten.

For the alternative resource configuration:

```powershell
python scripts/f02.py --config deployment/f02/deploy.json
```

Running this profile locally still does not establish acceptance on Son's PC.
Coordinate F03 inventory/access and obtain downstream/lead review before final
F02 acceptance. P02 owns Kubernetes manifests and the six deployment gates.

## Independent expected values

The synthetic component rows are `(1,62.0), (2,25.0), (3,null)`; these are not
PORTAL transport events or measurements and introduce no contract changes.

1. Spark's real Kafka sink writes three JSON payloads to a new single-partition
   topic. Structured Streaming reads them using the aligned Kafka connector;
   all keys/values and the null must match. Save query source progress.
2. Spark writes the same typed rows to HDFS Parquet and reads them back. Compare
   all values, including null; this exercises the client/server boundary.
3. MongoDB's fixture repeats an upsert without duplication, changes revision
   1 to 2 conditionally, rejects an older write, rejects an invalid BSON schema,
   and rejects an anonymous read. This proves basic server/driver mechanics,
   not P01's complete serving identities/concurrency/publication protocol.
4. A labelled synthetic directed graph `a → b → c` has three vertices, two
   edges, one `a → c` two-hop path and indegrees `b=1,c=1`. Run GraphFrames
   calculations rather than merely importing the Python wrapper. No real-road
   topology is inferred.
5. A minimal headless Streamlit process must respond `ok` to its health request.
   This is a runtime smoke, not I03 dashboard functionality.
6. Reject a deliberately incorrect expected Spark version; host tests reject
   invalid configuration, preserve old evidence, reject existing projects and
   retain a failure report if Docker is unavailable. A genuinely incompatible
   JVM artifact will fail resolution or the real graph/connector execution;
   the negative version check alone does not simulate every such incompatibility.

## Versions and evidence

`deployment/f02/versions.json` fixes external image manifest digests. Build-time
Maven resolution aligns Spark/Scala artifacts and copies resolved jars into the
image; runtime smoke requires no package download. The results record actual
Python/JVM/Scala/Hadoop-client/server versions, resolved Python packages, jar
checksums, Docker image IDs and registry digests where available. Local worker
image IDs are not registry pull references: publishing/export for shared-host
deployment is a reviewed handoff, not an automatic push by this task.

The initial Streamlit 1.51.0 candidate conflicts with the preserved pandas
3.1.0 pin (`pandas<3`). Its failed build is retained. Streamlit 1.68.0 supports
`pandas<4`; the selected stack must still pass the actual smoke and `pip check`.
Dependency additions are proposed for lead/affected-owner review.

Evidence is written under `reports/F02/<run-id>/`: `manifest.json` contains
base SHA, source/config hashes, command, environment and limitations;
`results.json` contains check ID, expected/actual values, status and resources;
`images.json`, `resources.json`, Kafka progress and logs provide supporting
evidence. Resource samples report observed usage with timing and gaps, not
true peaks for every service or steady-state capacity. The worker additionally
reports its cgroup peak when available. Missing counters are unmeasured, not zero.

The runner exits nonzero on build/service/check failure. Successful local
component execution is recorded as `component_checks_passed_acceptance_pending`;
it does not mark the tracker Done. CI runs the same harness on an Ubuntu runner
when this branch is submitted through an authorized PR, and uploads evidence.

See [F02 evidence](../reports/F02/README.md), [F02 brief](tasks/F02.md),
[handoff](implementation-handoff.md), and [deployment strategy](deployment-strategy.md).

Sources used for dependency resolution:
[GraphFrames Spark/Scala artifacts](https://graphframes.io/02-quick-start/01-installation.html),
[PyMongo compatibility](https://www.mongodb.com/docs/drivers/compatibility/),
[Streamlit release metadata](https://pypi.org/pypi/streamlit/1.68.0/json).
