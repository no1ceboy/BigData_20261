# F02 environment evidence

Owner: Nguyễn Tất Thanh. Approved source base: `98ce1a0bad1eb0200ec5a83805ec9e666e9fc245`.

Local component verification **passed on 5 December 2026**. Final F02 acceptance
still requires F03 shared-host inventory/access and downstream/lead review. The
tracker has not been changed. No shared-PC or Kubernetes deployment is claimed.
The user confirmed that F03/access are not yet available and requested completion
of the local portion first; this deliverable satisfies that local scope.

| Evidence | Measured outcome |
| --- | --- |
| Development profile, `f02-local-20261205-e` | All 9 component/version checks passed |
| Deployment component trial profile, `f02-local-20261205-d` | All 9 checks passed with separate resource limits |
| Lightweight/config/contract/document regression checks | 51 passed, 0 failed |
| Kafka | Three synthetic JSON values written through Spark and read through Structured Streaming; values/null match |
| HDFS | Same three rows round-trip through Parquet; null preserved; server 3.4.1 |
| MongoDB | Retry count1; revision2 selected; stale update0; bad BSON rejected; anonymous read denied |
| GraphFrames | Three vertices, two edges, directed two-hop path a-to-c and expected indegrees |
| Streamlit | Real headless health endpoint responds ok |

The selected runtime is Python 3.11.14, Java 17.0.21.1, Spark 3.5.7,
Scala 2.12.18, Spark Kafka connector 3.5.7, Kafka 3.9.1, Hadoop client 3.3.4 /
HDFS server 3.4.1, MongoDB 8.0.17 / PyMongo 4.10.1, GraphFrames 0.12.3 and
Streamlit 1.68.0. The client/server Hadoop difference was exercised by the actual
HDFS round-trip. See [validation.json](validation.json) for complete checks,
versions, source/config hashes, image identities and observed resources, and
[lightweight-tests.txt](lightweight-tests.txt) for regression results.

Run `python scripts/f02.py` from the repository root; see the
[runbook](../../docs/f02-environment.md). Generated per-run logs and JSON evidence
remain under `reports/F02/<run-id>/` (ignored for f02-prefixed runs); CI uploads
these as an artifact when an authorized PR/dispatch runs. CI has not executed in
this task. The compact summary above references original per-run evidence and
its checksums; it is not a claim that these uncommitted changes have a Git SHA.

Failures retained during development:
- `f02-local-20261205-a`: pip rejected Streamlit 1.51.0 with pandas 3.1.0.
- `f02-local-20261205-b`: HDFS/GraphFrames/MongoDB/Streamlit passed; Kafka's
  temporary AdminClient was destroyed before its request completed. The host
  resource sampler also encountered a Docker stats EOF. Both are corrected for
  the next run; the original failure evidence is retained locally.
