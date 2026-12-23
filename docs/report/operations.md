# R04 — Operations evidence and deployment decision

The current trial advances F02 and P02–E03 with a local Kubernetes environment. It uses the locked F02 worker and existing P01 publication contract. The target-host decision remains open until the actual PORTAL slice and shared-PC measurements are available.

| Executed check on Thanh's machine | Observed result |
| --- | --- |
| F02 smoke suite after correcting host report ownership | 9 checks passed. The PeMS worker image also built after including the static HTML in the Docker build context. [F02 record](../../reports/F02/operations-recheck.json) |
| P02 on single-node kind v0.33.0 / Kubernetes v1.37.0 | Dev, shared-PC and cloud overlays rendered and passed server dry-run on the local API. Dev had 4 ready service pods, 3 bound PVCs and Streamlit returned `ok`. Kafka delivered 2/2 exact fixture payloads, and the dashboard reader Job passed. [P02 record](../../reports/P02/local-k8s/results.json) |
| P03 synthetic backup and restore on the dev cluster | Export 2.099 s, restore 10.276 s. Two MongoDB values and two indexes plus the HDFS file checksum matched. MongoDB and HDFS came back in 2.836 s and 58.125 s after pod replacement, retaining the source data. [P03 manifest](../../reports/P03/local-k8s/manifest.json) · [results](../../reports/P03/local-k8s/results.json) |
| E03 synthetic Kubernetes Job using real P01/HDFS/MongoDB | First publisher committed one batch row and exited 42. The retry pod started 10 s later at Kubernetes timestamp resolution. The job took 41.182 s overall, selected all 3 expected batch keys/values with 0 duplicates, and rejected all 3 stale stream writes. [E03 manifest](../../reports/E03/local-k8s/manifest.json) · [results](../../reports/E03/local-k8s/results.json) |

The HDFS recovery time includes waiting for the NameNode to leave safe mode. The first restore trial exposed why a live DataNode by itself is an insufficient readiness check: writes can still be blocked while the NameNode is in safe mode. The updated probe waits for both conditions, preserving the HDFS startup protection.

| P02 gate | Current result | Next required evidence |
| --- | --- | --- |
| Host, storage and network | F03 snapshot is preliminary | Recheck Sơn’s PC, storage location, available memory and measured network/access |
| Minimum pipeline | Kafka, HDFS, MongoDB and Streamlit manifests plus a bounded Kubernetes publisher Job | Run I02 through real PORTAL replay, Kafka, Spark and P01, then verify I03 values |
| Resource use | Requests/limits and PVCs declared | Idle and peak host/service CPU, RAM, IO, disk growth, lag and latency on the same workload |
| Representative PORTAL | Fixture drills available | Bounded representative run and input manifest from the approved dataset |
| Access and persistence | Synthetic MongoDB/HDFS recovery drill and reader access check | Authenticated external access, reconnect, managed credentials and compatible model/checkpoint restoration |
| Bottleneck decision | Pending integration and measured capacity | Retest, retain PC or justify Linux fallback from comparable measurements |

## Evidence and boundaries

- **Storage and integration.** P01 has real HDFS/MongoDB race and persistent-volume evidence. The current Kubernetes base supplies storage claims and service DNS. The small publisher Job does not run the Kafka-backed I02 orchestration.
- **Performance and scaling.** Measure E10 at three safe rates and worker counts with identical oracle outputs. Record p50/p95/p99 latency, selected-sink throughput, broker lag, host/service CPU/RAM/disk and the stopping reserve. Local readiness is insufficient to size the shared host or estimate cloud cost.
- **Monitoring and debugging.** Record Pod UID/replacement, Job retries and per-step timings. Wire the integrated workload’s Kafka lag, Spark checkpoint/state, storage headroom and error events to shared-PC alerting. Derive thresholds from the measured baseline and record alert delivery on a controlled failure.
- **Security and governance.** Runtime Mongo credentials are external Secrets; the dashboard uses a reader. The synthetic drill tests denial of an unauthenticated read. Record secure access, revocation, encrypted transport and audit evidence separately for the target environment.
- **Recovery.** P03 compares an archive restore of MongoDB keys/values/indexes and HDFS bytes, and E03 tests interruption and replay of a P01 batch publisher. Kafka offsets, external backup placement, model parity, whole-node failure and physical redundancy are separate checks.

See the [deployment and cloud runbook](../operations/kubernetes-and-cloud.md) and [recovery commands](../operations/monitoring-recovery-runbook.md).
