# P03 — Monitoring, Backup, and Recovery Runbook

## Executable Kubernetes drills

Use the [P02 setup](kubernetes-and-cloud.md) and a **disposable** namespace. Labelling it `freewaypulse-ops-drill=enabled` explicitly opts in to pod replacement. Use an explicit context and a fresh, lowercase alphanumeric run ID for every execution.

```powershell
kubectl --context <context> label namespace <namespace> freewaypulse-ops-drill=enabled
python scripts/ops_drill.py p03 --context <context> --namespace <namespace> --run-id p03trial01 --report-dir <new-private-report-dir> --backup-dir <new-private-backup-dir>
python scripts/ops_drill.py e03 --context <context> --namespace <namespace> --run-id e03trial01 --report-dir <new-private-report-dir>
```

Add `--kubeconfig <file>` when using a dedicated kubeconfig. The P03 drill exports a synthetic MongoDB collection and an HDFS fixture to files, records SHA-256, replaces MongoDB and HDFS Pods, verifies the source on the same PVCs, and restores to a distinct database and HDFS path. It compares values, indexes and bytes and verifies denial of unauthenticated MongoDB reads. Only compact manifest and results belong in Git. Store actual backups in the agreed private destination.

The E03 drill creates a Job that publishes with P01 on real HDFS/MongoDB. Its first execution exits after one batch record is published. Kubernetes retries in a new Pod, and the script checks the old exit code, the restored key/value set, stale stream replays and duplicate count against an uninterrupted control and independent expected rows. In-cluster Spark is local mode within the worker Job. This drill covers a publisher process failure, and leaves broker-offset and physical-host recovery for the integrated workflow.

## 1. Monitored signals (`system_status` collection)
- `kafka_lag`: consumer lag per topic/partition (`null` -> `unavailable` if unmeasured).
- `replay_event_time_utc` vs `observed_at_utc`: detects stalled replay or ingestion delay.
- `error_count` and `status` (`healthy`, `degraded`, `unavailable`, `unknown`).

## 2. Backup & Restore Drill
1. Export serving collections (`traffic_windows`, `quality_windows`, `predictions`, `run_manifests`, `system_status`) via `mongodump` with SHA-256 manifest.
2. Restore into an isolated recovery database (`MONGODB_DATABASE=freewaypulse_restore`) and compare document counts and semantic hashes against the source manifest.

## 3. Checkpoint & Model Reload Recovery
1. Stop streaming query cleanly or simulate process restart; restart from `CHECKPOINT_ROOT/<query_id>/<policy_version>/`.
2. Re-run `python -m freewaypulse.experiments.system --config <e03.json>` to verify idempotent retry (`retry`), stale stream rejection (`stale`), and equal-revision conflict detection (`conflict`).

> **Pending target-host verification:** workload alerts, transport encryption, credential revocation, external backup placement, model reload and streaming checkpoint recovery depend on the full deployment (`P02`).
