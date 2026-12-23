# P03 — Monitoring, Backup, and Recovery Runbook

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

> **Pending live verification:** Full cluster alert thresholds, TLS/auth penetration checks, and multi-pod restart drills require deployment on the target host (`P02`).
