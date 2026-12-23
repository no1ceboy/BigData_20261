# R04 — Deployment, Storage, and Operations Report

This is the 23 December integration snapshot. See [current R04 operations evidence](operations.md) for the later deployment layout, synthetic recovery drills and outstanding acceptance gates.

## 1. Storage, Publication & Reconciliation (`P01`, `E03`)
- Raw JSON, silver/gold Parquet, and model artifacts follow `/freewaypulse/v1/<dataset_id>/` (`src/freewaypulse/storage/`).
- Concurrent publication uses atomic revision counters and `(layer_rank, revision)` precedence (`batch=1 > stream=0`).
- **Measured `E03` Reconciliation Evidence (`reports/E03/results.json`):** **5/5 checks passed** — `stream_insert=inserted`, `batch_supersedes=replaced`, `stale_stream_rejected=stale`, `restart_retry=retry`, `equal_revision_conflict=conflict` (`final_mean_speed_mph=48.0`).
- **Measured `E01` Quality Injection Evidence (`reports/E01/results.json`):** `flag_precision=1.0`, `flag_recall=1.0` (seed 2026).

## 2. Portable Kubernetes Deployment (`P02`) & Operations (`P03`)
- Complete Kustomize stack in `deployment/overlays/dev/` (`configmap-secret.yaml`, `kafka.yaml`, `mongodb.yaml`, `dashboard-deployment.yaml` with `imagePullPolicy: IfNotPresent`) and `deployment/overlays/shared-pc/`.
- **Measured `P02` Kubernetes Apply (`reports/P02/k8s-status.txt`):** Namespace `freewaypulse-dev` verified with all 3 Deployments & Pods **`1/1 Running`** (`freewaypulse-kafka:9092`, `freewaypulse-mongo:27017`, `freewaypulse-dashboard:8501` serving `demo_dashboard.html` via `python -m http.server`).
- Recovery and monitoring procedures are documented in `docs/operations/monitoring-recovery-runbook.md`.
