# Development and integration workflow

## Start from a reviewed base

The `feat/portal-integration` branch combines published foundation `03dbe4724e8541f5a56dc581d159467eacf056c4` with PR #4 head `016b00c789d6320a07566a142ce2553d6bdf8f30`. See [F01 approval record](f01-approval.md) for resolved conflicts, contract rules and actual checks. The lead authorized committing and pushing the combined branch on 3 December 2026. This publication completes the prepared local merge; merging into main remains a separate step. Do not use the previous foundation SHA as though it contained PR #4.

After fetching the published branch, record `git rev-parse origin/feat/portal-integration` and use that exact commit as the shared task-branch base. Members create `feat/<task-id>-<short-title>` from that exact published commit. The PeMS checkpoint remains a reference; passing its tests does not establish PORTAL compatibility. No paid services, raw acquisition or team tracker changes are authorized by this review.

## One workflow

Read assigned task and linked specs; create task branch from approved base; implement within scope; run tests/acceptance; review generated code and diff; record evidence; submit PR for review only when authorized; merge only after approval. A task is complete when acceptance behavior and required evidence pass, not when code exists. Update task status with evidence during future implementation, not during preparation.

Stdlib checks from repo root (PowerShell, no service or installation needed):

```powershell
$env:PYTHONPATH = 'src'
$env:PYTHONDONTWRITEBYTECODE = '1'
python -m unittest discover -s tests -p test_config.py -v
python -m unittest discover -s tests -p test_platform.py -v
python -m unittest discover -s tests -p test_traffic_state.py -v
python -m unittest discover -s tests -p 'test_phase03_*.py' -v
```

Shell equivalents: `PYTHONPATH=src PYTHONDONTWRITEBYTECODE=1 python -m unittest discover -s tests -p 'test_phase03_*.py' -v`. Spark/component tests require F02's verified environment. CI uses bounded synthetic input and separate integration service jobs. Preserve existing finite PeMS demo commands on its branch; do not launch them automatically on low-space laptops.

Record command, commit, input/metadata hashes, config, dependency versions, hardware, seed, output hashes and limitations in `reports/<task-id>/`. Keep compact summaries/logs; large outputs belong in ignored storage. Never publish raw PORTAL data without confirmed redistribution permission, credentials, `.env` files or checkpoint contents. Review `git diff` and staged file list; no `git add .`.

## Reusable task prompt

> Implement task <TASK-ID> from docs/tasks/<TASK-ID>.md. Read AGENTS.md and referenced specifications first. Use the approved integration base and stay within the task's ownership. Preserve raw data and the PeMS reference. Do not redesign interfaces, add unapproved dependencies, merge or push. Run the specified tests; record actual evidence and limitations. Stop and explain unresolved contract decisions. Report changed files, acceptance results and remaining issues.

Workload: Son owns the physical shared PC, availability/hardware/network verification (F03), source and quality evidence; lead owns semantics/ML; Tuan Minh owns Spark; Long owns ingestion/dashboard; Thanh owns infrastructure. Thanh's integration and lead's evaluation are coordination bottlenecks: every member must deliver tests and report evidence with their own code. Long assists serving integration; Tuan Minh supplies feature transforms; Son supplies quality experiments. See task index for dependencies and parallel work.

## Environments and shared-PC workflow

Read [deployment strategy](deployment-strategy.md). F03 inventories Son's PC and availability; F02 verifies component environments; P02 runs initial feasibility after the small slice and completes the representative-workload and remote-dashboard gates. Use the same application/images across laptops, PC and Linux cloud fallback with externalized settings and separate resource overlays. Do not install the whole stack on individual laptops. Coordinate training and streaming slots with Son/Thanh. R03 rehearses classroom remote access. Backup/model export/checkpoint compatibility and cloud fallback runbooks are required; no paid provisioning or irreversible changes without approval.
