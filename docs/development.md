# Development and integration workflow

## Start from a reviewed base

On 2 December 2026 main and origin/main are `a5db12c`; PR #4 is open, mergeable, head `016b00c`. Main is an ancestor of the integration head. There are no tracked local edits predating preparation, but substantial untracked Phase 00/01 research and raw data must remain intact. The branch adds 25 changed paths including producer configuration, finite streaming, verifier, tests and runbook. Its changed paths do not overlap the pre-existing local Phase 00/01 paths. `.gitignore` changes here hide raw files from staging; they do not delete them or untrack previously tracked files.

Recommended base: review PR #4 and adopt its tested integration work, preserving the PeMS demo as a reference. Reuse station selection/configuration, delivery reporting, finite orchestration and verifier structure. Adapt its clean-data assumptions, PeMS schema, complete-mode overwrite snapshots and station-centric identities; do not reuse them as PORTAL correctness or exactly-once proof. CI evidence is at `3a3beab`, not automatically every future commit. See Phase 01 for tests and limitations.

The local worktree now also contains documentation moves and final corrections. Combining it with PR #4 may require resolving README and old docs/kafka.md changes into docs/reference/kafka.md; earlier non-overlap findings applied to Phase 00/01 research only. Use the publication sequence in [final review](phase03-final-review.md) for the foundation. The isolated merge below is a separate integration-review option, not a way to copy the local preparation automatically.

No merge/checkout/commit/push was performed in preparation. The following are proposed commands for lead approval, not commands to run now. A worktree avoids moving the current research tree:

```powershell
git fetch origin
git worktree add -b feat/portal-foundation ../FreewayPulse-integration origin/main
git -C ../FreewayPulse-integration merge --no-ff --no-commit origin/thanh_p2_p3
# Inspect diff, tests and conflicts. Stop before committing; --no-commit leaves a pending merge.
git -C ../FreewayPulse-integration diff --cached --stat
# If the review is rejected, git -C ../FreewayPulse-integration merge --abort
```

Lead must choose this local reviewed merge OR GitHub PR merge, not both. A merge commit/push remains a separate approved action. After approved base and publication of preparation files, each member uses `git switch -c feat/<task-id>-<short-title> <approved-base-commit>`. Branch names must be professional; no automatic branch creation in this phase. Recheck upstream refs and collisions before executing proposed commands. Preparation files are currently local and must be deliberately reviewed/staged/published before teammates can use them.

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
