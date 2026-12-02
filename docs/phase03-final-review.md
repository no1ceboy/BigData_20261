# Phase 03 final preparation review — 3 December 2026

## 1. Outcome and issues resolved

Preparation is ready for F01 review and controlled component implementation. This is a specification/fixture correction pass, not a production deployment or acquisition. Approved Lambda architecture, stack and owners are preserved. Son's reported 32 GB PC remains the primary deployment candidate; Linux cloud VMs remain fallback, subject to measured feasibility.

Resolved: missing final acquisition ownership; interval-start leakage; ambiguous forecast horizon; reuse of inspected November as supposedly untouched testing; incomplete GraphFrames alternatives; transport versus silver ownership; mutable forecasts under batch corrections; removed aggregates retaining stale values; and start-versus-final-evidence dependency confusion. Self-review also fixed zero-detector coverage, training labels unavailable at the next split, and clarified that current documentation moves can conflict with PR #4's old documentation paths.

## 2. Files affected

- Added `tasks/D03.md` and this handoff.
- Updated `data-contract.md`, `analytics-design.md`, `architecture.md`, `experiment-plan.md`, `project-scope.md`, `integration-acceptance.md`, `development.md`, `README.md` and `task-index.md`.
- Updated all existing task briefs to distinguish development from acceptance dependencies; added focused corrections to I01/S01/S02/S03/P01/A02/A03/A04/R05 and final-dataset gates to A03/E01/E02/E03. Existing task IDs/owners remain unchanged.
- Added `tests/fixtures/portal_v1/forecast_timeline.json`, updated its README and expected.json, adjusted the original fixture tests, and added `tests/test_phase03_timing.py` and `tests/test_phase03_documents.py`.
- Retained historical reports and implementations. The pre-existing untracked `docs/tasks.rar` is untouched; it may contain an older task snapshot and is not a publication source. Canonical briefs are Markdown under `docs/tasks/`.

## 3. Final acquisition plan

[D03](tasks/D03.md), Son: implement resumable chunk acquisition and mocked failure/retry/checksum tests; validate provider conditions, classification/membership and historical coverage through authorized bounded pilots; measure storage; obtain explicit bulk scope approval; then acquire and freeze approved June–November data. Manifest records actual rows, bytes, hashes, failures and quality/coverage, not an assumed 14.3M total. Permission to develop the downloader does not authorize downloading.

I-5 north/I-84 east failures permit an explicitly approved reduced-scope final dataset rather than blocking all implementation. Synthetic and existing November data remain available for development. Final A03/E01/E02/E03 claims require the accepted D03 version/scope and frozen split manifest.

## 4. Corrected forecasting timeline

Default assumed availability is interval end plus five minutes because historic publication timestamps are unknown. This is a simulation assumption, not an observed source guarantee.

| Measurement | Assumed availability | At issuance 08:10 UTC |
|---|---|---|
| [07:55,08:00) | 08:05 | Eligible if delivered by issuance |
| [08:00,08:05) | 08:10 | Exact current anchor, if delivered |
| [08:05,08:10) | 08:15 | Ineligible; it is not yet available |
| [08:25,08:30) | 08:35 | Prediction target, never a feature |

Target starts 15 minutes after issuance and ends 20 minutes after issuance. At issuance 08:15 the next target is [08:30,08:35). Missing data does not shift either target. Both baselines and models use these same times. Batch/stream share one availability-filtered feature builder and frozen snapshot. Kafka arrival, processing and actual emission clocks remain separate from measurement/replay clocks. An emitted-late live result has less effective lead and cannot be presented as a full 15-minute live forecast. Historical revisions/publication gaps remain disclosed limitations.

## 5. Final evaluation policy

November is inspected development data. [Analytics design](analytics-design.md#dataset-roles-and-final-evaluation-policy) specifies exact UTC boundaries, complete-target-interval and delayed-label purges, training-only preprocessing/statistics and validation-only selection.

Preferred final split is June–August training, September validation and October final evaluation **only if the exposure audit confirms October targets unexamined**. Prior November inspection is still disclosed as possible design influence. Otherwise choose a genuinely unexamined chronological period within approved scope where feasible, or use the explicitly disclosed June–September / October / November retrospective fallback. No extra download is authorized. Freeze dataset/version, exposure ledger, boundaries, features, model, metrics and command before final target release; no repeated final tuning. Recompute all baselines under corrected availability and horizon definitions.

## 6. GraphFrames plan

[A04](tasks/A04.md) remains lead-owned: A verified current PORTAL graph; B separately verified existing PeMS network; C labelled synthetic graph for mechanics. Each alternative specifies evidence, qualified vertices/directed edges, components/path outputs, correctness tests and limits in analytics-design.md. Never merge the road networks or treat milepost sorting as verified adjacency. If A/B fail, ask the professor the concise alternative question already specified there; C alone is not a real-world traffic finding.

## 7. Tasks and workload

**27 tasks:** lead 6; Son 6; Tuan Minh 5; Long 4; Thanh 6. D03 is the sole new ID. Son retains acquisition/quality and physical-PC responsibilities; Thanh retains Kubernetes/services/feasibility/fallback. Schedule Son's acquisition and host availability work explicitly; component owners retain their testing, performance measurements and report duties.

Development dependencies allow fixtures/interface work; acceptance dependencies require the component being consumed. A03 development inference can unlock I03 and the deployment demo before final dataset scores exist. D03 final evidence must not recursively block the small pipeline. The task index and briefs use the same milestone definitions.

## 8. Validation

Command (PowerShell, repository root):

```powershell
$env:PYTHONPATH = 'src'
$env:PYTHONDONTWRITEBYTECODE = '1'
python -m unittest discover -s tests -p 'test_phase03_*.py' -v
git diff --check
```

Recorded result: **11 lightweight checks passed** (4 original fixture consistency checks, 5 timing/split/revision checks, 2 document/task consistency checks). The final run is recorded in `reports/phase03/preparation-tests.txt`. Checks cover relative file links, 27 task IDs/owners/dependency milestones and acyclic graph, DST identity, exact issuance/target calculations, arrival eligibility, missing targets, full-interval and delayed-label boundary cases, future revision exclusion and hand-calculated fixture expectations. `git diff --check` passed. These are preparation checks; no production adapter, Spark model, Kafka/HDFS/MongoDB pipeline, PC capacity or cloud deployment was tested.

## 9. Decisions still requiring approval

F01 accepts the corrected contract/policies and reviewed integration/publication route. D03 requires confirmed provider conditions, storage budget and bulk scope approval; final split selection requires an exposure audit. Son/Thanh must measure PC feasibility. A04 may need professor disposition if no defensible real graph is available. These are assigned implementation gates, not another preparation phase. No merge, commit, push, bulk download, cloud provisioning, reset, branch deletion or irreversible host change occurred.

## 10. Proposed foundation publication commands

Not executed. Run only after lead approval and checking current refs/worktree. This publishes the local foundation on its own branch from the checked-out base; it does **not** merge PR #4. The earlier isolated-worktree merge recipe in development.md is a separate integration review. Do not run both as an assumed automatic sequence.

```powershell
Set-Location -LiteralPath 'C:\Users\Minh\Desktop\PROJECT\BigData_20261'
git status --short
git fetch origin
git log -1 --oneline
git diff --stat
# Verify current base is the approved foundation base; stop on unexpected upstream changes.
git switch -c feat/portal-foundation
git add -- .gitignore README.md AGENTS.md src/freewaypulse/streaming/schema.py
# Stage Markdown only, deliberately excluding docs/tasks.rar.
Get-ChildItem -LiteralPath .\docs -Recurse -Filter *.md | ForEach-Object { git add -- $_.FullName }
git add -u -- docs/analytics-checkpoint.md docs/kafka.md docs/platform-p1.md docs/spark-streaming.md
git add -- tests/test_phase03_fixtures.py tests/test_phase03_timing.py tests/test_phase03_documents.py tests/fixtures/portal_v1
git add -- reports/README.md reports/phase03
git diff --cached --name-status
git diff --cached --check
```

Before publication, review archived reports' evidence dependencies. Some Phase 00/00B evidence is source-derived and currently local/untracked; confirm redistribution conditions and inspect/redact the evidence before staging it. The following commands are conditional on that review, not permission to publish downloaded records:

```powershell
# Only after source-derived evidence is cleared for repository publication:
git add -- reports/phase00 reports/phase00b reports/phase01 scripts/phase00 scripts/phase00b
# Otherwise stop publication, curate/redact permitted evidence, and update affected links explicitly.
$env:PYTHONPATH = 'src'
$env:PYTHONDONTWRITEBYTECODE = '1'
python -m unittest discover -s tests -p 'test_phase03_*.py' -v
git diff --cached --check
git diff --cached --name-status
# After reviewing the exact staged contents and receiving publication approval:
git commit -m "docs: finalize PORTAL project foundation and task contracts"
git push -u origin feat/portal-foundation
# Open a reviewed PR; do not merge automatically.
```

Never stage raw `data/`, the separate PeMS download directory, credentials or checkpoints. Current documents reference retained local evidence; do not call a clean published checkout complete until its staged evidence/link set has been verified. PR #4 integration must reconcile README and relocated PeMS Kafka documentation, retain the new contract and rerun appropriate integration tests. Its old CI evidence does not validate the new PORTAL path.

## 11. Ready after F01

F03 read-only host inventory is independent. After F01, begin F02 environment research; D01 metadata/conditions; D03 downloader tooling with mocked input; I01 adapter; S01/P01 fixture-based schema/storage code; D02/A01/A02 quality/analytics/feature fixtures; A04 graph provenance investigation; I03 dashboard mocks; P02/P03 manifest/monitoring plans. Their acceptance gates still apply. S02/S03 follow the accepted S01 interface; A03 follows A02/F02. Start the small pipeline before wider acquisition and protect the final evaluation targets from routine exploratory work.

## Foundation publication update — 3 December 2026

The user authorized pushing the foundation. Source-derived Phase 00/00B artifacts remain local; their citations are explicitly labelled local evidence instead of links requiring unpublished files. Narratives, research scripts, current specifications, synthetic fixtures and lightweight test logs are included. The earlier conditional bulk staging recipe is superseded for this publication by a Markdown/script/test allowlist. No raw acquisition or task RAR is published; PR #4 remains separate. Clean staged-tree verification is recorded under reports/phase03.
