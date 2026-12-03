# Phase 03 preparation handoff — 2 December 2026

> Historical record. Use the [documentation guide](../../README.md) for current specifications; later dated updates may supersede earlier findings.

## Deployment strategy update — 3 December 2026

The historical preparation results below remain unchanged. Current deployment direction is Son's shared PC (reported 32 GB RAM), Linux cloud VM fallback, lightweight laptop development and secure remote classroom demonstration. Hardware, storage, OS, network and workload feasibility are still unverified. The [deployment strategy](../../deployment-strategy.md) defines portability, six measured acceptance gates and backup/model/checkpoint migration requirements.

Added F03 for Son's physical-PC inventory, availability and access coordination; Thanh retains Kubernetes, storage/MongoDB, monitoring, initial feasibility and fallback instructions. Current task count is **26**: lead 6, Son 5, Tuan Minh 5, Long 4, Thanh 6. F02 PC testing depends on F03; P02 can begin initial feasibility after the small slice but final remote-dashboard acceptance also requires I03. All tasks remain Not started.

Updated architecture, scope, agent ownership rules, workflow, integration acceptance, experiment plan, task index and affected tasks F02/P01/P02/P03/A03/I03/E03/R03/R04. New deployment-strategy.md and tasks/F03.md contain the detailed change. This update changes documentation only; no host, infrastructure, production code, raw data or tracker was modified. No cloud was provisioned, no irreversible system action taken and no merge/commit/push performed. The earlier requirement to choose a primary environment is superseded by this candidate choice; final acceptance still requires measurements.

Documentation validation for this update: relative links checked across 35 documents; all 26 task files appear in the index; ownership totals agree; dependency graph contains no missing task or cycle; `git diff --check` passed. No runtime tests were run because this update changes preparation documents only. R03 now depends on P02 for the deployed classroom rehearsal.

## Outcome and boundaries

Prepared the repository for task-based development under the approved PORTAL/Lambda direction. This phase defines interfaces and acceptance criteria; it does not implement the production migration. Current main remains `a5db12c`. No commits, pushes, merges, branch deletions, raw-data changes, tracker edits, package installations, container launches or cloud provisioning were performed.

Files added: root `AGENTS.md`; `docs/project-scope.md`, `architecture.md`, `data-contract.md`, `analytics-design.md`, `experiment-plan.md`, `development.md`, `integration-acceptance.md`, `task-index.md`, this report; 25 task specifications under `docs/tasks/`; four synthetic fixture files under `tests/fixtures/portal_v1/`; `tests/test_phase03_fixtures.py`. Modified: `.gitignore` only among previously tracked files. Existing Phase 00/01 reports were referenced, not rewritten.

## Base review

Refreshed origin refs and inspected history, branch diff and integration implementation, alongside existing audits/source dictionaries. Live GitHub PR #4 read returned open, merged=false, mergeable=true; head `016b00c789d6320a07566a142ce2553d6bdf8f30`, base `a5db12ceaabdac9849bc632b8ec19db1b5b90c74`. Main is an ancestor of the branch. Reusable producer/configuration, finite orchestration and verifier changes are described in development.md. CI proof remains the finite PeMS run at `3a3beab`, previously documented in Phase 01; no PORTAL runtime is claimed. Branch changes do not collide by pathname with pre-existing untracked Phase 00/01 work. Future upstream changes require a new conflict check.

Recommendation: review/adopt PR #4 as integration base, then publish this preparation through review. Exact proposed isolated-worktree commands and their pending-merge consequence are in [development workflow](../../development.md). No Git operation requiring approval has been performed beyond read-only inspection and refreshing remote-tracking refs.

## Design and pending decisions

Chosen preparation design: detector-level UTC identity with source-qualified station membership; immutable raw observations and explicit conflict resolution; field-level usable values; provisional stream outputs superseded by published batch revisions; exact t+15-minute labels; shared ML preprocessing and deterministic serving keys. All are specified in linked documents so task owners need not invent their own contracts.

Lead review is still needed before implementation for the integration base/publication, provisional quality/congestion thresholds and conflict/publication policy. Stack selection is already approved; F02 verifies precise dependency versions, not whether to replace the approved stack. Shared deployment location/resources require measured consumption and approval before paid provisioning. Bulk scope remains gated by source conditions and acquisition validation. GraphFrames stays assigned, with current physical topology claims blocked unless verified edges become available; any rubric exception requires explicit professor disposition.

## Task load and critical path

25 tasks: Project Lead 6; Le Anh Son 4; Nguyen Tuan Minh 5; Hoang Nguyen Long 4; Nguyen Tat Thanh 6. Counts are not time estimates. Thanh's infrastructure and the lead's model/evaluation work are heavier; Long owns small-slice integration, Tuan Minh shared transforms, and Son quality experiments to keep testing/report work distributed.

Order: F01 reviewed base/contracts → F02/D01/I01 in parallel → S01/P01 → I02 small slice → batch/stream/quality work → analytics/features/models/dashboard → deployment and controlled experiments → evidence-based report/presentation. Graph investigation can run independently once metadata and runtime are ready; expensive training is scheduled separately from streaming. See [task index](../../task-index.md) for exact dependencies and initial statuses.

## Checks actually performed

- Four stdlib synthetic-fixture consistency tests passed: duplicate/conflict counts; DST and exact forecast horizon; hand-calculated means and bounded missing grid; namespace separation and synthetic provenance. Command: `python -m unittest discover -s tests -p test_phase03_fixtures.py -v`, with PYTHONPATH=src and PYTHONDONTWRITEBYTECODE=1.
- Checked relative Markdown links in 34 initial preparation/task documents: none broken. Counted 25 task files and verified ownership totals. This is document consistency, not pipeline correctness.
- `git diff --check` passed for tracked changes. `git check-ignore` confirmed raw dataset, local environment and secrets examples excluded, while synthetic fixtures and Phase 00 docs remain eligible for deliberate staging.
- Original local PORTAL directory remains present; no deletion or raw-file write was used. New JSON fixtures are synthetic and manually checked; no downloaded data was copied into tests.
- Official Spark and GraphFrames compatibility guidance was consulted and linked in architecture.md. No new dependency was pinned or claimed runtime-compatible without a future smoke test.

Remaining implementation blockers: reviewed/published integration base; dependency smoke tests on shared hardware; approved contract policies; metadata eligibility beyond the sampled corridor; unresolved volume semantics and graph topology. The latter two do not block speed/quality/persistent-congestion work. The 25 tasks remain Not started; preparation stops here.
