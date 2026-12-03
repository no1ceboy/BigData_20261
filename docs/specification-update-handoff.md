# Final specification update handoff — 3 December 2026

> Publication update, 3 December 2026: the project lead explicitly requested “push code”, authorizing a commit and push of this combined branch and specification update. Pending/uncommitted statements below describe the earlier review snapshot. This does not claim new runtime verification or authorize merging into main.

## Why this update

The prepared pipeline needs clear implementation boundaries and evidence beyond a working replay. This update makes the required Spark techniques testable, defines two useful prediction objectives and introduces historical weather without pretending source availability or coverage is already proven. It changes specifications and lightweight tests, not the production system.

## Decisions and changes

- All 27 task IDs and owners are preserved. Every brief now has 13 sections with inputs, processing rules, outputs, execution/configuration, expected tests, evidence and downstream handoff. [Implementation interfaces](implementation-handoff.md) define exact artifact paths and proposed commands. These commands are implementation deliverables, not current capabilities.
- [ML feature contract](ml-feature-contract.md): exact 15-minute speed target, separate next-15-minute onset label, explicit missing-target exclusions, exact-grid lags/windows, quality/history/weather features and one as-of batch/stream builder. Expanding training history prevents self/future-label leakage. Spark MLlib regressors/classifiers use bounded grids; traffic-only models remain available.
- [Weather contract](weather-contract.md): IEM fields/units, metadata/mapping, raw CSV preservation with canonical JSONL/Parquet, assumed publication delay, causal joins and missing/stale fallback. Son owns early feasibility before final features are frozen. Source API CSV is not misrepresented as native JSON.
- [Data contract](data-contract.md): F01 raw hashing, immutable issued/evaluation identity and concurrency-safe publication rules retained. Prediction schema v2 adds objective-aware speed/onset payloads and semantic hashing. Shared feature-snapshot lineage includes weather versions and contributing revisions.
- [Experiment plan](experiment-plan.md): speed/onset baselines, paired weather/quality comparisons, controlled gaps, feature parity/scale, Spark physical-plan comparisons, output modes/state limits, failure/reconciliation and measured deployment feasibility.
- [Requirement coverage](requirements-coverage.md): each professor requirement has a use case, owner/task, independent correctness check and evidence. All eleven lesson categories remain assigned. GraphFrames and bucketing cannot silently be declared optional or complete.
- Architecture, scope, task index, documentation navigation and AGENTS.md now reference these shared definitions. Son's PC remains the primary candidate; cloud is fallback, and measured resource/remote-access/recovery gates remain mandatory.

## Weather evidence and practical limit

Four bounded HTTP requests succeeded: one OR_ASOS station metadata response and three six-hour historical samples for PDX/TTD/HIO on June 15, September 15 and November 24, 2026. They returned 14/18/18 observation rows, 50 total. June HIO had only two records. [Machine-readable evidence](../reports/specification-update/weather-probes.json) records URLs, timestamps, hashes, bytes and missingness.

This is CONDITIONAL GO for weather implementation and expanded bounded feasibility, not proof of complete June–November coverage or a bulk acquisition authorization. Stop investigation in this update after these probes. Son's next pilot uses the documented station/date/coverage gates; an unsuccessful gate produces an explicit reduced-field/station or traffic-only decision. No repeated source search is required indefinitely.

## Dependencies and checklist amendments

No external team checklist was edited. Apply these changes when the lead approves the specifications:

| Existing task(s) | Checklist amendment |
|---|---|
| D01 | Add early weather metadata/mapping/coverage/availability decision and source access evidence |
| D03 | Add weather chunk/resume manifest, actual coverage and weather-inclusion decision to final dataset freeze; keep approval/storage gate |
| A02 | Add D01 acceptance milestone; implement both labels, exact feature dictionary, training-history cutoff and weather freeze |
| A03 | Add Logistic/GBT onset classification, traffic/weather comparisons, quality/missingness ablations, v2 prediction identity and shared-feature parity |
| S02/S03 | Add shared weather as-of transform, meaningful advanced Spark operations, bounded feature/state evidence and separate output-mode tests |
| P01/I03 | Add objective-specific prediction validation/display, probability/warning semantics and weather fallback context |
| E02 | Add feature-preparation scaling, actual query-plan verification and explicit bucketing/state limitations |
| R01–R05 | Use current coverage matrix, both objectives, weather/source limitations and all eleven evidenced lessons |

F01 is approved by the lead on the published integration branch; its pull request review remains separate. D01→A02 is an early component gate; D03 remains the final-data gate. Fixture development and the existing November development dataset can proceed without waiting for broader acquisition. A documented weather exclusion permits the traffic-only feature freeze.

## Validation and limits

**46 tests passed**: 35 existing lightweight checks plus 11 new specification tests. Both staged and unstaged `git diff --check` passed; no unmerged paths remain. The dependency/ownership check confirms 27 unchanged task owners and an acyclic dependency graph. Results are recorded in [validation log](../reports/specification-update/validation.txt). Tests are specification/fixture oracles and documentation consistency checks. They do not establish production Spark parity, MongoDB concurrency safety, deployed capacity, model skill or full weather coverage. Earlier F01/PR4 runtime evidence remains preserved and is not re-labelled as execution of the new PORTAL design.

Remaining uncertainties: historical weather completeness/field availability and geography across all proposed corridors; unknown actual publication times/source revisions; PORTAL volume units; current verified topology; untouched final-period exposure; final approved data/storage budget; dependency compatibility and actual shared-PC CPU/disk/network/runtime consumption. Each has an owner/gate or explicit fallback in the task briefs. No technology is added simply to inflate complexity.

## Repository and next action

Work remains on `feat/portal-integration`, preserving the resolved but uncommitted F01 merge candidate. No production implementation, model training, bulk acquisition, cloud provisioning, commit, push or merge was performed by this update. Existing staged PR4/F01 work remains staged; the specification update is additional local work. Review the updated contracts and handoff, then assign implementation against the accepted specification versions. Specification preparation stops here.
