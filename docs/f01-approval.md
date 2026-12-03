# F01 approval record — candidate for project-lead review

> Publication update, 3 December 2026: the project lead explicitly requested “push code”, authorizing a commit and push of this combined branch and specification update. Pending/uncommitted statements below describe the earlier review snapshot. This does not claim new runtime verification or authorize merging into main.

> Update, 3 December 2026: the candidate now includes the [final specification update](specification-update-handoff.md). Earlier results below remain historical; renewed review must include current weather/ML v2 contracts and the new validation log. No approval, merge or publication is implied.

Status: **approval pending**. No merge commit, push or remote PR submission has been performed for this candidate. F01's publication/review milestone remains pending; this packet prepares it for the lead's approval.

## Combined base

Local branch: `feat/portal-integration` in the Desktop PROJECT repository. Parents being combined:

- Published foundation: `03dbe4724e8541f5a56dc581d159467eacf056c4`.
- PR #4 implementation/documentation head: `016b00c789d6320a07566a142ce2553d6bdf8f30`.

The working tree and index contain their combined result, with a resolved, deliberately uncommitted merge. HEAD still denotes the foundation parent; there is no combined commit SHA until the lead approves committing. The previous local F01 notes and task-status edits were preserved and updated. No raw data or existing research was removed.

README conflict: retained the current PORTAL overview, task/specification links and deployment direction; restored the PeMS one-command demo, Windows/Linux commands, output location, runbook and old CI evidence with its scope labelled. Git auto-merged the relocated Kafka reference; it was inspected as PeMS reference documentation. PR #4 source, wrappers, tests, Compose configuration and workflow are reused without PORTAL redesign. No remaining unmerged paths are permitted before handoff.

## Decisions proposed for approval

1. Accept this combined candidate as the next integration base after review; record its eventual commit SHA for task branches.
2. Accept the existing quality-v1 thresholds, coverage and forecasting availability policy as provisional, testable project rules, not verified traffic/source facts. Preserve the existing raw/usable-field distinction and exact issuance-relative target definition.
3. Accept portal-json-v1 exact-decimal canonicalization, explicit duplicate-key/Unicode rejection and full original-row hashing including source id. Keep raw response checksums separate. I01 creates and S01 independently verifies the same bytes/hash vectors.
4. Accept disjoint `issued` and `evaluation:<evaluation_run_id>` prediction keys and semantic retry comparison excluding execution timestamps. Issued predictions remain immutable and current dashboard queries exclude evaluation runs.
5. Accept atomic MongoDB dataset/layer revision allocation, immutable run binding, completion-gated conditional upserts, tombstones and generation-safe pending markers. P01 owns actual database concurrency/failure verification; abstract oracle tests are not proof of atomic database behavior.

The normative definitions are in [data contract](data-contract.md#f01-deterministic-identity-and-publication-protocol). The task index still has 27 tasks with unchanged owners; affected I01/S01/S02/P01/A03/I03 briefs point to these decisions. No extra service or architecture change was introduced.

## Acceptance evidence

| Criterion | Candidate result | Evidence |
|---|---|---|
| Combined implementation and specifications | Prepared | Both parent SHAs above; local combined index |
| README conflict and relevant information retained | Resolved | Root README; no unmerged files |
| Deterministic revision identity | Specified and oracle-tested | Hash/byte/rejection vectors; `test_f01_contract.py` |
| Prediction identity and retry rules | Specified and oracle-tested | Separate scopes, semantic equality and conflict rules |
| Concurrent publication precedence/allocation | Specified; runtime test assigned | Atomic operation sequence; reference interleaving/order tests; P01 race tests remain implementation work |
| Dependencies, fixtures and local checks | Results in test logs | [Local suites](../reports/F01/local-tests.txt), [PR #4 offline suites](../reports/F01/pr4-local-tests.txt) |
| Lead approval and reviewed publication | Pending | This record and proposed PR; no claim of independent review |

**Observed test result: 62 tests passed** — 35 stdlib tests (11 preparation, 6 F01 contract-oracle, 5 config, 8 platform, 5 traffic-state) and 27 PR #4 offline demo/verification tests. The latter used pytest in a temporary isolated target with existing host pyarrow; that temporary installation was removed. Initial documentation checks found three relocated-reference links; these were fixed and the checks passed on rerun.

No new Kafka/Spark end-to-end or Docker run is claimed. PR #4's older CI evidence at `3a3beab` remains historical and does not establish this combined candidate's full runtime readiness. Full streaming/broker tests require the component environment; local tests below cover preparation, configuration, pure analytics and PR #4 offline demo/verification behavior.

## Requested approval and subsequent actions

Lead review should approve or return the proposed base and contract decisions above. Approval would authorize the separately requested commit/push/PR publication steps; it is not recorded in advance. After approval, commit the resolved merge, record its SHA, push `feat/portal-integration`, and open the prepared PR against `main`. Do not merge the GitHub PR automatically. Coordinate PR #4 disposition because its commits are included here. Full environment acceptance, source permissions, bulk acquisition and final evaluation gates remain unchanged.

Proposed PR text: [F01 pull request](f01-proposed-pr.md). Until approval and publication, teammates must not assume this unpushed combined branch is available remotely.
