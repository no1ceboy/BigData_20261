# Proposed PR — not submitted

> Publication update, 3 December 2026: the project lead explicitly requested “push code”, authorizing a commit and push of this combined branch and specification update. Pending/uncommitted statements below describe the earlier review snapshot. This does not claim new runtime verification or authorize merging into main.

> Update, 3 December 2026: the candidate now includes the [final specification update](specification-update-handoff.md). Earlier results below remain historical; renewed review must include current weather/ML v2 contracts and the new validation log. No approval, merge or publication is implied.

Title: **Integrate the PeMS checkpoint with the PORTAL foundation and finalize shared contracts**

Base: `main`. Head: `feat/portal-integration` (currently local, uncommitted integration candidate).

The PeMS checkpoint implementation and PORTAL preparation were on separate branches, and their README changes conflicted. This change combines PR #4's replay/demo/verification work with the published PORTAL specifications and 27 task briefs, retaining both the new project overview and the earlier runnable checkpoint instructions.

It resolves the remaining shared-interface ambiguities: exact-decimal canonical revision hashing; separate identities for issued and retrospective predictions; and atomic revision allocation with immutable manifests, conditional publication and pending-correction handling. Synthetic specification tests and affected task briefs are updated. No new architecture or production PORTAL pipeline is implemented.

Validation: 62 local tests passed (35 stdlib preparation/contract/configuration/analytics checks and 27 PR #4 offline demo/verification tests); see `reports/F01/` and `docs/f01-approval.md` for actual outcomes and limitations. Full Kafka/Spark integration was not rerun; old CI is identified by its original source SHA. Database concurrency is specified and assigned to P01, not claimed as tested by a reference model.

Review the two parent SHAs, README/reference consolidation, contract byte vectors and task interface changes. This candidate contains PR #4's commits; coordinate that PR's disposition after review. Do not automatically merge. Raw PORTAL data, local source-derived research artifacts and credentials remain excluded from publication.
