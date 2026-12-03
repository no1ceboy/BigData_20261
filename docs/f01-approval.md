# F01 approval record

Status: **approved by the project lead for the integration branch**. The lead requested completion of F01 after publication. The approved implementation/specification base is merge commit `2ba5ccc8d5bf1ad478f1fb54f78e3229fcaf1fab` on `feat/portal-integration`; the subsequent documentation commit records this decision. The branch is submitted for review against `main`; this approval does not itself merge that pull request.

The base combines PORTAL foundation `03dbe4724e8541f5a56dc581d159467eacf056c4` and PR #4 head `016b00c789d6320a07566a142ce2553d6bdf8f30`. The README retains both project guidance and the PeMS demo. Shared identity, source-revision hashing, issued/evaluation prediction identity and concurrent publication precedence are specified in [data contract](data-contract.md); forecast, onset and weather extensions are in the [final handoff](specification-update-handoff.md).

| Acceptance criterion | Evidence |
|---|---|
| Combined base and README conflict | Two-parent commit above; resolved README and published branch |
| Identity and precedence defined | [Data contract](data-contract.md), F01 identity vectors and `tests/test_f01_contract.py` |
| Task owners and dependencies consistent | 27 briefs, dependency/documentation checks in [validation](../reports/specification-update/validation.txt) |
| Tests attached | 46 lightweight checks passed for the updated specifications; earlier 27 PR #4 offline checks are recorded separately in [F01 evidence](../reports/F01/pr4-local-tests.txt) |
| Lead decision and handoff | Lead requested F01 completion; published integration branch and this record |

F01 covers preparation and agreement on the contracts. Production MongoDB concurrency, batch/stream parity, integrated services and deployment are later implementation tasks, not verified outcomes here. The branch contains PR #4's work; reviewers should coordinate its disposition without duplicating the changes. No bulk data or credentials were published.
