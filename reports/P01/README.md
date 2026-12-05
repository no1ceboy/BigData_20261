# P01 storage implementation and acceptance

Owner: Nguyễn Tất Thanh. Scope: F01 storage/publication protocol, built on
the verified F02 environment. **Implementation and local acceptance passed.**
See the [runbook and API](../../docs/storage-p01.md).

**Fresh-checkout CI passed:** [GitHub Actions run47543878411](https://github.com/no1ceboy/BigData_20261/actions/runs/47543878411)
verified implementation commit `e650d03ed66790bdaac5ac19ef267b0342f3dfed` on Ubuntu:
8 identity tests,12 real storage groups, public CLI replay and1 persistent-volume
recreation test all passed. [ci.json](ci.json) records exact source/image identities
and downloaded artifact report hashes. Later evidence-only commits do not change
the implementation that this run tested.

Final local run: `p01-local-20261205-e`, source base `4443ff5bb3b3bff56720998c17de9af7d232f960` plus
the exact working source hashes recorded in [manifest.json](manifest.json).
These are actual Linux-container HDFS/MongoDB checks, not oracle-only evidence.

| Check | Expected and actual outcome |
| --- | --- |
| Local regression/identity/config/specification checks | 59 passed, 0 failed |
| Real storage acceptance | 12 test groups passed, 0 errors/failures |
| Atomic counters | Four processes allocate32 distinct revisions |
| Same-run binding | Concurrent retries share one binding; conflicting plans produce4 conflicts, one winning plan |
| Aggregate insertion | 24 concurrent attempts:1 accepted,23 retries, one selected document |
| Prediction insertion | Eight concurrent publishers select exactly3 disjoint prediction IDs |
| Precedence and generations | Batch wins against higher-numbered stream revisions; obsolete generations cannot publish as current |
| Pending markers | Newer correction survives a racing older batch; covered older markers do not resurrect |
| Crash/replay | Incomplete runs blocked; crashes after Parquet/before completion and during partial sink writes recover with stable keys |
| Removed keys and queries | Tombstone stays UNKNOWN; bounded/paginated UTC queries separate issued/evaluation scopes |
| Hash and schema checks | All F01 vectors pass; mixed objectives, corrupt files and modified verified records rejected |
| Public CLI | Fresh worker replays completed output and reports retry |
| Persistence | Recreated HDFS/Mongo containers on the same volumes; fresh worker verifies hashes, values and idempotent retry |

Measured expected/actual assertions, image identities, resource samples and original
report checksums are in [results.json](results.json). Test output is in
[lightweight-tests.txt](lightweight-tests.txt). Source/config hashes identify what
actually ran before committing; they do not pretend the new commit existed then.

Development attempts are retained locally: first startup exposed new-volume
permissions and was corrected with scoped initialization followed by nonroot
HDFS execution; subsequent runs exercised the protocol before final hardening.
Original full logs live in ignored `reports/P01/runs/`. CI runs the same acceptance
on push/PR and uploads the full evidence artifact; consult its actual conclusion.

No shared-PC/Kubernetes/final-data acceptance is claimed; downstream/lead review
remains a handoff step. Limits are explicit: bounded gold runs, per-document
consistency, separate audit counters, one-host volumes and inventory rather than
off-host backup. No raw source acquisition, model training or physical HA result
is implied. The external Excel checklist has not been changed.
