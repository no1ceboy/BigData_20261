# FreewayPulse agent instructions

Start at `docs/README.md`. Read `docs/development.md`, your task in `docs/tasks/`, and its referenced specifications before editing. `docs/project-scope.md` defines the approved direction; Phase 00/01 reports are evidence, not proof that the new system exists.

- Implement only the assigned task. Respect ownership in `docs/architecture.md`; coordinate changes to shared files.
- Do not change the contract in `docs/data-contract.md` without project-lead approval. Record assumptions and decisions explicitly.
- Reuse existing code where compatible; preserve the PeMS reference and all raw data/provenance. Never manufacture measurements or experiment results.
- Do not silently add dependencies/services, provision resources, run bulk acquisition, or change team trackers.
- Use small synthetic fixtures for local development. Run relevant tests and record actual commands, results, configuration and limitations.
- Keep temporary scripts/artifacts out of the final diff; retain useful reproducible evidence. Never delete another member's work.
- Do not automatically commit, push or merge. Review the diff and report files changed, tests, evidence and remaining issues.
- Explain work in order: problem and motivation, chosen method, then measured evidence. Use clear language and define formulas and notation.

Completion requires working behavior and acceptance evidence, not just code or a checked box. Preparation documents describe the target design; implementation tasks start only when assigned.

Deployment ownership: Son manages the shared PC and availability; Thanh owns Kubernetes/services/monitoring and feasibility. Follow `docs/deployment-strategy.md`: one codebase, externalized configuration, reproducible images/manifests, lightweight laptop development and secure remote classroom access. Reported 32 GB RAM is not deployment acceptance. Do not provision paid cloud resources or make irreversible system changes without approval.

Specification update: read `docs/implementation-handoff.md`, `docs/weather-contract.md`, `docs/ml-feature-contract.md` and `docs/requirements-coverage.md` when relevant. Shared contracts own semantics; task briefs own implementation and evidence. Planned command interfaces are not implemented commands. Preserve all 27 task IDs/owners and F01 hashing, prediction identity and concurrent publication rules. Use Spark MLlib, not extra ML frameworks. Son's D01 weather decision precedes A02 final feature freeze; missing/stale weather must preserve traffic-only operation. Demonstrate correctness before performance; neither an oracle nor a document test establishes production correctness. Keep eleven lessons and report unknowns honestly. Do not train models, bulk-acquire, provision, commit, push or merge as part of specification preparation.
