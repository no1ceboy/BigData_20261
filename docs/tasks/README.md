# Implementation task briefs

The [task index](../task-index.md) is the source of truth for owners, dependencies, acceptance and status. Each ID links to one self-contained brief in this directory.

| Prefix | Work area |
|---|---|
| F | Foundation, shared contracts and environment readiness |
| D | Data acquisition, metadata and quality |
| I | Ingestion, integration and dashboard |
| S | Spark batch and streaming |
| A | Traffic analytics and machine learning |
| P | Storage, deployment and operations |
| E | Experimental evaluation |
| R | Report contributions and presentation |

Before implementing, read [AGENTS.md](../../AGENTS.md) and the [development workflow](../development.md). A brief's existence does not mean the task is completed. Every owner supplies working code, tests, measured evidence and their report contribution.

Common evidence requirements: record command, commit, input/configuration hashes, environment, seed where applicable, actual results, output references and limitations. Store compact results under `reports/<task-id>/`; never fabricate a passing run. Shared interfaces and dependencies require coordinated review.

Each of the 27 briefs uses 13 numbered sections, from objective/owner/dependencies to inputs, procedure/rules, outputs, execution, tests, acceptance, evidence, handoff and failure handling. Read the [shared implementation interfaces](../implementation-handoff.md) for exact schemas/paths/configuration and proposed commands. Shared [ML](../ml-feature-contract.md), [weather](../weather-contract.md) and [data](../data-contract.md) contracts own semantics; task briefs do not redefine them.
