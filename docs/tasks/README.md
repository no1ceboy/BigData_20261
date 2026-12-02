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
