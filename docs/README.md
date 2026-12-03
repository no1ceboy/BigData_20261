# Documentation guide

Use the current specifications below for implementation. Earlier investigations explain decisions and limitations; they do not override the approved project direction.

## Current specifications

| Document | What it answers |
|---|---|
| [Project scope](project-scope.md) | Why the project exists, what must be delivered, and what is optional |
| [Architecture](architecture.md) | How components interact and who owns them |
| [Data contract](data-contract.md) | Exact records, identifiers, schemas and serving interfaces |
| [Weather contract](weather-contract.md) | Source, fields, timing, feasibility and fallback |
| [ML feature contract](ml-feature-contract.md) | Exact features, speed/onset labels, models and evaluation |
| [Implementation handoff](implementation-handoff.md) | Artifact paths, configuration and planned commands |
| [Requirements coverage](requirements-coverage.md) | Each professor item, owner, correctness check and evidence |
| [Analytics design](analytics-design.md) | Quality rules, congestion methods and 15-minute forecasting |
| [Deployment strategy](deployment-strategy.md) | Shared-PC acceptance, cloud portability and recovery |
| [Experiment plan](experiment-plan.md) | How to prove correctness, measure improvements and cover the rubric |
| [Integration acceptance](integration-acceptance.md) | Expected behavior of the first small end-to-end pipeline |

Read the [latest specification handoff](specification-update-handoff.md) and the earlier [final preparation review](phase03-final-review.md) for resolved corrections, evidence and the publication/implementation handoff.

## Working on the project

1. Find your task in the [task index](task-index.md).
2. Read its brief in [tasks](tasks/README.md), then the specifications it references.
3. Follow the [development workflow](development.md) and root [agent instructions](../AGENTS.md).
4. Record actual test/experiment evidence under [reports](../reports/README.md).

Task status describes implementation progress, not document readiness. The preparation briefs are ready; implementation tasks remain Not started until work is assigned and evidenced.

## Earlier work

- [PeMS reference](reference/README.md): preserved component/setup instructions for the existing checkpoint implementation.
- [Investigation archive](archive/README.md): Phase 00 dataset research, Phase 01 audit and Phase 03 preparation handoff. Read dated updates in order; early findings may be superseded.

Keep current specifications here, task briefs under `tasks/`, historical narratives under `archive/`, and measured outputs under `reports/`. Update an existing specification when a decision changes instead of adding another competing overview. Do not move or delete raw data as documentation cleanup.
