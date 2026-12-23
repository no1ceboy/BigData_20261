# FreewayPulse

Freeway traffic monitoring, sensor-data quality analysis, persistent congestion detection, and speed forecasting 15 minutes ahead.

The project is moving from a PeMS checkpoint implementation to PORTAL data and a Lambda architecture. **The PORTAL system is specified, not yet implemented end to end.** Existing PeMS code and its checkpoint evidence remain available as a reference.

## Start here

| You need to… | Read |
|---|---|
| Understand the project and final deliverables | [Project scope](docs/project-scope.md) |
| Find your assigned work | [Task index](docs/task-index.md) |
| Implement a task with Codex | [Agent instructions](AGENTS.md) → [development workflow](docs/development.md) → assigned task |
| Understand component interfaces | [Architecture](docs/architecture.md) and [data contract](docs/data-contract.md) |
| Prepare the shared PC and classroom demo | [Deployment strategy](docs/deployment-strategy.md) |
| Find any specification or earlier investigation | [Documentation guide](docs/README.md) |

## Data and deployment

Development data: PORTAL, I-205 north, November 2026; 569,940 detector-time records across 72 observed detectors and 23 associated station IDs. These are detector measurements, not automatically station aggregates. Preserve source values and provenance; unresolved volume units and road connectivity limit the analyses we can claim.

Target stack: Python, Kafka, PySpark, HDFS/Parquet, MongoDB, Spark MLlib, GraphFrames and Streamlit. Primary deployment candidate: Sơn's shared PC with reported 32 GB RAM. Hardware, networking and workload feasibility still need verification. Linux cloud VMs are the fallback; individual laptops use lightweight component configurations. Classroom presentation uses secure remote access.

## Repository map

```text
src/freewaypulse/    Existing application code
tests/              Unit tests and small synthetic fixtures
docs/               Current specifications, workflow and task index
  tasks/            One implementation brief per task ID
  reference/        Existing PeMS component documentation
  archive/          Dated dataset investigations, audits and handoffs
reports/            Reproducible evidence and compact results
scripts/            Runtime wrappers and retained research scripts
data/               Local datasets; excluded from new Git staging
```

Start development with the [lightweight test commands](docs/development.md#one-workflow). No full Docker stack is required to read the specifications or work on isolated components. Existing PeMS setup instructions are in the [reference guide](docs/reference/README.md).

Raw data, credentials, checkpoints and large generated outputs stay out of new commits. Keep useful research evidence, and stage files deliberately. Deployment and experiment claims must be supported by recorded results.

## Existing PeMS integrated checkpoint

PR #4's finite replay implementation is included in this local integration candidate. From the repository root, with Python 3.11 and Docker Compose using Linux containers:

```powershell
.\scripts\demo.cmd run --run-id checkpoint-01
```

Linux/macOS: `bash scripts/demo.sh run --run-id checkpoint-01`. The default selects 100 stations over seven days, writes outputs under `data/runs/checkpoint-01/`, verifies events/metrics/labels and restarts the checkpoint. Use a new run ID for a new demo. Host orchestration uses the standard library; producer and Spark dependencies run in the worker image. See the [checkpoint runbook](docs/checkpoint-runbook.md) and [recorded evidence](reports/checkpoint/README.md).

The earlier [CI run](https://github.com/no1ceboy/BigData_20261/actions/runs/40213958909) at commit `3a3beab` recorded 201,600 events, 268,800 summary rows and 66 passing tests. That evidence predates this combined candidate; it is not a new PORTAL or combined-branch runtime verification. The PORTAL specifications and 27 task briefs remain the implementation target; A3/final acceptance is separate.
