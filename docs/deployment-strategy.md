# Deployment strategy — updated 3 December 2026

## Purpose and environment choice

The team now has access to a shared PC managed by Le Anh Son, with reported 32 GB RAM. This makes it the primary deployment candidate and avoids requiring every laptop to run the complete system. RAM alone does not establish feasibility: CPU, usable memory, OS, free disk, network, availability and workload consumption remain unverified. No deployment or capacity test has been performed by this documentation update.

| Environment | Role | Acceptance boundary |
|---|---|---|
| Ordinary laptops | Lightweight component development and synthetic fixtures | No full-stack requirement; component owner verifies their tests |
| Son's shared PC | Primary Kubernetes deployment, shared integration and scheduled training | Provisional until the six gates below pass |
| Linux cloud VMs | Fallback if measurement shows the PC unsuitable | Same application/images; separate infrastructure settings and approval before paid provisioning |
| Classroom laptop | Secure remote access to the deployed dashboard/system | Rehearse from an external/classroom-like network; no local full-stack dependency |

## Ownership

Son manages the physical PC, availability schedule, hardware/OS/storage/network inventory and coordination of secure access with Thanh. His acquisition, metadata and quality tasks remain assigned. Thanh owns Kubernetes, Kafka deployment configuration, HDFS, MongoDB, monitoring, resource feasibility and cloud fallback instructions. Son approves access to the host; Thanh configures service access. Do not expose Kafka, HDFS, MongoDB or Kubernetes administration directly to the public internet for a demo.

Each other member still owns their component, tests, resource measurements and report evidence. The lead reviews final environment acceptance using measured results. Coordinate changes to deployment manifests, shared configuration and access with Thanh; host availability/storage/network changes additionally involve Son. No paid provisioning or irreversible system changes without approval. This phase changes specifications only.

## Portability contract

Maintain one application codebase and reproducible container images, identified by version/digest. Use one Kubernetes manifest base and environment overlays: lightweight development, shared-PC deployment, and Linux-cloud fallback. These are proposed implementation outputs of F02/P02, not files already delivered. Keep application behavior and data schemas identical across overlays.

Externalize Kafka/service endpoints, HDFS URI and root, MongoDB connection/database, checkpoint/model paths, dashboard bind/public URL, credentials, Spark executor settings, CPU/memory requests/limits, replicas and storage allocations. Use environment/config files and secret references; version non-secret examples and validate required settings at startup. Use service DNS within the cluster and configurable access endpoints outside it. Never embed Son's IP address, a developer's Windows path or credentials in application code. Environment-specific storage classes and volume mappings belong in deployment configuration.

Do not invent final resource sizes from 32 GB RAM. Measure host and service overhead, peak demand, persistent growth, checkpoint/shuffle space and free-space margin. Record a measured budget and stop thresholds before a sustained run. Use independent jobs/profiles for batch training and streaming; initially schedule expensive training while streaming is stopped or on a separate agreed slot, retaining checkpoints. Demonstrate both modes, and measure any proposed overlap before enabling it.

## Six acceptance gates

| Gate | Owner and execution | Required evidence |
|---|---|---|
| 1. Hardware/storage/network verified | F03, Son with Thanh | CPU model/cores, reported and usable RAM, OS/version/virtualization support, disk type/free capacity, persistent-storage location, existing workloads, availability/sleep/reboot policy, network bandwidth/latency and inbound-access constraints including NAT/firewall |
| 2. Minimum end-to-end deployment | P02, Thanh; I02/Long and component owners | Same recorded images/manifests run synthetic input through Kafka, Spark, HDFS and MongoDB to a remotely readable result; final dashboard check with I03; verify expected keys and values |
| 3. Resource consumption measured | P02, Thanh plus component owners | Idle and peak host/per-service CPU/RAM, disk capacity/growth/I/O, Spark spill/state, Kafka lag and end-to-end throughput/latency; declared sample interval and run duration |
| 4. Representative PORTAL workload | P02 with Son's data and component owners | Frozen, permitted slice of the November I-205 north data containing representative detectors, missing/invalid data and time gaps; input hashes/rows/time span/replay rate, reason slice is representative, measured outcomes and limits of extrapolation |
| 5. Remote access/restart/persistence | P02, Son and Thanh; R03/Long classroom rehearsal | Authenticated access from outside the host network; credential revocation test; component restart preserves HDFS/MongoDB/checkpoints and selected results; documented cold-start/reconnect steps |
| 6. Bottlenecks and decision | Thanh recommends; lead accepts | Observed bottleneck, measured headroom, correctness and latency results; accept PC for a stated workload, optimize/retest, or recommend cloud migration |

Do not download the final dataset to run feasibility. Start with the synthetic slice, then an explicitly bounded local PORTAL sample. Record the target replay rate, acceptable latency, maximum lag, retention and free-space reserve before the representative run; these are lead-reviewed workload targets, not fabricated benchmark results. A short test cannot prove six-month capacity. Report projected storage separately from measured usage, including raw data, replicas, Parquet, logs, backups and checkpoints. A single PC remains a single host failure domain even if it runs several pods; replicas on that host do not prove host-level high availability.

If a gate fails, identify whether configuration, disk, CPU, memory, network or availability is responsible. Compare bounded remedies (separate training, tune partitions/resource limits, reduce unnecessary retained outputs with an approved retention policy) and rerun the same workload. Recommend Linux VM requirements from the measured deficit and intended workload, with costs and migration risks; do not provision paid resources automatically.

## Backup, model export and checkpoint recovery runbook requirements

P01/P03/P02 must produce and test these procedures before claiming recovery or cloud readiness:

1. Inventory immutable raw/metadata/decision manifests, Parquet outputs, MongoDB data/indexes, model artifacts and manifests, Kafka topic/retention/offset state, query checkpoints, image digests and configuration versions. Define backup frequency, retention, owner, destination outside the PC failure domain and restore objective. Keep credentials out of exported reports/artifacts; transfer secrets through the approved secret mechanism.
2. Establish a consistent recovery point by stopping/quiescing relevant writers or using a documented consistent snapshot mechanism. Record logical run IDs and checksums. Export MongoDB data/index definitions and HDFS files through supported tools; verify checksums at the backup destination. An untested copy is not a verified backup.
3. Export each saved MLlib PipelineModel with preprocessing, feature schema, model/dependency versions and evaluation manifest. In a fresh target environment, reload it and compare predictions on the same fixture within declared tolerance.
4. Restore files, metadata and serving state to configured destinations. Resume a checkpoint only when query identity, schema, Spark/connector versions, source topic/partition offsets and sink state remain compatible. Do not blindly reuse checkpoints against a different Kafka cluster. If compatibility cannot be established, create a new query/checkpoint namespace and replay immutable raw inputs with idempotent serving writes, then reconcile to the reference output. Record replay duration and any gaps.
5. For cloud fallback, render the cloud overlay with the same image digests, configure Linux VM storage/network/access, transfer verified data/models, restore or replay as above, and run the same acceptance suite. Change configuration, not application source. Rehearse on an available approved environment or record the cloud procedure as untested; do not claim successful migration from manifest rendering alone.

For classroom demonstration, Long's R03 runbook names the secured endpoint, replay controls, expected visible outputs, host availability contact, restart path and network failure response. Rehearse access with Son/Thanh before class. A recorded demonstration may be a clearly labelled contingency if live access fails; it does not replace live-deployment acceptance evidence.
