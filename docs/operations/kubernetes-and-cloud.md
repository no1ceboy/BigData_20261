# P02 — Kubernetes deployment and cloud fallback

The three Kustomize overlays share the same Kafka, HDFS, MongoDB and dashboard definitions. Kafka, HDFS and MongoDB are StatefulSets with one PVC each. The Streamlit Deployment reads the serving database using a separate MongoDB reader. Spark runs as a bounded Job using the F02 worker image, as demonstrated by the E03 publisher drill. The PORTAL I02 orchestration remains a separate dependency.

| Overlay | Namespace | Purpose |
| --- | --- | --- |
| `dev` | `freewaypulse-dev` | Small local trial, 2 GiB Kafka, 5 GiB HDFS, 2 GiB MongoDB |
| `shared-pc` | `freewaypulse-shared` | Trial on the approved shared host using the same initial PVC sizes |
| `cloud` | `freewaypulse-cloud` | Linux Kubernetes fallback, initial HDFS claim 20 GiB pending capacity measurement |

The storage class defaults to the cluster's dynamic provisioner. On the target cluster, pick a suitable provisioner and confirm the retention, access mode, capacity and node-affinity policy before creating PVCs. The dev trial uses one replica per service. Kafka and HDFS use private-network development transports. Use an approved private network and authenticated access to the dashboard. These templates do not establish transport encryption, node redundancy or a tested external endpoint.

## Render and start an isolated trial

Build the worker once using `docker build -f deployment/f02/Dockerfile -t freewaypulse-worker:ops .`. On kind, load the image into the local cluster with `kind load docker-image freewaypulse-worker:ops --name <cluster>`. For shared PC/cloud, distribute the same reviewed image through an approved registry. In a deployment-specific copy of the overlay, map the original image name to the reviewed registry digest with Kustomize:

```yaml
images:
  - name: freewaypulse-worker
    newName: registry.example.org/project/freewaypulse-worker
    digest: sha256:REPLACE_WITH_REVIEWED_DIGEST
```

Render with `kubectl kustomize deployment/overlays/<profile>`. Use an explicit context with `kubectl --context <approved-context> apply -k deployment/overlays/<profile>`. The base references externally created Secrets. Create them in the selected namespace through the established secret workflow:

| Secret | Keys |
| --- | --- |
| `freewaypulse-mongo-admin` | `username`, `password`, used at first initialization and in the authorized operations namespace |
| `freewaypulse-serving` | `reader_username`, `reader_password`, `MONGODB_URI`. The URI must use those same reader credentials and authenticate against `freewaypulse`. |

After MongoDB is ready, create the least-privilege reader once with `kubectl --context <context> -n <namespace> create -f deployment/ops/dashboard-reader.yaml`. The Job verifies an authenticated read and denial of a write. Then check `kubectl -n <namespace> get deploy,pods,sts,pvc` in the same context. A local operator can use `kubectl --context <context> -n <namespace> port-forward svc/freewaypulse-dashboard 8501:8501` and inspect `http://127.0.0.1:8501`. Report the dashboard's data separately from its HTTP readiness.

Deploy into a fresh namespace when changing from the older Kafka/Mongo Deployment layout. Treat migration of existing volumes and credentials as a separate change. MongoDB initialization creates users on a fresh volume; changing a Kubernetes Secret alone does not rotate the stored user.

## Cloud migration acceptance

1. Finish F03 and measure the minimum and representative P02 runs. Record the decision to keep, optimize or move the workload, and use the same input and output oracle on both targets. Reserve working disk for stages, checkpoints and backups. Schedule model training separately from streaming.
2. Once a Linux target and budget are approved, record Kubernetes version, storage class, image digests, private network and disk sizing. Render the cloud overlay and apply to a fresh namespace. Require the same pinned application image and contract versions.
3. Quiesce writers and back up the approved recovery set off-host. Verify object checksums and MongoDB selected keys, indexes and run bindings; restore to a separate namespace and compare counts and values. Export any approved Spark PipelineModel with its manifest and verify reload and prediction parity.
4. Reuse a checkpoint only after validating Kafka cluster/topic/partition offsets, query/configuration and sink identity. For a different cluster, use a fresh checkpoint and replay immutable raw input if compatibility has not been established. Compare serving output after completed batch correction.
5. Measure resource usage and restart/persistence, then rehearse authenticated dashboard access and reconnect from an external classroom-like network. Keep the old deployment available until the new output and access are confirmed.

See [R04 evidence and remaining gates](../report/operations.md). Cloud rendering is verified locally. Cloud workload and remote access results are pending an approved target.
