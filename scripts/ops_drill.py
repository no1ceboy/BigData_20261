"""Bounded P03 and E03 service drills in a labelled, disposable Kubernetes namespace."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import subprocess
import time


ROOT = Path(__file__).resolve().parents[1]
WRITER = ROOT / "deployment/ops/publish_drill.py"
OPS_LABEL = "freewaypulse-ops-drill"


def utc():
    return datetime.now(timezone.utc).isoformat()


def sha(data):
    return hashlib.sha256(data).hexdigest()


class Kubectl:
    def __init__(self, args):
        self.cmd = ["kubectl", "--context", args.context, "-n", args.namespace]
        if args.kubeconfig:
            self.cmd.extend(["--kubeconfig", str(args.kubeconfig)])

    def run(self, *args, data=None, timeout=120):
        result = subprocess.run([*self.cmd, *args], input=data, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, timeout=timeout, cwd=ROOT)
        if result.returncode:
            # Child errors can contain connection configuration. Keep public evidence redacted.
            raise RuntimeError(f"kubectl {args[0]} exited {result.returncode}")
        return result.stdout

    def get(self, *args):
        return json.loads(self.run("get", *args, "-o", "json"))

    def exec(self, service, *args, data=None):
        command = ["exec", "-i"] if data is not None else ["exec"]
        try:
            return self.run(*command, f"freewaypulse-{service}-0", "--", *args, data=data)
        except RuntimeError as exc:
            tool = args[4] if args[:3] == ("sh", "-ec", MONGO_AUTH) else " ".join(args[:3])
            raise RuntimeError(f"{service} {tool}: {exc}") from exc


MONGO_AUTH = 'tool="$1"; shift; exec "$tool" --host 127.0.0.1 --username "$MONGO_INITDB_ROOT_USERNAME" ' \
             '--password "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin "$@"'


def mongo(kube, tool, *args, data=None):
    return kube.exec("mongo", "sh", "-ec", MONGO_AUTH, "mongo-ops", tool, *args, data=data)


def mongo_eval(kube, db, expression):
    return mongo(kube, "mongosh", "--quiet", db, "--eval", expression)


SNAPSHOT = """print(EJSON.stringify({
  rows: db.windows.find().sort({_id:1}).toArray(),
  indexes: db.windows.getIndexes().map(i => ({key:i.key,name:i.name,unique:!!i.unique})),
}, {relaxed:false}))"""


def restart(kube, service):
    pod = f"freewaypulse-{service}-0"
    before = kube.get("pod", pod)["metadata"]["uid"]
    started = time.monotonic()
    kube.run("delete", "pod", pod, "--wait=true", "--timeout=90s")
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        pods = kube.get("pods", "-l", f"app=freewaypulse-{service}")["items"]
        for item in pods:
            meta = item["metadata"]
            conditions = item.get("status", {}).get("conditions", [])
            if meta["uid"] != before and any(c["type"] == "Ready" and c["status"] == "True" for c in conditions):
                return {"old_uid": before, "new_uid": meta["uid"], "ready_seconds": round(time.monotonic() - started, 3)}
        time.sleep(2)
    raise RuntimeError(f"{service} replacement Pod did not become ready")


def backup_restore(kube, args):
    source = "fp_backup_" + args.run_id
    target = source + "_restore"
    base = f"/freewaypulse/ops-drills/{args.run_id}"
    raw = b'{"event_id":"synthetic:1","speed_mph":48}\n'
    truth = [{"_id": "w1", "speed_mph": 48}, {"_id": "w2", "speed_mph": 35}]
    for database in (source, target):
        if mongo_eval(kube, database, "print(db.getCollectionNames().length)").strip() != b"0":
            raise RuntimeError("The run ID already has a MongoDB namespace")
    mongo_eval(kube, source, 'db.windows.createIndex({speed_mph:1}); db.windows.insertMany(' + json.dumps(truth) + ')')
    before = json.loads(mongo_eval(kube, source, SNAPSHOT))
    denied = kube.exec(
        "mongo", "mongosh", "--quiet", source, "--eval",
        'try {db.windows.findOne(); print("allowed")} catch(e) {print(e.code === 13 ? "denied" : "unexpected")}',
    ).strip() == b"denied"
    if not denied:
        raise RuntimeError("Unauthenticated synthetic collection read was not denied")

    kube.exec("hdfs", "hdfs", "dfs", "-mkdir", "-p", base + "/source")
    kube.exec("hdfs", "hdfs", "dfs", "-put", "-", base + "/source/fixture.ndjson", data=raw)
    start = time.monotonic()
    archive = mongo(kube, "mongodump", "--archive", "--gzip", "--db", source)
    hdfs_copy = kube.exec("hdfs", "hdfs", "dfs", "-cat", base + "/source/fixture.ndjson")
    if hdfs_copy != raw or not archive:
        raise RuntimeError("Source export disagrees with synthetic input")
    backup_elapsed = round(time.monotonic() - start, 3)
    backups = {"mongo.archive.gz": archive, "fixture.ndjson": hdfs_copy}
    hashes = {key: sha(value) for key, value in backups.items()}
    for name, data in backups.items():
        (args.backup_dir / name).write_bytes(data)
    args.backup_dir.joinpath("checksums.json").write_text(json.dumps(hashes, indent=2) + "\n", encoding="utf-8")

    restarts = {service: restart(kube, service) for service in ("mongo", "hdfs")}
    kube.exec("hdfs", "hdfs", "dfsadmin", "-safemode", "wait")
    after = json.loads(mongo_eval(kube, source, SNAPSHOT))
    if after != before or kube.exec("hdfs", "hdfs", "dfs", "-cat", base + "/source/fixture.ndjson") != raw:
        raise RuntimeError("Source data did not survive pod recreation")

    start = time.monotonic()
    copies = {name: (args.backup_dir / name).read_bytes() for name in backups}
    if any(sha(copies[name]) != hashes[name] for name in copies):
        raise RuntimeError("Backup checksum mismatch")
    mongo(kube, "mongorestore", "--archive", "--gzip", "--nsInclude", source + ".*",
          "--nsFrom", source + ".*", "--nsTo", target + ".*", "--stopOnError", data=copies["mongo.archive.gz"])
    kube.exec("hdfs", "hdfs", "dfs", "-mkdir", "-p", base + "/restore")
    restored_path = base + "/restore/fixture.ndjson"
    kube.exec("hdfs", "hdfs", "dfs", "-put", "-", restored_path, data=copies["fixture.ndjson"])
    restored = json.loads(mongo_eval(kube, target, SNAPSHOT))
    restored_sha = sha(kube.exec("hdfs", "hdfs", "dfs", "-cat", restored_path))
    if restored != before or restored_sha != hashes["fixture.ndjson"]:
        raise RuntimeError("Restore differs from the source keys, values, indexes or HDFS bytes")
    return {"mongodump_hdfs_export_seconds": backup_elapsed, "restore_seconds": round(time.monotonic() - start, 3),
            "mongo_rows_restored": len(restored["rows"]), "mongo_indexes_restored": len(restored["indexes"]),
            "backup_sha256": hashes, "restored_hdfs_sha256": restored_sha,
            "unauthenticated_read_denied": denied, "pod_replacements": restarts}


def job_spec(args, git_sha):
    env = [{"name": "FP_OP_RUN", "value": args.run_id}, {"name": "FP_BASE_SHA", "value": git_sha},
           {"name": "PYSPARK_SUBMIT_ARGS", "value": "--driver-memory 1g pyspark-shell"},
           {"name": "FREEWAYPULSE_ROOT", "value": "hdfs://freewaypulse-hdfs:9000/freewaypulse/v1"}]
    env.extend({"name": var, "valueFrom": {"secretKeyRef": {"name": "freewaypulse-mongo-admin", "key": key}}}
               for var, key in (("MONGO_OP_USER", "username"), ("MONGO_OP_PASSWORD", "password")))
    return {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "p01-crash-" + args.run_id},
            "spec": {"backoffLimit": 1, "activeDeadlineSeconds": 210,
                     "template": {"spec": {"restartPolicy": "Never", "automountServiceAccountToken": False,
                                           "containers": [{"name": "publisher", "image": args.worker_image,
                                                           "imagePullPolicy": "IfNotPresent", "env": env,
                                                           "command": ["python", "-c", WRITER.read_text(encoding="utf-8")],
                                                           "resources": {"requests": {"cpu": "500m", "memory": "1Gi"},
                                                                         "limits": {"cpu": "2", "memory": "2Gi"}}}]}}}}


def crash_restart(kube, args, git_sha):
    spec = job_spec(args, git_sha)
    job = spec["metadata"]["name"]
    start = time.monotonic()
    kube.run("create", "-f", "-", data=json.dumps(spec).encode())
    deadline = start + 225
    while time.monotonic() < deadline:
        conditions = kube.get("job", job).get("status", {}).get("conditions", [])
        states = {condition["type"] for condition in conditions if condition["status"] == "True"}
        if "Failed" in states:
            raise RuntimeError(f"Kubernetes Job {job} failed; inspect its pod and scoped logs")
        if "Complete" in states:
            break
        time.sleep(2)
    else:
        raise RuntimeError(f"Kubernetes Job {job} did not finish before the deadline")
    pods = kube.get("pods", "-l", f"job-name={job}")["items"]
    by_exit = {pod["status"]["containerStatuses"][0]["state"]["terminated"]["exitCode"]: pod for pod in pods}
    if len(pods) != 2 or set(by_exit) != {0, 42}:
        raise RuntimeError("Kubernetes did not record one exit 42 followed by a successful retry Pod")
    crashed, pod = by_exit[42], by_exit[0]
    state = pod["status"]["containerStatuses"][0]
    first = crashed["status"]["containerStatuses"][0]["state"]["terminated"]
    previous = kube.run("logs", crashed["metadata"]["name"]).decode()
    fault = next(json.loads(line) for line in previous.splitlines() if line.startswith('{"fault":'))
    log = kube.run("logs", pod["metadata"]["name"]).decode()
    selected = next(json.loads(line[11:]) for line in log.splitlines() if line.startswith("OPS_RESULT "))
    return {"failed_pod_uid": crashed["metadata"]["uid"], "retry_pod_uid": pod["metadata"]["uid"],
            "image_id": state["imageID"], "exit_code_before_restart": first["exitCode"],
            "first_exit_utc": first["finishedAt"], "second_start_utc": state["state"]["terminated"]["startedAt"],
            "job_retry_pods": 1, "job_elapsed_seconds": round(time.monotonic() - start, 3),
            "fault": fault, **selected}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("task", choices=["p03", "e03"])
    parser.add_argument("--kubeconfig", type=Path)
    parser.add_argument("--context", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--report-dir", type=Path, required=True)
    parser.add_argument("--backup-dir", type=Path)
    parser.add_argument("--worker-image", default="freewaypulse-worker:ops")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z][a-z0-9]{2,19}", args.run_id):
        parser.error("Use a fresh run ID of 3–20 lowercase letters/digits starting with a letter")
    if args.task == "p03" and args.backup_dir is None:
        parser.error("P03 requires an explicit new --backup-dir outside Git")
    if args.backup_dir and args.backup_dir.resolve().is_relative_to(ROOT):
        parser.error("Place backups outside the repository")

    kube = Kubectl(args)
    namespace = kube.get("namespace", args.namespace)
    if namespace["metadata"].get("labels", {}).get(OPS_LABEL) != "enabled":
        parser.error(f"Only a disposable namespace labelled {OPS_LABEL}=enabled is permitted")
    args.report_dir.mkdir(parents=True, exist_ok=False)
    if args.backup_dir:
        args.backup_dir.mkdir(parents=True, exist_ok=False)
    git_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    manifest = {"task_id": args.task.upper(), "run_id": args.run_id, "git_base_sha": git_sha,
                "drill_script_sha256": sha(Path(__file__).read_bytes()), "publisher_script_sha256": sha(WRITER.read_bytes()),
                "started_at_utc": utc(), "context": args.context, "namespace": args.namespace,
                "kubectl_version": json.loads(kube.run("version", "-o", "json")),
                "output_refs": ["results.json"], "limitations": [
                    "Synthetic and single-namespace component drill.",
                    "P03 tests file/index restore, pod replacement and MongoDB authorization.",
                    "E03 tests a publisher process exit and P01 replay; Kafka offsets, throughput and host failure are outside this run.",
                ]}
    outcome = 0
    try:
        results = backup_restore(kube, args) if args.task == "p03" else crash_restart(kube, args, git_sha)
        manifest["status"] = "component_passed"
    except (RuntimeError, subprocess.TimeoutExpired, ValueError, StopIteration, KeyError, OSError) as exc:
        results = {"error": str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__}
        manifest["status"] = "failed"
        outcome = 1
    manifest["completed_at_utc"] = utc()
    for file, body in (("manifest.json", manifest), ("results.json", results)):
        args.report_dir.joinpath(file).write_text(json.dumps(body, indent=2) + "\n", encoding="utf-8")
    print(manifest["status"], args.report_dir)
    return outcome


if __name__ == "__main__":
    raise SystemExit(main())
