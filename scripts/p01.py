"""Run bounded P01 acceptance on isolated real HDFS/MongoDB, then recreate services."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import time
from urllib.parse import quote_plus

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", default="p01-" + datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S") + "-" + secrets.token_hex(2))
    args = parser.parse_args()
    if not re.fullmatch(r"p01-[a-z0-9-]{1,38}", args.run_id):
        parser.error("Use a new p01-prefixed lowercase run ID, maximum42 characters")
    out = ROOT / "reports/P01/runs" / args.run_id
    out.mkdir(parents=True, exist_ok=False)
    files = list((ROOT / "src").rglob("*.py")) + list((ROOT / "deployment").rglob("*"))
    files += [ROOT / f for f in ["scripts/p01.py", "tests/storage_acceptance.py", "tests/test_storage_identity.py",
                                "requirements.txt", "requirements-spark.txt", "requirements-f02.txt", "requirements-f02.lock"]]
    hashes = {f.relative_to(ROOT).as_posix(): hashlib.sha256(f.read_bytes()).hexdigest() for f in sorted(files) if f.is_file() and "__pycache__" not in f.parts}
    versions = json.loads((ROOT / "deployment/f02/versions.json").read_text())
    env = os.environ.copy()
    password = secrets.token_urlsafe(32)
    image = "freewaypulse-p01:" + hashlib.sha256(json.dumps(hashes, sort_keys=True).encode()).hexdigest()[:16]
    base_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    env.update(F02_WORKER_IMAGE=image, F02_HDFS_IMAGE=versions["images"]["hdfs"], F02_MONGO_IMAGE=versions["images"]["mongo"],
               F02_MONGO_USER="p01", F02_MONGO_PASSWORD=password,
               P01_MONGODB_URI="mongodb://p01:" + quote_plus(password) + "@mongo:27017/?authSource=admin",
               P01_DATABASE=args.run_id.replace("-", "_"), P01_DATASET="synthetic-" + args.run_id,
               P01_BASE_SHA=base_sha, P01_REPORT_DIR=out.as_posix())
    compose = ["docker", "compose", "-p", "fp-" + args.run_id, "-f", "deployment/p01/compose.yaml"]
    manifest = {"task_id": "P01", "run_id": args.run_id, "git_sha": base_sha, "command": ["python", "scripts/p01.py", "--run-id", args.run_id],
                "started_at_utc": datetime.now(timezone.utc).isoformat(), "environment": {"target": "local Linux Docker, synthetic fixtures", "profile": "bounded-p01"},
                "input_hashes": hashes, "config_hash": hashes["deployment/p01/compose.yaml"], "seed": 2026,
                "status": "running", "output_refs": ["results-full.json", "results-restore.json", "images.json", "resources.json"],
                "limitations": ["No Son-PC/Kubernetes/final-data acceptance or physical-host HA claim.",
                                "Single-document publication; no atomic transaction spanning HDFS and MongoDB.",
                                "Bounded gold runs default10000 rows; large inputs must be split explicitly.",
                                "Persistent-volume recreation test is not an off-host backup or disaster recovery.",
                                "Writer audit counters are separate operations; crash can omit an audit increment.",
                                "No new ML models or actual weather/PORTAL observations are acquired."]}
    started = False
    samples = []

    def run(cmd, log, timeout=600):
        with open(out / log, "a", encoding="utf-8") as handle:
            result = subprocess.run(cmd, cwd=ROOT, env=env, stdout=handle, stderr=subprocess.STDOUT, timeout=timeout)
        if result.returncode:
            raise RuntimeError("Command failed; see " + log)

    def capture(cmd):
        return subprocess.check_output(cmd, cwd=ROOT, env=env, text=True, stderr=subprocess.PIPE, timeout=30).strip()

    def worker(phase):
        name = "fp-" + args.run_id + "-" + phase
        with open(out / (phase + ".log"), "w", encoding="utf-8") as handle:
            process = subprocess.Popen(compose + ["run", "--rm", "-T", "--name", name, "worker", "python", "/acceptance/storage_acceptance.py", "--phase", phase],
                                       cwd=ROOT, env=env, stdout=handle, stderr=subprocess.STDOUT)
            begin = time.monotonic()
            try:
                while process.poll() is None:
                    if time.monotonic() - begin > 900:
                        run(["docker", "stop", "-t", "10", name], "stop.log", timeout=30)
                        raise TimeoutError("P01 acceptance exceeded900 seconds")
                    try:
                        ids = capture(["docker", "ps", "-q", "--filter", "label=com.docker.compose.project=fp-" + args.run_id]).split()
                        if ids:
                            rows = capture(["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids])
                            samples.append({"phase": phase, "elapsed_seconds": round(time.monotonic() - begin, 3),
                                            "containers": [json.loads(line) for line in rows.splitlines()]})
                    except subprocess.SubprocessError:
                        samples.append({"phase": phase, "error": "Resource sample unavailable"})
                    time.sleep(3)
                if process.returncode:
                    raise RuntimeError("Acceptance failed; see " + phase + ".log")
            finally:
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=30)

    try:
        project_filter = "label=com.docker.compose.project=fp-" + args.run_id
        if (capture(["docker", "ps", "-aq", "--filter", project_filter])
                or capture(["docker", "volume", "ls", "-q", "--filter", project_filter])):
            raise RuntimeError("Project containers/volumes already exist; choose a new run ID")
        run(compose + ["config", "--quiet"], "config.log")
        print("Building P01 on the pinned F02 environment...", flush=True)
        run(["docker", "build", "--build-arg", "BASE_IMAGE=" + versions["images"]["base"], "-f", "deployment/f02/Dockerfile", "-t", image, "."], "build.log", timeout=1800)
        started = True
        run(compose + ["up", "-d", "--wait", "--wait-timeout", "240", "hdfs", "mongo"], "start.log")
        identities = {name: json.loads(capture(["docker", "image", "inspect", selected, "--format", "{{json .}}"])) for name, selected in
                      [("worker", image), ("hdfs", versions["images"]["hdfs"]), ("mongo", versions["images"]["mongo"]) ]}
        (out / "images.json").write_text(json.dumps({k: {"id": v["Id"], "repo_digests": v.get("RepoDigests", []), "bytes": v["Size"]} for k,v in identities.items()}, indent=2))
        print("Testing real MongoDB races and immutable HDFS publication...", flush=True)
        worker("full")
        reference = json.loads((out / "persistence-reference.json").read_text())
        (out / "cli-replay.json").write_text(json.dumps({"action": "publish", "run_id": reference["run_id"]}))
        run(compose + ["run", "--rm", "-T", "-e", "DATASET_VERSION=" + reference["dataset"], "worker",
                       "python", "-m", "freewaypulse.storage.publish", "--config", "/evidence/cli-replay.json"], "cli.log")
        cli_results = []
        for line in (out / "cli.log").read_text().splitlines():
            try:
                value = json.loads(line)
                if value.get("task_id") == "P01":
                    cli_results.append(value)
            except (ValueError, AttributeError):
                pass
        if not cli_results or cli_results[-1]["status"] != "passed" or any(r["outcome"] != "retry" for r in cli_results[-1]["outcomes"]):
            raise RuntimeError("Public publish CLI did not reproduce the expected retry")
        (out / "results-cli.json").write_text(json.dumps(cli_results[-1], indent=2))
        print("Recreating HDFS/MongoDB containers with the same persistent volumes...", flush=True)
        run(compose + ["up", "-d", "--force-recreate", "--wait", "--wait-timeout", "240", "hdfs", "mongo"], "recreate.log")
        worker("restore")
        for phase in ["full", "restore"]:
            require_result = json.loads((out / ("results-" + phase + ".json")).read_text())
            if require_result["status"] != "passed":
                raise RuntimeError("Failed " + phase + " assertions")
        manifest["status"] = "local_acceptance_passed"
    except Exception as error:
        manifest["status"], manifest["error"] = "failed", str(error)
        print(str(error), flush=True)
    finally:
        if started:
            try:
                run(compose + ["logs", "--no-color"], "services.log", timeout=60)
            except Exception as error:
                manifest["logs_error"] = str(error)
            try:
                run(compose + ["down", "--volumes", "--remove-orphans"], "cleanup.log", timeout=120)
            except Exception as error:
                manifest["cleanup_error"] = str(error)
                manifest["status"] = "failed_cleanup"
        manifest["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
        (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        (out / "resources.json").write_text(json.dumps(samples, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"status": manifest["status"], "reports": str(out)}))
    return 0 if manifest["status"] == "local_acceptance_passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
