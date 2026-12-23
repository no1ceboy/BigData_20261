"""Build and verify the isolated F02 environment using Python 3.11 stdlib."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import secrets
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
LIMITATIONS = [
    "Development component checks, not F03 shared-PC or P02 Kubernetes/capacity acceptance.",
    "F03 inventory, host access and downstream/lead review still required for final F02 acceptance.",
    "Tiny synthetic data; no PORTAL acquisition, model training or real-road graph claims.",
    "Disposable HDFS one NameNode/one DataNode; no HA, backup or physical-host fault-tolerance claim.",
    "Mongo generic conditional-update fixture is not P01 serving/concurrency implementation.",
    "Private single-host test network; Mongo auth checked, Kafka/HDFS TLS/production ACLs belong to P02/P03.",
    "Resource samples report observed container usage, not shared-PC headroom or sustained performance.",
]


def load_config(path):
    cfg = json.loads(Path(path).read_text(encoding="utf-8"))
    if set(cfg) != {"profile", "limits", "spark_master", "spark_driver_memory", "shuffle_partitions", "timeout_seconds"}:
        raise ValueError("Unknown or missing profile settings")
    if set(cfg["limits"]) != {"kafka", "hdfs", "mongo", "worker"}:
        raise ValueError("All four component memory limits are required")
    if not all(re.fullmatch(r"[1-9][0-9]*[mg]", str(v)) for v in cfg["limits"].values()):
        raise ValueError("Memory limits must be positive integer m/g values")
    if not re.fullmatch(r"local\[[1-4]\]", cfg["spark_master"]):
        raise ValueError("F02 smoke is limited to local[1..4]")
    if not re.fullmatch(r"[1-9][0-9]*[mg]", cfg["spark_driver_memory"]):
        raise ValueError("Invalid Spark driver memory")
    if type(cfg["shuffle_partitions"]) is not int or not 1 <= cfg["shuffle_partitions"] <= 16:
        raise ValueError("shuffle_partitions must be 1..16")
    if type(cfg["timeout_seconds"]) is not int or not 30 <= cfg["timeout_seconds"] <= 1800:
        raise ValueError("timeout_seconds must be 30..1800")
    return cfg


def source_hashes():
    paths = [ROOT / n for n in ("requirements.txt", "requirements-spark.txt", "requirements-f02.txt", "requirements-f02.lock", "scripts/f02.py")]
    paths += sorted((ROOT / "deployment/f02").glob("*"))
    paths += sorted((ROOT / "src").rglob("*.py"))
    return {p.relative_to(ROOT).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in paths if p.is_file()}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=ROOT / "deployment/f02/dev.json")
    parser.add_argument("--run-id", default="f02-" + datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S") + "-" + secrets.token_hex(2))
    parser.add_argument("--report-dir", type=Path)
    parser.add_argument("--check-config", action="store_true", help="Validate lightweight config; no Docker required")
    args = parser.parse_args(argv)
    try:
        cfg = load_config(args.config)
        if not re.fullmatch(r"[a-z][a-z0-9-]{0,47}", args.run_id):
            raise ValueError("run-id must be <=48 lowercase letters/digits/hyphens, starting with a letter")
        if args.check_config:
            print(json.dumps({"status": "passed", "profile": cfg}))
            return 0
        if sys.version_info[:2] != (3, 11):
            raise ValueError("Use Python 3.11 for the F02 host runner")
    except (ValueError, OSError) as error:
        print(str(error), file=sys.stderr)
        return 2
    out = (args.report_dir or ROOT / "reports/F02" / args.run_id).resolve()
    # Refuse any pre-existing evidence directory; never overwrite old runs.
    try:
        out.mkdir(parents=True, exist_ok=False)
    except OSError as error:
        print(f"Cannot create a new evidence directory: {error}", file=sys.stderr)
        return 2
    versions = json.loads((ROOT / "deployment/f02/versions.json").read_text())
    hashes = source_hashes()
    worker_image = "freewaypulse-f02:" + hashlib.sha256(json.dumps(hashes, sort_keys=True).encode()).hexdigest()[:16]
    env = os.environ.copy()
    env.update({"F02_RUN_ID": args.run_id, "F02_MONGO_USER": "f02",
                "F02_MONGO_PASSWORD": secrets.token_urlsafe(32), "F02_WORKER_IMAGE": worker_image,
                "F02_REPORT_DIR": out.as_posix(), "F02_SPARK_MASTER": cfg["spark_master"],
                "F02_DRIVER_MEMORY": cfg["spark_driver_memory"], "F02_SHUFFLE_PARTITIONS": str(cfg["shuffle_partitions"])})
    for name, value in versions["images"].items():
        env[f"F02_{name.upper()}_IMAGE"] = value
    for name, value in cfg["limits"].items():
        env[f"F02_{name.upper()}_MEMORY"] = value
    project = "fp-f02-" + args.run_id
    compose = ["docker", "compose", "-p", project, "-f", "deployment/f02/compose.yaml"]
    manifest = {"task_id": "F02", "run_id": args.run_id,
                "git_sha": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                "command": ["python", "scripts/f02.py", "--config", args.config.name, "--run-id", args.run_id],
                "started_at_utc": datetime.now(timezone.utc).isoformat(),
                "environment": {"os": platform.system(), "machine": platform.machine(), "host_python": platform.python_version(),
                                "profile": cfg["profile"], "target": "local development; Son PC not tested"},
                "input_hashes": hashes, "config_hash": hashlib.sha256(args.config.read_bytes()).hexdigest(),
                "config": cfg, "seed": 2026, "status": "running", "limitations": LIMITATIONS,
                "output_refs": ["results.json", "images.json", "resources.json", "build.log", "smoke.log", "services.log"]}
    samples, images, checks = [], {}, []
    started = False

    def run(cmd, *, timeout=120, log=None):
        with open(out / (log or "commands.log"), "a", encoding="utf-8") as handle:
            result = subprocess.run(cmd, cwd=ROOT, env=env, stdout=handle, stderr=subprocess.STDOUT, timeout=timeout)
        if result.returncode:
            raise RuntimeError(f"Command failed ({result.returncode}); see {log or 'commands.log'}")

    def capture(cmd):
        return subprocess.check_output(cmd, cwd=ROOT, env=env, text=True, stderr=subprocess.PIPE, timeout=30).strip()

    try:
        (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        run(["docker", "info"], log="docker-info.log")
        existing = capture(["docker", "ps", "-aq", "--filter", "label=com.docker.compose.project=" + project])
        if existing:
            raise RuntimeError("This isolated project already has containers; select a new run-id")
        run(compose + ["config", "--quiet"])
        print("Building pinned F02 worker (first build downloads dependencies)...", flush=True)
        run(["docker", "build", "--build-arg", "BASE_IMAGE=" + versions["images"]["base"],
             "-f", "deployment/f02/Dockerfile", "-t", worker_image, "."], timeout=1800, log="build.log")
        print("Starting isolated Kafka/HDFS/MongoDB services...", flush=True)
        started = True
        run(compose + ["up", "-d", "--wait", "--wait-timeout", "240", "kafka", "hdfs", "mongo"], timeout=360, log="services-start.log")
        for name, image in {**{k: v for k, v in versions["images"].items() if k != "base"}, "worker": worker_image}.items():
            info = json.loads(capture(["docker", "image", "inspect", image]))[0]
            images[name] = {"requested": image, "image_id": info["Id"], "repo_digests": info.get("RepoDigests", []),
                            "architecture": info["Architecture"], "os": info["Os"], "size_bytes": info["Size"]}
        print("Running real component smoke checks...", flush=True)
        worker_name = project + "-worker"
        with open(out / "smoke.log", "w", encoding="utf-8") as handle:
            process = subprocess.Popen(compose + ["run", "--rm", "-T", "--name", worker_name, "worker"],
                                       cwd=ROOT, env=env, stdout=handle, stderr=subprocess.STDOUT)
            begin = time.monotonic()
            try:
                while process.poll() is None:
                    if time.monotonic() - begin > cfg["timeout_seconds"]:
                        run(["docker", "stop", "-t", "10", worker_name], timeout=30)
                        raise TimeoutError("Smoke time budget exceeded")
                    ids = capture(["docker", "ps", "-q", "--filter", "label=com.docker.compose.project=" + project]).split()
                    if ids:
                        try:
                            raw = capture(["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids])
                            samples.append({"elapsed_seconds": round(time.monotonic() - begin, 3),
                                            "containers": [json.loads(line) for line in raw.splitlines() if line]})
                        except subprocess.CalledProcessError:
                            samples.append({"elapsed_seconds": round(time.monotonic() - begin, 3),
                                            "error": "Statistics unavailable; a container may have exited"})
                    time.sleep(3)
                if process.returncode:
                    raise RuntimeError("Component smoke failed; see results.json and smoke.log")
            finally:
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=30)
        results = json.loads((out / "results.json").read_text())
        checks = results["checks"]
        if results["status"] != "passed" or not checks or not all(c["passed"] for c in checks):
            raise RuntimeError("Component results are not all passed")
        hdfs_version = capture(compose + ["exec", "-T", "hdfs", "hdfs", "version"])
        kafka_version = capture(compose + ["exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--version"])
        (out / "hdfs-version.txt").write_text(hdfs_version + "\n")
        (out / "kafka-version.txt").write_text(kafka_version + "\n")
        for check_id, actual, expected in [("hdfs_server_version", hdfs_version.splitlines()[0], "Hadoop 3.4.1"),
                                            ("kafka_broker_tools_version", kafka_version.split()[0], "3.9.1")]:
            row = {"check_id": check_id, "expected": expected, "actual": actual, "passed": actual == expected}
            checks.append(row)
        results["checks"] = checks
        results["status"] = "passed" if all(c["passed"] for c in checks) else "failed"
        # The host owns the report directory, but the container may own results.json.
        # Replacing the directory entry works without reopening that file for writing.
        combined_report = out / "results.host.json"
        combined_report.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
        combined_report.replace(out / "results.json")
        if not all(c["passed"] for c in checks):
            raise RuntimeError("Service version differs from the pinned stack")
        manifest["status"] = "component_checks_passed_acceptance_pending"
    except Exception as error:
        manifest["status"] = "failed"
        manifest["error"] = str(error)
        print(str(error), file=sys.stderr)
    finally:
        if not (out / "results.json").exists():
            (out / "results.json").write_text(json.dumps({"status": "failed", "checks": [{
                "check_id": "environment_preparation", "expected": "build and start component checks",
                "actual": manifest.get("error", "Smoke results missing"), "passed": False}]}, indent=2) + "\n")
        if started:
            try:
                run(compose + ["logs", "--no-color"], log="services.log")
            except Exception:
                manifest["limitations"].append("Service logs unavailable after failure")
            try:
                run(compose + ["down", "--volumes", "--remove-orphans"], timeout=120, log="cleanup.log")
            except Exception:
                manifest["limitations"].append("Cleanup failed; inspect isolated project " + project)
        manifest["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
        for name, value in [("manifest.json", manifest), ("images.json", images), ("resources.json", {
                "sampling": "docker stats --no-stream; three-second pause plus measurement overhead",
                "samples": samples, "limitations": "Observed samples are not true service peaks or capacity acceptance"})]:
            (out / name).write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"status": manifest["status"], "report_directory": str(out), "checks": len(checks)}))
    return 0 if manifest["status"] == "component_checks_passed_acceptance_pending" else 1


if __name__ == "__main__":
    raise SystemExit(main())
