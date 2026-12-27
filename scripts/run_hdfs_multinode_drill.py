"""E04: Isolated 1-NameNode + 2-DataNode HDFS replication and failover drill.

Runs completely isolated (zero host ports) via Docker Compose, writes a real
PORTAL daily file with dfs.replication=2, verifies 2 block replicas across 2
distinct DataNodes via `hdfs fsck`, kills datanode1, immediately reads the file
back and checks SHA-256 (proving zero-downtime DataNode failover), waits for
NameNode to detect the dead DataNode, then ALWAYS tears down the drill stack.

Writes: reports/E04/hdfs_replication_results.json
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

REPO_ROOT = Path(__file__).resolve().parents[1]
COMPOSE_FILE = REPO_ROOT / "deployment" / "ops" / "hdfs-multinode-drill.yaml"
PROJECT_NAME = "fp-hdfs-drill"
OUT_PATH = REPO_ROOT / "reports" / "E04" / "hdfs_replication_results.json"
HDFS_TARGET = "/freewaypulse/drill/portal_sample.bin"
MAX_SAMPLE_BYTES = 16 * 1024 * 1024
PORTAL_SAMPLE_CANDIDATES = [
    REPO_ROOT / "data" / "portal-i205n-2026-11" / "2026-11-01.json.gz",
    REPO_ROOT / "data" / "portal" / "portal_data" / "I205N_2025-06_to_2025-11_5min.json",
]


def _compose(*args: str, check: bool = True, capture: bool = True, text: bool = True) -> subprocess.CompletedProcess:
    cmd = ["docker", "compose", "-p", PROJECT_NAME, "-f", str(COMPOSE_FILE), *args]
    return subprocess.run(cmd, check=check, capture_output=capture, text=text)


def _nn_exec(cmd_str: str, check: bool = True) -> subprocess.CompletedProcess:
    return _compose("exec", "-T", "namenode", "sh", "-ec", cmd_str, check=check)


def _iter_sample_candidates() -> list[Path]:
    candidates: list[Path] = []
    seen: set[Path] = set()

    def _add(path: Path) -> None:
        if path not in seen:
            seen.add(path)
            candidates.append(path)

    _add(PORTAL_SAMPLE_CANDIDATES[0])
    nov_dir = REPO_ROOT / "data" / "portal-i205n-2026-11"
    if nov_dir.is_dir():
        for path in sorted(nov_dir.glob("*.json.gz")):
            _add(path)
    _add(PORTAL_SAMPLE_CANDIDATES[1])
    portal_dir = REPO_ROOT / "data" / "portal" / "portal_data"
    if portal_dir.is_dir():
        for path in sorted(portal_dir.glob("*.json")):
            _add(path)
    return candidates


def _select_sample_file(tmp_dir: Path) -> tuple[Path, str]:
    for cand in _iter_sample_candidates():
        if cand.is_file() and cand.stat().st_size > 0:
            rel = str(cand.relative_to(REPO_ROOT)).replace("\\", "/")
            if cand.stat().st_size > MAX_SAMPLE_BYTES:
                slice_path = tmp_dir / "portal_real_16mb.bin"
                with cand.open("rb") as fh:
                    chunk = fh.read(MAX_SAMPLE_BYTES)
                slice_path.write_bytes(chunk)
                return slice_path, f"{rel} (first 16 MiB real slice)"
            return cand, rel
    fallback = tmp_dir / "portal_synthetic_1mb.bin"
    payload = (b'{"detector_id":100927,"speed":58.5,"occupancy":4.2,"countreadings":15}\n' * 16000)[:1048576]
    fallback.write_bytes(payload)
    return fallback, "synthetic-1mb-fallback"


def _parse_live_dead(report_text: str) -> tuple[int, int]:
    live_m = re.search(r"Live datanodes\s*\((\d+)\)", report_text)
    dead_m = re.search(r"Dead datanodes\s*\((\d+)\)", report_text)
    return (int(live_m.group(1)) if live_m else 0, int(dead_m.group(1)) if dead_m else 0)


def main() -> None:
    t_all = time.perf_counter()
    with tempfile.TemporaryDirectory() as tmp:
        sample_path, sample_label = _select_sample_file(Path(tmp))
        source_bytes = sample_path.read_bytes()
        source_sha256 = hashlib.sha256(source_bytes).hexdigest()
        source_size = len(source_bytes)

        print(f"Starting isolated HDFS drill stack ({sample_label}, {source_size:,} bytes)...")
        try:
            _compose("up", "-d")

            # Wait for Safe mode OFF and 2 live DataNodes
            t_wait = time.perf_counter()
            live_before, dead_before = 0, 0
            safe_off = False
            while time.perf_counter() - t_wait < 90:
                sm = _nn_exec("hdfs dfsadmin -safemode get", check=False)
                rep = _nn_exec("hdfs dfsadmin -report", check=False)
                safe_off = "Safe mode is OFF" in (sm.stdout or "")
                live_before, dead_before = _parse_live_dead((rep.stdout or "") + (rep.stderr or ""))
                if safe_off and live_before == 2:
                    break
                time.sleep(2)

            if not (safe_off and live_before == 2):
                raise RuntimeError(f"HDFS cluster not ready: safe_off={safe_off}, live={live_before}, dead={dead_before}")
            startup_seconds = round(time.perf_counter() - t_wait, 3)
            print(f"Ready in {startup_seconds}s (live={live_before}, safe_mode=OFF).")

            # Copy sample file into namenode container and upload with replication=2
            cid = _compose("ps", "-q", "namenode").stdout.strip()
            subprocess.run(["docker", "cp", str(sample_path), f"{cid}:/tmp/portal_sample.bin"], check=True)
            _nn_exec(
                f"hdfs dfs -mkdir -p /freewaypulse/drill && "
                f"hdfs dfs -D dfs.replication=2 -put -f /tmp/portal_sample.bin {HDFS_TARGET}"
            )

            # Verify replication with fsck
            fsck_proc = _nn_exec(f"hdfs fsck {HDFS_TARGET} -files -blocks -locations")
            fsck_text = fsck_proc.stdout or ""
            live_repl_m = re.search(r"Live_repl=(\d+)", fsck_text)
            live_repl = int(live_repl_m.group(1)) if live_repl_m else 0
            dn_ips = sorted(set(re.findall(r"DatanodeInfoWithStorage\[([0-9.]+:\d+)", fsck_text)))
            print(f"fsck: Live_repl={live_repl}, distinct_datanodes={len(dn_ips)} ({dn_ips})")

            # Kill datanode1 and IMMEDIATELY read back the file inside the Linux container
            # (avoiding Windows stdout line-ending/framing corruption during sha256 verification).
            _compose("kill", "datanode1")
            kill_ts = time.perf_counter()
            get_proc = _nn_exec(
                f"hdfs dfs -get -f {HDFS_TARGET} /tmp/failover.bin && sha256sum /tmp/failover.bin"
            )
            failover_read_seconds = round(time.perf_counter() - kill_ts, 3)
            sha_m = re.search(r"\b([0-9a-f]{64})\b", get_proc.stdout or "")
            failover_sha256 = sha_m.group(1) if sha_m else ""
            sha_match = failover_sha256 == source_sha256
            print(f"Immediate failover read: {failover_read_seconds}s, sha_match={sha_match}")

            # Wait for NameNode to detect datanode1 as dead (heartbeat interval=1s, recheck=5s)
            live_after, dead_after = live_before, dead_before
            while time.perf_counter() - kill_ts < 45:
                rep_after = _nn_exec("hdfs dfsadmin -report", check=False)
                live_after, dead_after = _parse_live_dead((rep_after.stdout or "") + (rep_after.stderr or ""))
                if live_after == 1 and dead_after == 1:
                    break
                time.sleep(2)
            dead_detection_seconds = round(time.perf_counter() - kill_ts, 3)
            print(f"Post-kill dfsadmin: live={live_after}, dead={dead_after} ({dead_detection_seconds}s)")

            payload = {
                "task_id": "E04",
                "scope": "single-host Docker Compose (1 NameNode + 2 DataNodes; survives DataNode crash, not physical host loss)",
                "hadoop_image": "apache/hadoop:3.4.1",
                "replication_factor": 2,
                "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "sample_source": sample_label,
                "sample_size_bytes": source_size,
                "source_sha256": source_sha256,
                "cluster_startup_seconds": startup_seconds,
                "live_datanodes_before_kill": live_before,
                "fsck_live_replicas": live_repl,
                "fsck_distinct_datanodes": len(dn_ips),
                "killed_node": "datanode1",
                "failover_read_seconds": failover_read_seconds,
                "failover_read_sha256": failover_sha256,
                "failover_sha256_match": sha_match,
                "live_datanodes_after_kill": live_after,
                "dead_datanodes_after_kill": dead_after,
                "dead_detection_seconds": dead_detection_seconds,
                "total_elapsed_seconds": round(time.perf_counter() - t_all, 3),
            }

            OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
            OUT_PATH.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
            print(f"Wrote {OUT_PATH.relative_to(REPO_ROOT)}")

            if not (live_repl == 2 and len(dn_ips) == 2 and sha_match and live_after == 1 and dead_after == 1):
                sys.exit(1)
        finally:
            print("Tearing down isolated HDFS drill stack...")
            _compose("down", "-v", "--remove-orphans", check=False)


if __name__ == "__main__":
    main()
