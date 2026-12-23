"""Validate config, stage or replay a completed bounded run, and publish safely."""
import argparse
from pathlib import Path
import json
import os
import sys
from .identity import loads, require, StorageError, digest, canonical
from .settings import StorageSettings


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        cfg = loads(args.config.read_text(encoding="utf-8"))
        require(isinstance(cfg, dict) and not (set(cfg) - {"action", "run_id", "layer", "inputs", "records", "removed_keys", "commit_sha", "historical", "report_dir"}), "Unknown publication settings")
        require(cfg.get("action") in {"stage", "publish", "stage-and-publish"}, "Invalid action")
        settings = StorageSettings.read()
        from pymongo import MongoClient
        from pyspark.sql import SparkSession
        from .mongo import MongoStore
        from .archive import HadoopArchive
        from .service import StorageService
        spark = (SparkSession.builder.appName("P01-publication").master(os.environ.get("SPARK_MASTER", "local[2]"))
                 .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "2"))
                 .config("spark.hadoop.dfs.client.use.datanode.hostname", "true").getOrCreate())
        try:
            with MongoClient(settings.mongodb_uri, serverSelectionTimeoutMS=10000) as client:
                store = MongoStore(client[settings.database], settings.dataset)
                store.create_indexes()
                service = StorageService(store, HadoopArchive(spark, settings.root, settings.dataset, settings.max_rows))
                if cfg["action"] != "publish":
                    service.prepare(cfg["run_id"], cfg["layer"], cfg["inputs"], cfg["records"], cfg["commit_sha"],
                                    removed_keys=cfg.get("removed_keys"), historical=cfg.get("historical", False))
                outcomes = service.publish(cfg["run_id"]) if cfg["action"] != "stage" else []
                report = {"task_id": "P01", "run_id": cfg["run_id"], "status": "passed", "config_sha256": digest(cfg),
                          "outcomes": outcomes, "limitations": ["Per-key publication; no cross-document transaction."]}
                if cfg.get("report_dir"):
                    output = Path(cfg["report_dir"])
                    output.mkdir(parents=True, exist_ok=True)
                    target = output / (cfg["action"] + ".json")
                    require(not target.exists(), "Report already exists; use a new evidence directory")
                    target.write_bytes(canonical(report) + b"\n")
                print(json.dumps(report))
        finally:
            spark.stop()
        return 0
    except Exception as error:
        # Driver errors may echo URIs; never put runtime credentials in output.
        print(json.dumps({"status": "failed", "error_type": type(error).__name__,
                          "error": str(error) if isinstance(error, StorageError) else "Operation failed; inspect private service logs"}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
