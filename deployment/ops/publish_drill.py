"""Run P01 publication against real HDFS/MongoDB from a disposable Kubernetes Job."""

import json
import os
from urllib.parse import quote

from pymongo import MongoClient
from pyspark.sql import SparkSession

from freewaypulse.storage.archive import HadoopArchive
from freewaypulse.storage.mongo import MongoStore
from freewaypulse.storage.service import StorageService


def rows(dataset, speed):
    return {"traffic_windows": [
        {"dataset_id": dataset, "entity_key": f"synthetic:detector:{i}",
         "window_start_utc": "2026-11-01T08:00:00Z", "window_end_utc": "2026-11-01T08:05:00Z",
         "mean_speed_mph": speed, "mean_occupancy_pct": 10.0, "expected_detector_count": 1,
         "received_detector_count": 1, "usable_speed_count": 1, "coverage": 1.0,
         "traffic_state": "MODERATE", "persistent_congestion": False, "policy_version": "quality-v1"}
        for i in range(3)
    ]}


def publish(db, spark, dataset, crash):
    store = MongoStore(db, dataset)
    store.create_indexes()
    service = StorageService(store, HadoopArchive(spark, os.environ["FREEWAYPULSE_ROOT"], dataset))
    for layer, speed in (("stream", 50.0), ("batch", 48.0)):
        inputs = {"input_manifest_refs": ["synthetic://operations/" + layer],
                  "metadata_version": "synthetic-v1", "decision_manifest_ref": "synthetic://ops/decisions",
                  "policy_version": "quality-v1"}
        if store.runs.find_one({"_id": f"{dataset}|{layer}"}) is None:
            service.prepare(layer, layer, inputs, rows(dataset, speed), os.environ["FP_BASE_SHA"])
        if layer == "batch" and crash:
            try:
                service.publish(layer, fail_after=1)
            except RuntimeError as exc:
                if "Injected" not in str(exc):
                    raise
                selected = db.traffic_windows.count_documents({"dataset_id": dataset, "layer": "batch"})
                if selected != 1:
                    raise RuntimeError(f"Expected one committed batch row before exit, got {selected}")
                print(json.dumps({"fault": "publication_worker_exit", "committed_batch_rows": selected}), flush=True)
                os._exit(42)
            raise RuntimeError("P01 failure point did not fire")
        outcomes = [row["outcome"] for row in service.publish(layer)]
        if layer == "batch" and dataset.endswith("-interrupted"):
            if sorted(outcomes) != ["accepted", "accepted", "retry"]:
                raise RuntimeError(f"Expected exactly one already committed retry: {outcomes}")
    stale = [result["outcome"] for result in service.publish("stream")]
    if stale != ["stale"] * 3:
        raise RuntimeError(f"Unexpected stale replay outcomes: {stale}")
    fields = {"_id": 0, "entity_key": 1, "mean_speed_mph": 1, "layer": 1}
    return list(db.traffic_windows.find({"dataset_id": dataset}, fields).sort("entity_key"))


def main():
    user = quote(os.environ["MONGO_OP_USER"], safe="")
    password = quote(os.environ["MONGO_OP_PASSWORD"], safe="")
    mongo = f"mongodb://{user}:{password}@freewaypulse-mongo:27017/?authSource=admin"
    spark = (SparkSession.builder.master("local[2]").appName("freewaypulse-ops-p01")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with MongoClient(mongo, serverSelectionTimeoutMS=10000) as client:
            run = os.environ["FP_OP_RUN"]
            db = client["fp_ops_" + run]
            baseline = publish(db, spark, f"ops-{run}-baseline", crash=False)
            prior = db.ops_attempts.find_one_and_update(
                {"_id": "interrupted"}, {"$inc": {"started": 1}}, upsert=True
            )
            actual = publish(db, spark, f"ops-{run}-interrupted", crash=prior is None)
            expected = [{"entity_key": f"synthetic:detector:{i}", "mean_speed_mph": 48.0, "layer": "batch"}
                        for i in range(3)]
            if actual != expected or baseline != expected:
                raise RuntimeError("Recovered results differ from the independent expected rows")
            print("OPS_RESULT " + json.dumps({
                "expected": expected, "baseline": baseline, "recovered": actual,
                "stale_stream_outcomes": ["stale"] * 3, "duplicates": 0,
            }), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
