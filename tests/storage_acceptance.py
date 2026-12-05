"""Executed against real HDFS/MongoDB; no mocks, no acquired data."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timezone
import json
import multiprocessing
import os
from pathlib import Path
import time
import threading
import unittest

from freewaypulse.storage.identity import Conflict, StorageError, canonical, digest
from freewaypulse.storage.mongo import MongoStore
from freewaypulse.storage.archive import HadoopArchive
from freewaypulse.storage.service import StorageService, VerifiedRun
from freewaypulse.storage.query import ServingQueries
from freewaypulse.storage.schema import semantic_hash
from test_storage_identity import traffic, prediction
from pymongo import MongoClient

SPARK = None
CHECKS = []


def allocate_process(uri, database, dataset, output):
    with MongoClient(uri) as client:
        store = MongoStore(client[database], dataset)
        output.put([store.reserve("batch") for _ in range(8)])


class EvidenceCase(unittest.TestCase):
    def setUp(self):
        suffix = self._testMethodName.removeprefix("test_")[:30]
        self.dataset = os.environ["DATASET_VERSION"] + "-" + suffix
        self.client = MongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=10000)
        self.store = MongoStore(self.client[os.environ["MONGODB_DATABASE"]], self.dataset)
        self.store.create_indexes()
        self.archive = HadoopArchive(SPARK, os.environ["FREEWAYPULSE_ROOT"], self.dataset)
        self.service = StorageService(self.store, self.archive)
        self.values = []

    def tearDown(self):
        CHECKS.append({"check_id": self.id(), "assertions": self.values})
        self.client.close()

    def eq(self, actual, expected):
        self.values.append({"expected": expected, "actual": actual, "passed": actual == expected})
        self.assertEqual(actual, expected)

    def inputs(self, version="a"):
        return {"input_manifest_refs": ["synthetic://traffic/" + version], "metadata_version": "synthetic-metadata-v1",
                "decision_manifest_ref": "synthetic://decisions/" + version, "policy_version": "quality-v1"}

    def stage(self, run, rows=None, layer="stream", inputs=None, **kwargs):
        return self.service.prepare(run, layer, inputs or self.inputs(), rows or {"traffic_windows": [traffic(self.dataset)]},
                                    os.environ["P01_BASE_SHA"], **kwargs)


class MongoConcurrency(EvidenceCase):
    def test_conflicting_run_binding_race(self):
        inputs = self.inputs()
        generation = self.store.accept_inputs(inputs)
        barrier = threading.Barrier(8)
        def bind(index):
            barrier.wait(timeout=30)
            try:
                bound = self.store.bind_run("contended", "batch", inputs, generation,
                                            {"traffic_windows": digest(index % 2)}, {"traffic_windows": 1}, "fixture")
                return ("bound", int(bound["revision"]))
            except Conflict:
                return ("conflict", None)
        with ThreadPoolExecutor(max_workers=8) as pool:
            outcomes = list(pool.map(bind, range(8)))
        self.eq(sum(outcome[0] == "conflict" for outcome in outcomes), 4)
        self.eq(len({outcome[1] for outcome in outcomes if outcome[0] == "bound"}), 1)
        self.eq(self.store.runs.count_documents({"dataset_id": self.dataset, "kind": "run"}), 1)

    def test_atomic_allocations_across_processes(self):
        context = multiprocessing.get_context("spawn")
        queue = context.Queue()
        workers = [context.Process(target=allocate_process, args=(os.environ["MONGODB_URI"], os.environ["MONGODB_DATABASE"], self.dataset, queue)) for _ in range(4)]
        for worker in workers:
            worker.start()
        values = [value for _ in workers for value in queue.get(timeout=60)]
        for worker in workers:
            worker.join(timeout=30)
            self.eq(worker.exitcode, 0)
        self.eq(sorted(values), list(range(1, 33)))
        queue.close()

    def test_same_run_binding_races_and_gaps(self):
        inputs = self.inputs()
        def bind(_):
            generation = self.store.accept_inputs(inputs)
            return self.store.bind_run("same-run", "batch", inputs, generation, {"traffic_windows": "fixed"}, {"traffic_windows": 1}, "fixture")["revision"]
        with ThreadPoolExecutor(max_workers=16) as pool:
            revisions = list(pool.map(bind, range(32)))
        self.eq(len(set(revisions)), 1)
        self.eq(self.store.runs.count_documents({"kind": "run", "dataset_id": self.dataset}), 1)
        counter = self.store.runs.find_one({"_id": "counter|" + self.dataset + "|batch"})
        self.assertGreaterEqual(counter["next_revision"], revisions[0])
        discarded = self.store.reserve("batch")
        other = self.store.bind_run("other-run", "batch", inputs, self.store.accept_inputs(inputs), {}, {}, "fixture")
        self.assertGreater(other["revision"], discarded)
        with self.assertRaises(Conflict):
            self.store.bind_run("same-run", "batch", inputs, self.store.accept_inputs(inputs), {"traffic_windows": "changed"}, {"traffic_windows": 1}, "fixture")


class HdfsPublication(EvidenceCase):
    def test_spark_frame_adapter_and_output_budget(self):
        from freewaypulse.storage.schema import normalize, column_types
        row, _ = normalize("traffic_windows", traffic(self.dataset), self.dataset)
        schema = ", ".join(name + " " + kind for name, kind in column_types("traffic_windows").items())
        frame = SPARK.createDataFrame([row], schema)
        self.service.prepare_frames("spark-frame", "stream", self.inputs(), {"traffic_windows": frame}, os.environ["P01_BASE_SHA"])
        self.eq(self.service.publish("spark-frame")[0]["outcome"], "accepted")
        limited = StorageService(self.store, HadoopArchive(SPARK, os.environ["FREEWAYPULSE_ROOT"], self.dataset, max_rows=1))
        with self.assertRaises(StorageError):
            limited.prepare_frames("too-large", "stream", self.inputs(), {"traffic_windows": frame.union(frame)}, "fixture")
        self.eq(self.store.runs.count_documents({"_id": self.dataset + "|too-large"}), 0)

    def test_incomplete_and_crash_resume(self):
        with self.assertRaisesRegex(RuntimeError, "Injected"):
            self.stage("interrupted", failpoint="after_parquet")
        revision = self.store.manifest("interrupted")["revision"]
        with self.assertRaises(StorageError):
            self.service.publish("interrupted")
        self.eq(self.store.db.traffic_windows.count_documents({"dataset_id": self.dataset}), 0)
        self.stage("interrupted")
        self.eq(self.store.manifest("interrupted")["revision"], revision)
        self.eq([r["outcome"] for r in self.service.publish("interrupted")], ["accepted"])
        with self.assertRaisesRegex(RuntimeError, "Injected"):
            self.stage("manifest-interrupted", failpoint="before_mongo_complete")
        with self.assertRaises(StorageError):
            self.service.publish("manifest-interrupted")
        self.stage("manifest-interrupted")
        self.eq(self.store.manifest("manifest-interrupted")["status"], "complete")

    def test_partial_sink_crash_replay(self):
        rows = [traffic(self.dataset, "synthetic:detector:" + str(i)) for i in range(3)]
        self.stage("partial", {"traffic_windows": rows})
        with self.assertRaisesRegex(RuntimeError, "Injected"):
            self.service.publish("partial", fail_after=1)
        self.eq(self.store.db.traffic_windows.count_documents({"dataset_id": self.dataset}), 1)
        outcomes = self.service.publish("partial")
        self.eq(sorted(o["outcome"] for o in outcomes), ["accepted", "accepted", "retry"])
        self.eq(self.store.db.traffic_windows.count_documents({"dataset_id": self.dataset}), 3)

    def test_concurrent_publication_unique_insert_and_equal_conflict(self):
        self.stage("concurrent")
        verified = self.service.verify("concurrent")
        with ThreadPoolExecutor(max_workers=12) as pool:
            result = list(pool.map(lambda _: self.service.publish_verified(verified)[0]["outcome"], range(24)))
        self.eq(result.count("accepted"), 1)
        self.eq(result.count("retry"), 23)
        self.eq(self.store.db.traffic_windows.count_documents({"dataset_id": self.dataset}), 1)
        header = json.loads(verified.manifest_json)
        row = json.loads(verified.records[0][1])
        row["mean_speed_mph"] = 99.0
        actual_conflict_sha = semantic_hash("traffic_windows", row, self.dataset, self.inputs())[1]
        # Simulate a divergent sink worker under the same completed binding.
        self.eq(self.store.publish_record(header, "traffic_windows", row, actual_conflict_sha)["outcome"], "conflict")
        self.eq(self.store.db.traffic_windows.find_one({"dataset_id": self.dataset})["mean_speed_mph"], 50.0)
        corrupted = VerifiedRun(verified.manifest_json, (("traffic_windows", json.dumps(row), "different-semantic-digest"),))
        with self.assertRaises(StorageError):
            self.service.publish_verified(corrupted)

    def test_batch_precedence_pending_and_generation_race(self):
        self.stage("stream1")
        self.service.publish("stream1")
        key = self.store.db.traffic_windows.find_one({"dataset_id": self.dataset})["_id"]
        inputs2 = self.inputs("correction2")
        gen2 = self.store.accept_inputs(inputs2)
        self.store.mark_pending("traffic_windows", key, gen2)
        self.stage("batch2", {"traffic_windows": [traffic(self.dataset, speed=25.0)]}, layer="batch", inputs=inputs2)
        inputs3 = self.inputs("correction3")
        gen3 = self.store.accept_inputs(inputs3)
        self.store.mark_pending("traffic_windows", key, gen3)
        self.eq(self.service.publish("batch2")[0]["outcome"], "stale")
        self.eq(self.store.db.traffic_windows.find_one({"_id": key})["mean_speed_mph"], 50.0)
        self.eq(self.store.db.traffic_windows.find_one({"_id": key})["pending_correction"], True)
        self.stage("batch3", {"traffic_windows": [traffic(self.dataset, speed=20.0)]}, layer="batch", inputs=inputs3)
        verified = self.service.verify("batch3")
        inputs4 = self.inputs("correction4")
        gen4 = self.store.accept_inputs(inputs4)
        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(self.service.publish_verified, verified)] + [pool.submit(self.store.mark_pending, "traffic_windows", key, gen4) for _ in range(12)]
            for future in futures:
                future.result(timeout=60)
        selected = self.store.db.traffic_windows.find_one({"_id": key})
        self.eq(selected["pending_correction"], True)
        self.eq(self.store.db.system_status.find_one({"aggregate_key": key})["status"], "degraded")
        self.stage("batch4", {"traffic_windows": [traffic(self.dataset, speed=20.0)]}, layer="batch", inputs=inputs4)
        self.service.publish("batch4")
        self.store.mark_pending("traffic_windows", key, gen2)
        selected = self.store.db.traffic_windows.find_one({"_id": key})
        self.eq([selected["layer"], selected["mean_speed_mph"], selected["pending_correction"]], ["batch", 20.0, False])
        status = self.store.db.system_status.find_one({"aggregate_key": key})
        self.eq(status["status"], "healthy")
        self.eq(self.service.publish("stream1")[0]["outcome"], "stale")
        for index in range(3):
            self.stage("late-stream-" + str(index), {"traffic_windows": [traffic(self.dataset, speed=70.0)]}, inputs=inputs4)
        self.assertGreater(self.store.manifest("late-stream-2")["revision"], self.store.manifest("batch4")["revision"])
        self.eq(self.service.publish("late-stream-2")[0]["outcome"], "stale")
        with self.assertRaises(StorageError):
            self.stage("old-current", inputs=self.inputs())
        self.stage("historical", layer="batch", inputs=self.inputs(), historical=True)
        with self.assertRaises(StorageError):
            self.service.publish("historical")
        self.eq(self.store.db.traffic_windows.find_one({"_id": key})["mean_speed_mph"], 20.0)

    def test_tombstone_and_quality_queries(self):
        rows = [traffic(self.dataset, stamp="2026-11-01T08:00:00Z"), traffic(self.dataset, stamp="2026-11-01T08:05:00Z")]
        quality = {k: v for k, v in rows[0].items() if k in ("dataset_id", "entity_key", "window_start_utc", "window_end_utc", "policy_version", "coverage")}
        quality.update(expected_record_count=1, received_record_count=1, usable_speed_count=1, missing_record_count=0,
                       invalid_occupancy_count=0, suspicious_speed_count=0, incomplete_readings_count=0, conflicting_event_count=0)
        self.stage("initial", {"traffic_windows": rows, "quality_windows": [quality]})
        self.service.publish("initial")
        query = ServingQueries(self.store, limit=1)
        first = query.history("synthetic:detector:1", "2026-11-01T08:00:00Z", "2026-11-01T08:10:00Z")
        second = query.history("synthetic:detector:1", "2026-11-01T08:00:00Z", "2026-11-01T08:10:00Z", after=(first[0]["window_start_utc"], first[0]["_id"]))
        self.eq(len(first) + len(second), 2)
        self.assertNotEqual(first[0]["_id"], second[0]["_id"])
        self.eq(len(query.quality("synthetic:detector:1", "2026-11-01T08:00:00Z", "2026-11-01T08:10:00Z")), 1)
        self.stage("removed", {"traffic_windows": [rows[0]]}, layer="batch", inputs=self.inputs("removed"), removed_keys={"traffic_windows": [second[0]["_id"]]})
        self.service.publish("removed")
        current = query.current_conditions("2026-11-01T08:10:00Z")
        self.eq([current[0]["tombstone"], current[0]["traffic_state"], current[0]["mean_speed_mph"]], [True, "UNKNOWN", None])

    def test_immutable_predictions_and_objectives(self):
        onset = prediction()
        onset["dataset_version"] = self.dataset
        speed = {k: v for k, v in onset.items() if k not in ("onset_probability", "warning", "decision_threshold")}
        speed.update(prediction_objective="speed_15m", model_id="speed-fixture", prediction_mph=50.0,
                     target_interval_start_utc="2026-11-01T08:25:00Z", target_interval_end_utc="2026-11-01T08:30:00Z")
        evaluation = dict(onset, prediction_scope="evaluation:run1", evaluation_run_id="run1")
        self.stage("predictions1", {"predictions": [onset, speed, evaluation]})
        verified = self.service.verify("predictions1")
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(lambda _: self.service.publish_verified(verified), range(8)))
        self.eq(sum(row["outcome"] == "accepted" for result in results for row in result), 3)
        original = self.store.db.predictions.find_one({"prediction_objective": "onset_15m", "prediction_scope": "issued"})
        retry = dict(onset, run_id="audit-retry", generated_at_utc="2026-12-05T00:00:00Z", emission_delay_seconds=10)
        self.stage("predictions2", {"predictions": [retry]})
        self.eq(self.service.publish("predictions2")[0]["outcome"], "retry")
        self.eq(self.store.db.predictions.find_one({"_id": original["_id"]})["run_id"], original["run_id"])
        self.stage("predictions3", {"predictions": [dict(onset, onset_probability=0.8)]})
        with self.assertRaises(Conflict):
            self.service.publish("predictions3")
        self.eq(self.store.db.predictions.count_documents({"dataset_version": self.dataset}), 3)
        query = ServingQueries(self.store)
        self.eq(len(query.predictions(onset["detector_key"], "2026-11-01T08:00:00Z", "2026-11-01T09:00:00Z")), 2)
        self.eq(len(query.predictions(onset["detector_key"], "2026-11-01T08:00:00Z", "2026-11-01T09:00:00Z", scope="evaluation:run1")), 1)

    def test_raw_weather_model_layout_and_corruption_detection(self):
        self.archive.initialize()
        raw = b'station,valid,tmpf\nSYNTHETIC,2026-11-01T00:00:00Z,50\n'
        first = self.archive.put_bytes("raw/weather/source=iem_asos/station=SYNTHETIC/date=2026-11-01/fixture.csv", raw)
        self.eq(first["bytes"], len(raw))
        self.eq(self.archive.put_bytes("raw/weather/source=iem_asos/station=SYNTHETIC/date=2026-11-01/fixture.csv", raw)["sha256"], first["sha256"])
        with self.assertRaises(Conflict):
            self.archive.put_bytes("raw/weather/source=iem_asos/station=SYNTHETIC/date=2026-11-01/fixture.csv", b"changed")
        self.archive.put_bytes("models/synthetic-not-trained/fixture.bin", b"synthetic artifact; not an ML model")
        self.stage("integrity")
        inventory = self.service.backup_inventory("integrity")
        self.assertTrue(inventory["hdfs"])
        artifact = self.store.manifest("integrity")["artifacts"][0]
        target = next(f["uri"] for f in artifact["files"] if f["uri"].endswith(".parquet"))
        relative = target[len(self.archive.root) + 1:]
        # Explicit corruption of our synthetic test artifact only.
        stream = self.archive.fs.create(self.archive.path(relative), True)
        stream.write(bytearray(b"corrupted fixture"))
        stream.close()
        with self.assertRaises(StorageError):
            self.service.publish("integrity")

    def test_z_persist_snapshot(self):
        self.stage("persisted")
        self.service.publish("persisted")
        inventory = self.service.backup_inventory("persisted")
        self.values.append({"name": "persisted_hdfs_bytes", "value": sum(f["bytes"] for f in inventory["hdfs"]), "unit": "bytes"})
        Path(os.environ["P01_REPORT_DIR"], "persistence-reference.json").write_text(json.dumps({
            "dataset": self.dataset, "run_id": "persisted", "artifact_sha256": inventory["artifact_sha256"],
            "selected_key": self.store.db.traffic_windows.find_one({"dataset_id": self.dataset})["_id"]}, indent=2))


class PersistenceAfterRecreate(unittest.TestCase):
    def test_fresh_clients_and_recreated_services(self):
        reference = json.loads(Path(os.environ["P01_REPORT_DIR"], "persistence-reference.json").read_text())
        with MongoClient(os.environ["MONGODB_URI"]) as client:
            store = MongoStore(client[os.environ["MONGODB_DATABASE"]], reference["dataset"])
            archive = HadoopArchive(SPARK, os.environ["FREEWAYPULSE_ROOT"], reference["dataset"])
            service = StorageService(store, archive)
            self.assertEqual(store.manifest(reference["run_id"], complete=True)["artifact_sha256"], reference["artifact_sha256"])
            self.assertEqual(service.publish(reference["run_id"])[0]["outcome"], "retry")
            self.assertEqual(store.db.traffic_windows.find_one({"_id": reference["selected_key"]})["mean_speed_mph"], 50.0)


def main():
    global SPARK
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=["full", "restore"], default="full")
    args = parser.parse_args()
    from pyspark.sql import SparkSession
    SPARK = (SparkSession.builder.master("local[2]").appName("P01-real-storage-acceptance")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2")
             .config("spark.ui.enabled", "false").config("spark.hadoop.dfs.client.use.datanode.hostname", "true").getOrCreate())
    SPARK.sparkContext.setLogLevel("ERROR")
    suite = unittest.TestSuite()
    for case in ([PersistenceAfterRecreate] if args.phase == "restore" else [MongoConcurrency, HdfsPublication]):
        suite.addTests(unittest.defaultTestLoader.loadTestsFromTestCase(case))
    start = time.monotonic()
    try:
        result = unittest.TextTestRunner(verbosity=2).run(suite)
        report = {"task_id": "P01", "phase": args.phase, "status": "passed" if result.wasSuccessful() else "failed",
                  "tests_run": result.testsRun, "failed": len(result.failures), "errors": len(result.errors),
                  "checks": CHECKS, "elapsed_seconds": round(time.monotonic() - start, 3),
                  "failures": [{"test": str(test), "traceback": trace} for test, trace in result.failures + result.errors]}
        memory = Path("/sys/fs/cgroup/memory.peak")
        report["metrics"] = [{"name": "worker_cgroup_peak_memory", "value": int(memory.read_text()) if memory.exists() else None,
                              "unit": "bytes", "sample_count": 1 if memory.exists() else 0}]
        # No connection strings or authentication material in saved evidence.
        text = json.dumps(report, indent=2, default=str)
        text = text.replace(os.environ["MONGODB_URI"], "[REDACTED]").replace(os.environ.get("F02_MONGO_PASSWORD", "NO-SECRET"), "[REDACTED]")
        Path(os.environ["P01_REPORT_DIR"], "results-" + args.phase + ".json").write_text(text + "\n")
        return 0 if result.wasSuccessful() else 1
    finally:
        SPARK.stop()


if __name__ == "__main__":
    raise SystemExit(main())
