"""Bounded component acceptance; does not implement PORTAL processing/P01."""
import hashlib
import importlib.metadata as metadata
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import time
import urllib.request
from urllib.parse import quote_plus


def equal(actual, expected):
    if actual != expected:
        raise AssertionError(f"expected {expected!r}, actual {actual!r}")
    return actual


def main():
    out = Path(os.environ["F02_REPORT_DIR"])
    run = os.environ["F02_RUN_ID"]
    checks = []
    versions = {"python": platform.python_version(), "packages": {
        name: metadata.version(name) for name in
        ("pyspark", "graphframes-py", "pymongo", "streamlit", "confluent-kafka", "pyarrow")}}
    versions["maven"] = json.loads(Path("/opt/freewaypulse/maven.json").read_text())
    versions["jars_sha256"] = {p.name: hashlib.sha256(p.read_bytes()).hexdigest()
                              for p in sorted(Path("/opt/freewaypulse/jars").glob("*.jar"))}
    versions["python_resolved"] = Path("/opt/freewaypulse/python-resolved.txt").read_text().splitlines()

    def check(name, expected, action):
        start = time.monotonic()
        try:
            actual = action()
            equal(actual, expected)
            row = {"check_id": name, "expected": expected, "actual": actual, "passed": True}
        except Exception as error:
            message = str(error).replace(os.environ["F02_MONGO_PASSWORD"], "[REDACTED]")
            row = {"check_id": name, "expected": expected, "actual": {"error": message}, "passed": False}
        row["elapsed_seconds"] = round(time.monotonic() - start, 3)
        checks.append(row)
        print(json.dumps(row), flush=True)

    spark = None
    try:
        from pyspark.sql import SparkSession
        jars = ",".join(str(p) for p in sorted(Path("/opt/freewaypulse/jars").glob("*.jar")))
        spark = (SparkSession.builder.master(os.environ["F02_SPARK_MASTER"])
                 .appName("F02-component-smoke")
                 .config("spark.jars", jars)
                 .config("spark.driver.memory", os.environ["F02_DRIVER_MEMORY"])
                 .config("spark.sql.shuffle.partitions", os.environ["SPARK_SHUFFLE_PARTITIONS"])
                 .config("spark.ui.enabled", "false")
                 .config("spark.sql.session.timeZone", "UTC")
                 .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
                 .getOrCreate())
        spark.sparkContext.setLogLevel("WARN")
        jvm = spark._jvm
        versions.update({"spark": spark.version, "scala": jvm.scala.util.Properties.versionNumberString(),
                         "java": jvm.java.lang.System.getProperty("java.version"),
                         "hadoop_client": jvm.org.apache.hadoop.util.VersionInfo.getVersion()})
        check("compatible_spark_jvm_scala", True, lambda: (
            spark.version == "3.5.7" and versions["scala"].startswith("2.12.")
            and versions["java"].startswith("17.") and sys.version_info[:2] == (3, 11)))

        def rejects_version():
            try:
                equal(spark.version, "0.0.0-intentionally-wrong")
            except AssertionError:
                return True
            return False
        check("mismatched_version_rejected", True, rejects_version)
        fixture = [(1, 62.0), (2, 25.0), (3, None)]
        frame = spark.createDataFrame(fixture, "id long, speed double")
        expected = [[i, speed] for i, speed in fixture]

        def kafka_roundtrip():
            from confluent_kafka.admin import AdminClient, NewTopic
            from pyspark.sql.functions import col, from_json
            topic = "f02-" + run
            endpoint = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
            admin = AdminClient({"bootstrap.servers": endpoint})
            tasks = admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
            tasks[topic].result(timeout=30)
            payload = [(str(i), json.dumps({"id": i, "speed": speed})) for i, speed in fixture]
            spark.createDataFrame(payload, "key string, value string").write.format("kafka").option(
                "kafka.bootstrap.servers", endpoint).option("topic", topic).save()
            stream = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", endpoint)
                      .option("subscribe", topic).option("startingOffsets", "earliest")
                      .option("failOnDataLoss", "true").load())
            parsed = stream.select(from_json(col("value").cast("string"), frame.schema).alias("row")).select("row.*")
            query = (parsed.writeStream.format("memory").queryName("f02_kafka")
                     .option("checkpointLocation", "/tmp/f02-kafka-checkpoint")
                     .trigger(availableNow=True).start())
            try:
                if not query.awaitTermination(120):
                    raise TimeoutError("Kafka availableNow query did not finish")
                out.joinpath("kafka-progress.json").write_text(json.dumps(query.recentProgress, indent=2))
                return [list(r) for r in spark.table("f02_kafka").orderBy("id").collect()]
            finally:
                if query.isActive:
                    query.stop()
        check("spark_kafka_streaming_roundtrip", expected, kafka_roundtrip)

        def hdfs_roundtrip():
            uri = os.environ["F02_HDFS_URI"] + "/f02/" + run + "/rows"
            frame.write.mode("errorifexists").parquet(uri)
            return [list(r) for r in spark.read.parquet(uri).orderBy("id").collect()]
        check("hdfs_parquet_roundtrip_null_preserved", expected, hdfs_roundtrip)

        def graph():
            from graphframes import GraphFrame
            vertices = spark.createDataFrame([("a",), ("b",), ("c",)], "id string")
            edges = spark.createDataFrame([("a", "b"), ("b", "c")], "src string, dst string")
            g = GraphFrame(vertices, edges)
            paths = g.bfs("id = 'a'", "id = 'c'", maxPathLength=2).collect()
            return {"vertices": g.vertices.count(), "edges": g.edges.count(),
                    "path": [[r["from"]["id"], r["to"]["id"]] for r in paths],
                    "in_degrees": [list(r) for r in g.inDegrees.orderBy("id").collect()]}
        check("graphframes_synthetic_directed_graph", {"vertices": 3, "edges": 2,
              "path": [["a", "c"]], "in_degrees": [["b", 1], ["c", 1]]}, graph)
    except Exception as error:
        check("spark_startup", "Spark initialized", lambda: (_ for _ in ()).throw(error))
    finally:
        if spark is not None:
            spark.stop()

    def mongo():
        from pymongo import MongoClient
        from pymongo.errors import OperationFailure, WriteError
        uri = "mongodb://" + quote_plus(os.environ["F02_MONGO_USER"]) + ":" + quote_plus(
            os.environ["F02_MONGO_PASSWORD"]) + "@mongo:27017/?authSource=admin"
        with MongoClient(uri, serverSelectionTimeoutMS=10000) as client:
            versions["mongodb_server"] = client.server_info()["version"]
            db = client["f02_" + run.replace("-", "_")]
            col = db.create_collection("component_fixture", validator={"$jsonSchema": {
                "bsonType": "object", "required": ["revision", "speed"], "properties": {
                    "revision": {"bsonType": "int"}, "speed": {"bsonType": "double"}}}})
            for _ in range(2):
                col.update_one({"_id": "fixture"}, {"$setOnInsert": {"revision": 1, "speed": 62.0}}, upsert=True)
            updated = col.update_one({"_id": "fixture", "revision": {"$lt": 2}}, {"$set": {"revision": 2, "speed": 25.0}})
            stale = col.update_one({"_id": "fixture", "revision": {"$lt": 1}}, {"$set": {"revision": 1, "speed": 99.0}})
            rejected = False
            try:
                col.insert_one({"_id": "invalid", "revision": "bad", "speed": "fast"})
            except WriteError as error:
                rejected = error.code == 121
            denied = False
            with MongoClient("mongodb://mongo:27017", serverSelectionTimeoutMS=10000) as anonymous:
                try:
                    anonymous[db.name].component_fixture.find_one()
                except OperationFailure as error:
                    denied = error.code == 13
            return {"documents": col.count_documents({}), "selected": col.find_one({"_id": "fixture"}),
                    "modified": updated.modified_count, "stale_modified": stale.modified_count,
                    "invalid_schema_rejected": rejected, "anonymous_read_denied": denied}
    check("mongo_retry_conditional_update_schema_auth", {"documents": 1,
          "selected": {"_id": "fixture", "revision": 2, "speed": 25.0}, "modified": 1,
          "stale_modified": 0, "invalid_schema_rejected": True, "anonymous_read_denied": True}, mongo)

    def dashboard_runtime():
        app = Path("/tmp/f02_streamlit.py")
        app.write_text("import streamlit as st\nst.write('F02 synthetic component check')\n")
        with open("/tmp/f02-streamlit.log", "w") as log:
            proc = subprocess.Popen([sys.executable, "-m", "streamlit", "run", str(app),
                                     "--server.headless=true", "--server.address=127.0.0.1",
                                     "--server.port=18501", "--browser.gatherUsageStats=false"], stdout=log, stderr=log)
            try:
                for _ in range(30):
                    if proc.poll() is not None:
                        raise RuntimeError("Streamlit exited before becoming healthy")
                    try:
                        with urllib.request.urlopen("http://127.0.0.1:18501/_stcore/health", timeout=1) as response:
                            return response.read().decode()
                    except OSError:
                        time.sleep(1)
                raise TimeoutError("Streamlit health timed out")
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
    check("streamlit_headless_health", "ok", dashboard_runtime)
    peak = Path("/sys/fs/cgroup/memory.peak")
    report = {"status": "passed" if checks and all(c["passed"] for c in checks) else "failed",
              "checks": checks, "versions": versions,
              "metrics": [{"name": "worker_cgroup_peak_memory", "value": int(peak.read_text()) if peak.exists() else None,
                           "unit": "bytes", "sample_count": 1 if peak.exists() else 0}]}
    out.joinpath("results.json").write_text(json.dumps(report, indent=2) + "\n")
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
