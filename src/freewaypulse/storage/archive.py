"""Immutable HDFS artifacts through Spark's existing Hadoop client (no new driver)."""
from datetime import datetime, timezone
from pathlib import PurePosixPath
from urllib.parse import urlsplit
import hashlib
import uuid
from .identity import Conflict, canonical, component, require


class HadoopArchive:
    def __init__(self, spark, root, dataset, max_rows=10000):
        parsed = urlsplit(root)
        require(parsed.scheme in {"hdfs", "file"} and not parsed.query and not parsed.fragment and "@" not in parsed.netloc,
                "Use a configured hdfs/file URI without credentials")
        require(parsed.path.startswith("/") and ".." not in PurePosixPath(parsed.path).parts, "Invalid storage root")
        component(dataset, "dataset_version", path=True)
        require(spark.conf.get("spark.sql.session.timeZone") == "UTC", "Storage Spark session must use UTC")
        self.spark, self.jvm = spark, spark._jvm
        self.root, self.max_rows = root.rstrip("/") + "/" + dataset, max_rows
        self.conf = spark.sparkContext._jsc.hadoopConfiguration()
        self.fs = self.path("").getFileSystem(self.conf)
        self.fc = self.jvm.org.apache.hadoop.fs.FileContext.getFileContext(self.jvm.java.net.URI(self.root), self.conf)

    def path(self, relative):
        require(isinstance(relative, str) and not relative.startswith("/") and "\\" not in relative and ".." not in PurePosixPath(relative).parts,
                "Path must stay inside the immutable dataset root")
        return self.jvm.org.apache.hadoop.fs.Path(self.root + ("/" + relative if relative else ""))

    def initialize(self):
        for zone in ("raw", "raw/weather", "metadata", "metadata/weather", "silver", "silver/weather", "quarantine",
                     "gold", "models", "manifests", "manifests/weather", "checkpoints", ".staging"):
            require(self.fs.mkdirs(self.path(zone)), "Cannot create zone " + zone)

    def _rename_new(self, source, target):
        options = self.spark.sparkContext._gateway.new_array(self.jvm.org.apache.hadoop.fs.Options.Rename, 1)
        options[0] = self.jvm.org.apache.hadoop.fs.Options.Rename.NONE
        self.fs.mkdirs(target.getParent())
        self.fc.rename(source, target, options)

    def read_bytes(self, relative):
        stream = self.fs.open(self.path(relative))
        try:
            return bytes(stream.readAllBytes())
        finally:
            stream.close()

    def put_bytes(self, relative, payload):
        require(isinstance(payload, bytes), "Raw payload must remain bytes")
        target = self.path(relative)
        if self.fs.exists(target):
            if self.read_bytes(relative) != payload:
                raise Conflict("Immutable artifact differs: " + relative)
            return self.inventory(relative)[0]
        temporary = self.path(".staging/blob-" + uuid.uuid4().hex)
        stream = self.fs.create(temporary, False)
        try:
            for offset in range(0, len(payload), 65536):
                stream.write(bytearray(payload[offset:offset + 65536]))
            stream.hsync()
        finally:
            stream.close()
        try:
            self._rename_new(temporary, target)
        except Exception:
            if not self.fs.exists(target) or self.read_bytes(relative) != payload:
                raise
        finally:
            # Only our randomly named staging object is removed, never published files.
            self.fs.delete(temporary, False)
        return self.inventory(relative)[0]

    def put_file(self, relative, source):
        # Bounded local helper; large source acquisition belongs to D03's chunked transfer.
        require(source.stat().st_size <= 64 * 1024 * 1024, "Use bounded acquisition chunks (64 MiB per file helper)")
        return self.put_bytes(relative, source.read_bytes())

    def inventory(self, relative=""):
        path = self.path(relative)
        require(self.fs.exists(path), "Missing HDFS artifact: " + relative)
        iterator = self.fs.listFiles(path, True)
        files = []
        while iterator.hasNext():
            status = iterator.next()
            stream = self.fs.open(status.getPath())
            try:
                checksum = self.jvm.org.apache.commons.codec.digest.DigestUtils.sha256Hex(stream)
            finally:
                stream.close()
            files.append({"uri": status.getPath().toString(), "bytes": int(status.getLen()), "sha256": checksum})
        return sorted(files, key=lambda f: f["uri"])

    def read_rows(self, relative):
        rows = self.spark.read.parquet(self.path(relative).toString()).limit(self.max_rows + 1).collect()
        require(len(rows) <= self.max_rows, "Run partition exceeds configured row budget; split bounded runs")
        def convert(value):
            if isinstance(value, datetime) and value.tzinfo is None:
                return value.replace(tzinfo=timezone.utc)
            if isinstance(value, dict):
                return {k: convert(v) for k, v in value.items()}
            if isinstance(value, list):
                return [convert(v) for v in value]
            return value
        return [convert(r.asDict(recursive=True)) for r in rows]

    def write_frame(self, relative, frame):
        expected = sorted(canonical(r) for r in self._frame_rows(frame))
        target = self.path(relative)
        if not self.fs.exists(target):
            stage = self.path(".staging/parquet-" + uuid.uuid4().hex)
            try:
                frame.write.mode("errorifexists").parquet(stage.toString())
                # Independently compare persisted values before the atomic directory publication.
                persisted = self.read_rows(stage.toString()[len(self.root) + 1:])
                require(sorted(canonical(r) for r in persisted) == expected, "Parquet round-trip mismatch")
                try:
                    self._rename_new(stage, target)
                except Exception:
                    if not self.fs.exists(target):
                        raise
            finally:
                self.fs.delete(stage, True)
        if sorted(canonical(r) for r in self.read_rows(relative)) != expected:
            raise Conflict("Immutable Parquet values differ: " + relative)
        return {"uri": target.toString(), "relative": relative, "row_count": len(expected), "files": self.inventory(relative)}

    def _frame_rows(self, frame):
        rows = frame.limit(self.max_rows + 1).collect()
        require(len(rows) <= self.max_rows, "Frame exceeds configured row budget")
        return [{k: (v.replace(tzinfo=timezone.utc) if isinstance(v, datetime) and v.tzinfo is None else v)
                 for k, v in r.asDict(recursive=True).items()} for r in rows]
