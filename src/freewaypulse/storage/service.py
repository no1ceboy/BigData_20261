"""HDFS completion gate and a bounded, restartable MongoDB publication API."""
from dataclasses import dataclass
from datetime import datetime, timezone
import json
from .identity import Conflict, StorageError, canonical, digest, require
from .schema import column_types, normalize, semantic_hash, TIME_FIELDS


@dataclass(frozen=True)
class VerifiedRun:
    """Immutable result of validating a completed artifact set; not a DB transaction."""
    manifest_json: str
    records: tuple  # (collection, serialized row, verified semantic digest)


class StorageService:
    def __init__(self, store, archive):
        self.store, self.archive = store, archive
        self.dataset = store.dataset

    def _normalize(self, collection, row, inputs):
        row = dict(row)
        if collection == "predictions":
            # A union Parquet schema has null columns for the other objective.
            fields = ("prediction_mph",) if row["prediction_objective"] == "onset_15m" else ("onset_probability", "warning", "decision_threshold")
            for name in fields:
                if name in row and row[name] is None:
                    del row[name]
        return semantic_hash(collection, row, self.dataset, inputs)

    def prepare_frames(self, run_id, layer, inputs, frames, commit_sha, **options):
        """Spark-owner adapter; bounded collection is explicit, never silently truncated."""
        grouped = {}
        for collection, frame in frames.items():
            rows = self.archive._frame_rows(frame)
            if collection != "predictions":
                for row in rows:
                    for field in ("layer", "revision", "run_id", "updated_at_utc"):
                        if row.get(field) is None:
                            row.pop(field, None)
            if collection == "predictions":
                for row in rows:
                    excluded = ("prediction_mph",) if row["prediction_objective"] == "onset_15m" else ("onset_probability", "warning", "decision_threshold")
                    for field in excluded:
                        if row.get(field) is None:
                            row.pop(field, None)
            grouped[collection] = rows
        return self.prepare(run_id, layer, inputs, grouped, commit_sha, **options)

    def _summarize(self, grouped, inputs):
        hashes, counts, normalized = {}, {}, {}
        require(sum(len(rows) for rows in grouped.values()) <= self.archive.max_rows, "Run exceeds row budget; split bounded runs")
        for collection, rows in grouped.items():
            require(rows, "Do not publish an empty product; declare removed keys as tombstones")
            result = [self._normalize(collection, row, inputs) for row in rows]
            keys = [row["_id"] for row, _ in result]
            require(len(keys) == len(set(keys)), "Duplicate output key inside run")
            hashes[collection] = digest(sorted((row["_id"], checksum) for row, checksum in result))
            counts[collection], normalized[collection] = len(result), result
        require(hashes, "Empty run")
        return hashes, counts, normalized

    def tombstone(self, collection, key):
        old = self.store.db[collection].find_one({"_id": key, "dataset_id": self.dataset, "kind": "aggregate"})
        require(old is not None, "Removed key has no previously selected aggregate")
        fields = column_types(collection)
        row = {k: old[k] for k in fields if k in old and k not in {"layer", "revision", "run_id", "updated_at_utc"}}
        row["tombstone"] = True
        for k, kind in fields.items():
            if kind == "double" or k.startswith("expected_") or k == "missing_record_count" or k == "persistent_congestion":
                row[k] = None
            elif kind == "long" and k not in {"window_seconds", "revision"}:
                row[k] = 0
        if collection == "traffic_windows":
            row["traffic_state"] = "UNKNOWN"
        return row

    def prepare(self, run_id, layer, inputs, grouped, commit_sha, *, generation=None, removed_keys=None, historical=False, failpoint=None):
        """Stage bounded owner-supplied gold records; never recompute model predictions."""
        require(type(historical) is bool, "historical must be boolean")
        grouped = {name: list(rows) for name, rows in grouped.items()}
        for collection, keys in (removed_keys or {}).items():
            require(layer == "batch" and collection in ("traffic_windows", "quality_windows"), "Only a batch may remove aggregate keys")
            grouped.setdefault(collection, []).extend(self.tombstone(collection, key) for key in keys)
        # Explicit user inputs must reject mixed objectives; union null handling is readback-only.
        for collection, rows in grouped.items():
            for row in rows:
                normalize(collection, row, self.dataset)
                if collection != "predictions":
                    require(row["policy_version"] == inputs["policy_version"], "Policy differs from frozen manifest")
                    require(row.get("layer", layer) == layer and row.get("run_id", run_id) == run_id, "Aggregate run/layer mismatch")
        hashes, counts, records = self._summarize(grouped, inputs)
        generation = generation if generation is not None else self.store.accept_inputs(inputs)
        manifest = self.store.bind_run(run_id, layer, inputs, generation, hashes, counts, commit_sha, historical)
        self.archive.initialize()
        binding = {k: manifest[k] for k in ("run_id", "binding_sha256", "revision", "input_generation", "semantic_output_hashes", "row_counts")}
        self.archive.put_bytes("manifests/" + run_id + ".pending.json", canonical(binding))
        artifacts = []
        for collection, items in records.items():
            by_date = {}
            for row, _ in items:
                if collection != "predictions":
                    require("revision" not in row or row["revision"] == manifest["revision"], "Revision differs from binding")
                    row.update(layer=layer, revision=int(manifest["revision"]), run_id=run_id)
                    row.setdefault("updated_at_utc", manifest["started_at_utc"])
                stamp = row["issuance_time_utc"] if collection == "predictions" else row["window_start_utc"]
                by_date.setdefault(stamp.date().isoformat(), []).append(row)
            for date, values in sorted(by_date.items()):
                relative = "gold/" + collection + "/event_date=" + date + "/run_id=" + run_id
                if self.archive.fs.exists(self.archive.path(relative)):
                    # Stable retry reuses original physical values/audit fields, never overwrites.
                    existing = self.archive.read_rows(relative)
                    expected_part, _, _ = self._summarize({collection: values}, inputs)
                    actual_part, _, _ = self._summarize({collection: existing}, inputs)
                    require(expected_part == actual_part, "Existing immutable output differs")
                    artifact = {"uri": self.archive.path(relative).toString(), "relative": relative,
                                "row_count": len(existing), "files": self.archive.inventory(relative)}
                else:
                    schema = ", ".join(name + " " + kind for name, kind in column_types(collection).items())
                    artifact = self.archive.write_frame(relative, self.archive.spark.createDataFrame(values, schema))
                artifact["collection"] = collection
                artifacts.append(artifact)
        if failpoint == "after_parquet":
            raise RuntimeError("Injected crash after immutable Parquet, before completion")
        self._validate_artifacts(manifest, artifacts)
        self.archive.put_bytes("manifests/" + run_id + ".json", canonical({**binding, "artifacts": artifacts}))
        if failpoint == "before_mongo_complete":
            raise RuntimeError("Injected crash after HDFS manifest, before Mongo completion")
        return self.store.complete(run_id, artifacts)

    def _validate_artifacts(self, manifest, artifacts):
        inputs = json.loads(manifest["frozen_json"])["inputs"]
        grouped = {}
        for artifact in artifacts:
            require(self.archive.path(artifact["relative"]).toString() == artifact["uri"], "Artifact root mismatch")
            require(self.archive.inventory(artifact["relative"]) == artifact["files"], "Physical artifact checksum differs")
            rows = self.archive.read_rows(artifact["relative"])
            require(len(rows) == artifact["row_count"], "Physical row count differs")
            for row in rows:
                if artifact["collection"] != "predictions":
                    require(row["layer"] == manifest["layer"] and row["revision"] == manifest["revision"]
                            and row["run_id"] == manifest["run_id"], "Persisted publication binding mismatch")
            grouped.setdefault(artifact["collection"], []).extend(rows)
        hashes, counts, normalized = self._summarize(grouped, inputs)
        require(hashes == manifest["semantic_output_hashes"] and counts == manifest["row_counts"], "Frozen output hashes/counts differ")
        return normalized

    def verify(self, run_id):
        manifest = self.store.manifest(run_id, complete=True)
        binding = {k: manifest[k] for k in ("run_id", "binding_sha256", "revision", "input_generation", "semantic_output_hashes", "row_counts")}
        require(self.archive.read_bytes("manifests/" + run_id + ".json") == canonical({**binding, "artifacts": manifest["artifacts"]}), "Completion manifest differs")
        normalized = self._validate_artifacts(manifest, manifest["artifacts"])
        header = {k: manifest[k] for k in ("run_id", "binding_sha256", "artifact_sha256")}
        records = tuple((name, canonical(row).decode(), checksum) for name in sorted(normalized)
                        for row, checksum in sorted(normalized[name], key=lambda item: item[0]["_id"]))
        return VerifiedRun(canonical(header).decode(), records)

    def publish_verified(self, verified, fail_after=None):
        manifest = json.loads(verified.manifest_json)
        current = self.store.manifest(manifest["run_id"], complete=True)
        require(current["binding_sha256"] == manifest["binding_sha256"] and current["artifact_sha256"] == manifest["artifact_sha256"], "Verified binding changed")
        grouped = {}
        for name, raw, checksum in verified.records:
            row = json.loads(raw)
            actual_row, actual_sha = self._normalize(name, row, json.loads(current["frozen_json"])["inputs"])
            require(actual_sha == checksum, "Verified record checksum differs")
            grouped.setdefault(name, []).append(actual_row)
        hashes, counts, _ = self._summarize(grouped, json.loads(current["frozen_json"])["inputs"])
        require(hashes == current["semantic_output_hashes"] and counts == current["row_counts"], "Verified run membership differs")
        outcomes = []
        for index, (collection, raw, checksum) in enumerate(verified.records):
            row = json.loads(raw)
            for field in TIME_FIELDS & row.keys():
                from .identity import utc
                row[field] = utc(row[field])
            result = self.store.publish_record(manifest, collection, row, checksum)
            outcomes.append(result)
            if result["outcome"] == "conflict":
                raise Conflict("Publication payload conflict for " + row["_id"])
            if fail_after is not None and index + 1 == fail_after:
                raise RuntimeError("Injected crash during partial sink publication")
        return outcomes

    def publish(self, run_id, fail_after=None):
        return self.publish_verified(self.verify(run_id), fail_after)

    def backup_inventory(self, run_id):
        manifest = self.store.manifest(run_id, complete=True)
        return {"dataset_version": self.dataset, "run_id": run_id,
                "artifact_sha256": manifest["artifact_sha256"], "hdfs": self.archive.inventory(),
                "mongo_collections": {name: self.store.db[name].index_information() for name in
                                      ("traffic_windows", "quality_windows", "predictions", "system_status", "run_manifests")},
                "limitations": ["Inventory is not a backup or a verified restore; P03 owns consistent backup/restore.",
                                "Include model, metadata, raw data, checkpoints and Kafka offsets in P03's recovery point."]}
