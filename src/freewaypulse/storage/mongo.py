"""MongoDB single-document CAS, immutable run bindings and publication audit."""
from datetime import datetime, timezone
import json
from bson.codec_options import CodecOptions
from bson.int64 import Int64
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError
from .identity import Conflict, StorageError, canonical, component, digest, integer, require


def now():
    return datetime.now(timezone.utc)


class MongoStore:
    def __init__(self, database, dataset):
        self.dataset = component(dataset, "dataset_version", path=True)
        self.db = database.with_options(codec_options=CodecOptions(tz_aware=True, tzinfo=timezone.utc))
        self.runs = self.db.run_manifests

    def create_indexes(self):
        self.runs.create_index([("dataset_id", 1), ("run_id", 1)], unique=True,
                               partialFilterExpression={"kind": "run"}, name="run_binding")
        for name in ("traffic_windows", "quality_windows"):
            self.db[name].create_index([("dataset_id", 1), ("entity_key", 1), ("window_start_utc", 1), ("_id", 1)], name="entity_history")
            self.db[name].create_index([("dataset_id", 1), ("window_start_utc", -1)], name="current_time")
        self.db.predictions.create_index([("dataset_version", 1), ("prediction_scope", 1), ("detector_key", 1), ("issuance_time_utc", 1), ("_id", 1)], name="issued_and_evaluation")
        self.db.system_status.create_index([("dataset_id", 1), ("component", 1)], name="component_status")

    def reserve(self, layer):
        require(layer in ("stream", "batch", "input_generation"), "Unknown counter")
        key = "counter|" + self.dataset + "|" + layer
        try:
            self.runs.update_one({"_id": key}, {"$setOnInsert": {"kind": "counter", "dataset_id": self.dataset, "next_revision": Int64(0)}}, upsert=True)
        except DuplicateKeyError:
            pass
        doc = self.runs.find_one_and_update({"_id": key}, {"$inc": {"next_revision": Int64(1)}}, return_document=ReturnDocument.AFTER)
        return int(doc["next_revision"])

    def accept_inputs(self, inputs):
        require(isinstance(inputs, dict), "Frozen inputs must be an object")
        require(not (set(inputs) - {"metadata_version", "decision_manifest_ref", "policy_version", "input_manifest_refs",
                                   "weather_manifest_ref", "model_manifest_ref", "availability_policy_version"}), "Unknown frozen-input fields")
        for field in ("metadata_version", "decision_manifest_ref", "policy_version"):
            component(inputs.get(field), field)
        for field in ("weather_manifest_ref", "model_manifest_ref", "availability_policy_version"):
            require(field not in inputs or inputs[field] is None or (isinstance(inputs[field], str) and inputs[field]), "Invalid optional manifest reference")
        refs = inputs.get("input_manifest_refs")
        require(isinstance(refs, list) and refs and all(isinstance(r, str) and r for r in refs), "Input manifests required")
        fingerprint = digest(inputs)
        key = "inputs|" + self.dataset + "|" + fingerprint
        old = self.runs.find_one({"_id": key})
        if old is None:
            reserved = self.reserve("input_generation")
            try:
                self.runs.insert_one({"_id": key, "kind": "inputs", "dataset_id": self.dataset,
                                       "input_generation": Int64(reserved), "fingerprint": fingerprint,
                                       "frozen_json": canonical(inputs).decode()})
            except DuplicateKeyError:
                pass
            old = self.runs.find_one({"_id": key})
        generation = int(old["input_generation"])
        for _ in range(100):
            try:
                self.runs.update_one({"_id": "head|" + self.dataset}, {"$max": {"input_generation": Int64(generation)},
                                     "$setOnInsert": {"kind": "head", "dataset_id": self.dataset}}, upsert=True)
                break
            except DuplicateKeyError:
                continue
        else:
            raise StorageError("Input-head contention exceeded retry budget")
        return generation

    def bind_run(self, run_id, layer, inputs, generation, semantic_hashes, row_counts, commit_sha, historical=False):
        component(run_id, "run_id", path=True)
        require(layer in ("stream", "batch"), "Invalid layer")
        generation = integer(generation, "input_generation", 1)
        accepted = self.runs.find_one({"_id": "inputs|" + self.dataset + "|" + digest(inputs)})
        require(accepted is not None and accepted["input_generation"] == generation, "Inputs/generation are not accepted")
        frozen = {"inputs": inputs, "layer": layer, "input_generation": generation,
                  "semantic_output_hashes": semantic_hashes, "row_counts": row_counts, "historical": historical}
        fingerprint = digest(frozen)
        key = self.dataset + "|" + run_id
        old = self.runs.find_one({"_id": key})
        if old is None:
            head = self.runs.find_one({"_id": "head|" + self.dataset})
            require(historical or generation == head["input_generation"], "Older inputs require an explicitly historical run")
            revision = self.reserve(layer)
            doc = {"_id": key, "kind": "run", "dataset_id": self.dataset, "run_id": run_id, "layer": layer,
                   "revision": Int64(revision), "input_generation": Int64(generation), "status": "pending",
                   **inputs, "frozen_json": canonical(frozen).decode(), "binding_sha256": fingerprint,
                   "semantic_output_hashes": semantic_hashes, "row_counts": row_counts, "historical": historical,
                   "commit_sha": component(commit_sha, "commit_sha"), "started_at_utc": now(),
                   "completed_at_utc": None, "output_refs": []}
            # Frozen input keys cannot inject control fields.
            require(not (set(inputs) & {"_id", "kind", "dataset_id", "run_id", "layer", "revision", "status", "input_generation",
                                               "frozen_json", "binding_sha256", "semantic_output_hashes", "row_counts", "historical", "commit_sha"}), "Reserved manifest fields")
            try:
                self.runs.insert_one(doc)
            except DuplicateKeyError:
                pass
            old = self.runs.find_one({"_id": key})
        if old["binding_sha256"] != fingerprint:
            raise Conflict("Run is already bound to different inputs/outputs")
        require(old["status"] != "failed", "Failed run requires a new run ID")
        return old

    def manifest(self, run_id, complete=False):
        doc = self.runs.find_one({"_id": self.dataset + "|" + component(run_id, "run_id", path=True), "kind": "run"})
        require(doc is not None, "Unknown run")
        require(not complete or doc["status"] == "complete", "Incomplete/failed run cannot publish")
        return doc

    def complete(self, run_id, artifacts):
        doc = self.manifest(run_id)
        refs = [artifact["uri"] for artifact in artifacts]
        artifact_hash = digest(artifacts)
        if doc["status"] == "complete":
            if doc["artifact_sha256"] != artifact_hash:
                raise Conflict("Completed artifact hashes cannot change")
            return doc
        head = self.runs.find_one({"_id": "head|" + self.dataset})
        require(doc["historical"] or doc["input_generation"] == head["input_generation"], "New inputs accepted; stale run cannot complete as current")
        self.runs.update_one({"_id": doc["_id"], "status": "pending", "binding_sha256": doc["binding_sha256"]},
                             {"$set": {"status": "complete", "output_refs": refs, "artifacts": artifacts,
                                       "artifact_sha256": artifact_hash, "completed_at_utc": now()}})
        result = self.manifest(run_id, complete=True)
        require(result["artifact_sha256"] == artifact_hash, "Concurrent completion differs")
        return result

    def _status_key(self, collection, key):
        return self.dataset + "|pending-" + digest([collection, key])

    def _status_generation(self, collection, key, generation, covered=False):
        status_key = self._status_key(collection, key)
        field = "covered_generation" if covered else "required_generation"
        # Each pipeline is atomic: a late older marker cannot resurrect a covered warning.
        pipeline = [{"$set": {"dataset_id": self.dataset, "component": "pending-" + digest([collection, key]),
                    "aggregate_key": key, "collection": collection, "observed_at_utc": now(),
                    "required_generation": {"$ifNull": ["$required_generation", Int64(0)]},
                    "covered_generation": {"$ifNull": ["$covered_generation", Int64(0)]}}},
                    {"$set": {field: {"$max": ["$" + field, Int64(generation)]}}},
                    {"$set": {"status": {"$cond": [{"$gt": ["$required_generation", "$covered_generation"]}, "degraded", "healthy"]},
                     "pending_correction": {"$gt": ["$required_generation", "$covered_generation"]},
                     "kafka_lag": None, "last_success_utc": None, "replay_event_time_utc": None,
                     "error_count": Int64(0), "details": "generation-safe correction marker"}}]
        for _ in range(100):
            try:
                self.db.system_status.update_one({"_id": status_key}, pipeline, upsert=True)
                return
            except DuplicateKeyError:
                continue
        raise StorageError("Pending status contention exceeded retry budget")

    def mark_pending(self, collection, key, generation):
        require(collection in ("traffic_windows", "quality_windows") and key.startswith(self.dataset + "|"), "Wrong correction namespace")
        generation = integer(generation, "generation", 1)
        require(self.runs.find_one({"kind": "inputs", "dataset_id": self.dataset, "input_generation": generation}) is not None, "Unallocated input generation")
        col = self.db[collection]
        try:
            col.insert_one({"_id": key, "kind": "pending", "dataset_id": self.dataset,
                            "pending_generation": Int64(generation), "pending_correction": True})
        except DuplicateKeyError:
            col.update_one({"_id": key, "$or": [{"layer": {"$ne": "batch"}}, {"input_generation": {"$lt": generation}}]},
                           {"$max": {"pending_generation": Int64(generation)}, "$set": {"pending_correction": True}})
        self._status_generation(collection, key, generation)
        selected = col.find_one({"_id": key})
        if selected.get("layer") == "batch":
            self._status_generation(collection, key, int(selected["input_generation"]), covered=True)

    def audit(self, run_id, outcome, key):
        require(outcome in ("accepted", "retry", "stale", "conflict"), "Invalid publication outcome")
        self.runs.update_one({"_id": self.dataset + "|" + run_id}, {"$inc": {"publication_counts." + outcome: Int64(1)}})
        return {"key": key, "outcome": outcome}

    def publish_record(self, manifest, collection, row, semantic_sha):
        """Internal verified-artifact writer. Public entry point is StorageService.publish."""
        current = self.manifest(manifest["run_id"], complete=True)
        from .schema import column_types, semantic_hash
        normalized, calculated_sha = semantic_hash(collection, row, self.dataset, json.loads(current["frozen_json"])["inputs"])
        require(calculated_sha == semantic_sha, "Sink payload does not match its semantic digest")
        row = normalized
        row = {k: Int64(v) if column_types(collection).get(k) == "long" and v is not None else v for k, v in row.items()}
        require(current["binding_sha256"] == manifest["binding_sha256"] and current["artifact_sha256"] == manifest["artifact_sha256"], "Manifest binding changed")
        require(not current["historical"] or (collection == "predictions" and row["prediction_scope"].startswith("evaluation:")),
                "Historical run cannot publish current serving values")
        col, key = self.db[collection], row["_id"]
        if collection == "predictions":
            incoming = {**row, "kind": "prediction", "semantic_sha256": semantic_sha}
            try:
                col.insert_one(incoming)
                outcome = "accepted"
            except DuplicateKeyError:
                stored = col.find_one({"_id": key})
                outcome = "retry" if stored["semantic_sha256"] == semantic_sha else "conflict"
            return self.audit(current["run_id"], outcome, key)
        rank = 1 if current["layer"] == "batch" else 0
        generation = int(current["input_generation"])
        for _ in range(1000):
            old = col.find_one({"_id": key})
            if old is not None and rank == 1 and old.get("pending_generation", 0) > generation:
                return self.audit(current["run_id"], "stale", key)
            if old is not None and old.get("kind") == "aggregate":
                old_rank = 1 if old["layer"] == "batch" else 0
                incoming_order, stored_order = (rank, int(current["revision"])), (old_rank, int(old["revision"]))
                if incoming_order < stored_order or generation < old["input_generation"]:
                    return self.audit(current["run_id"], "stale", key)
                if incoming_order == stored_order:
                    outcome = "retry" if semantic_sha == old["semantic_sha256"] else "conflict"
                    if outcome == "retry" and rank == 1:
                        self._status_generation(collection, key, generation, covered=True)
                    return self.audit(current["run_id"], outcome, key)
            pending = int(old.get("pending_generation", 0)) if old else 0
            incoming = {**row, "kind": "aggregate", "layer": current["layer"], "revision": Int64(current["revision"]),
                        "run_id": current["run_id"], "input_generation": Int64(generation), "semantic_sha256": semantic_sha,
                        "pending_generation": Int64(pending), "pending_correction": pending > generation if rank == 1 else pending > 0}
            try:
                if old is None:
                    col.insert_one(incoming)
                    won = True
                else:
                    # Compare the entire observed snapshot, including pending fields: prevents marker lost updates.
                    won = col.replace_one(old, incoming).modified_count == 1
            except DuplicateKeyError:
                won = False
            if won:
                if rank == 1:
                    self._status_generation(collection, key, generation, covered=True)
                return self.audit(current["run_id"], "accepted", key)
        raise StorageError("Publication contention exceeded bounded retry budget")
