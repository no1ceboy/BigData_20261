"""Bounded dashboard queries; no fallback from a tombstone to an older valid row."""
from .identity import component, integer, require, utc


class ServingQueries:
    def __init__(self, store, limit=100):
        self.store = store
        self.limit = integer(limit, "row_limit", 1)
        require(self.limit <= 1000, "Maximum serving page is 1000 rows")

    def _page(self, collection, filters, time_field, after=None):
        if after is not None:
            stamp, key = utc(after[0]), component(after[1], "cursor key") if "|" not in after[1] else after[1]
            filters = {"$and": [filters, {"$or": [{time_field: {"$gt": stamp}}, {time_field: stamp, "_id": {"$gt": key}}]}]}
        return list(self.store.db[collection].find(filters).sort([(time_field, 1), ("_id", 1)]).limit(self.limit))

    def history(self, entity_key, start_utc, end_utc, after=None):
        start, end = utc(start_utc), utc(end_utc)
        require(start < end, "Empty query interval")
        return self._page("traffic_windows", {"kind": "aggregate", "dataset_id": self.store.dataset,
            "entity_key": component(entity_key), "window_start_utc": {"$gte": start, "$lt": end}}, "window_start_utc", after)

    def quality(self, entity_key, start_utc, end_utc, after=None):
        start, end = utc(start_utc), utc(end_utc)
        require(start < end, "Empty query interval")
        return self._page("quality_windows", {"kind": "aggregate", "dataset_id": self.store.dataset,
            "entity_key": component(entity_key), "window_start_utc": {"$gte": start, "$lt": end}}, "window_start_utc", after)

    def predictions(self, detector_key, start_utc, end_utc, scope="issued", after=None):
        require(scope == "issued" or (isinstance(scope, str) and scope.startswith("evaluation:") and "|" not in scope), "Invalid prediction scope")
        start, end = utc(start_utc), utc(end_utc)
        require(start < end, "Empty query interval")
        return self._page("predictions", {"dataset_version": self.store.dataset, "detector_key": component(detector_key),
            "prediction_scope": scope, "issuance_time_utc": {"$gte": start, "$lt": end}}, "issuance_time_utc", after)

    def current_conditions(self, as_of_utc, after=None):
        pipeline = [
            {"$match": {"kind": "aggregate", "dataset_id": self.store.dataset, "window_start_utc": {"$lte": utc(as_of_utc)}}},
            {"$sort": {"entity_key": 1, "policy_version": 1, "window_start_utc": -1, "_id": 1}},
            {"$group": {"_id": {"entity": "$entity_key", "policy": "$policy_version"}, "selected": {"$first": "$$ROOT"}}},
            {"$replaceRoot": {"newRoot": "$selected"}}]
        if after is not None:
            pipeline.append({"$match": {"$or": [{"window_start_utc": {"$gt": utc(after[0])}},
                            {"window_start_utc": utc(after[0]), "_id": {"$gt": after[1]}}]}})
        pipeline.extend([{"$sort": {"window_start_utc": 1, "_id": 1}}, {"$limit": self.limit}])
        return list(self.store.db.traffic_windows.aggregate(pipeline))

    def system_status(self, after_id=None):
        filters = {"dataset_id": self.store.dataset}
        if after_id is not None:
            require(isinstance(after_id, str), "Invalid status cursor")
            filters["_id"] = {"$gt": after_id}
        return list(self.store.db.system_status.find(filters).sort("_id", 1).limit(self.limit))
