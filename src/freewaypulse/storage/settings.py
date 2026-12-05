"""PORTAL storage settings separate from the preserved PeMS Settings."""
from dataclasses import dataclass, field
import os
from urllib.parse import urlsplit
from .identity import component, integer, require


@dataclass(frozen=True)
class StorageSettings:
    root: str
    dataset: str
    mongodb_uri: str = field(repr=False)
    database: str
    max_rows: int = 10000
    row_limit: int = 100

    @classmethod
    def read(cls):
        root = os.environ.get("FREEWAYPULSE_ROOT", "")
        uri = os.environ.get("MONGODB_URI", "")
        require(urlsplit(root).scheme in ("hdfs", "file"), "FREEWAYPULSE_ROOT URI required")
        require(uri.startswith(("mongodb://", "mongodb+srv://")), "MONGODB_URI secret required")
        dataset = component(os.environ.get("DATASET_VERSION"), "DATASET_VERSION", path=True)
        database = component(os.environ.get("MONGODB_DATABASE"), "MONGODB_DATABASE", path=True)
        max_rows = int(os.environ.get("P01_MAX_RUN_ROWS", "10000"))
        limit = int(os.environ.get("P01_QUERY_LIMIT", "100"))
        require(1 <= max_rows <= 1000000 and 1 <= limit <= 1000, "Invalid storage row budget/page size")
        return cls(root, dataset, uri, database, max_rows, limit)
