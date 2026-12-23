"""
FreewayPulse Streaming Module (Apache Spark Structured Streaming).
Implements S1, S2, S3, S4 tasks:
- S1: Consume and parse traffic-events from Kafka
- S2: Validation, Deduplication and Event-time Watermarking
- S3: 5-minute and 15-minute traffic window aggregations
- S4: Parquet Sink and Checkpointing
"""

from freewaypulse.streaming.schema import (
    PORTAL_CANONICAL_TRANSPORT_SCHEMA,
    PORTAL_DECISION_SCHEMA,
    PORTAL_DETECTOR_METADATA_SCHEMA,
    PORTAL_QUARANTINE_SCHEMA,
    PORTAL_SILVER_EVENT_SCHEMA,
    RAW_TRAFFIC_EVENT_SCHEMA,
    WINDOWED_METRICS_SCHEMA,
)
from freewaypulse.streaming.portal_validation import (
    apply_streaming_dedup_spark,
    canonicalize_portal_json,
    enrich_and_score_quality,
    enrich_portal_silver_spark,
    parse_and_validate_portal_spark,
    resolve_portal_revisions_spark,
    resolve_revisions_batch,
    validate_canonical_transport_row,
    validate_portal_batch_records,
    validate_raw_portal_row,
)
from freewaypulse.streaming.portal_streaming import (
    BoundedPortalStreamProcessor,
    build_portal_kafka_source,
    build_portal_window_agg_stream_df,
    to_p01_traffic_window,
)
from freewaypulse.streaming.transforms import (
    parse_kafka_stream,
    validate_records,
    apply_watermark_and_dedup,
    compute_traffic_windows,
)
from freewaypulse.streaming.engine import (
    create_spark_session,
    build_streaming_pipeline,
)

__all__ = [
    "RAW_TRAFFIC_EVENT_SCHEMA",
    "WINDOWED_METRICS_SCHEMA",
    "PORTAL_CANONICAL_TRANSPORT_SCHEMA",
    "PORTAL_SILVER_EVENT_SCHEMA",
    "PORTAL_QUARANTINE_SCHEMA",
    "PORTAL_DETECTOR_METADATA_SCHEMA",
    "PORTAL_DECISION_SCHEMA",
    "canonicalize_portal_json",
    "validate_raw_portal_row",
    "validate_canonical_transport_row",
    "enrich_and_score_quality",
    "resolve_revisions_batch",
    "validate_portal_batch_records",
    "parse_and_validate_portal_spark",
    "enrich_portal_silver_spark",
    "resolve_portal_revisions_spark",
    "apply_streaming_dedup_spark",
    "parse_kafka_stream",
    "validate_records",
    "apply_watermark_and_dedup",
    "compute_traffic_windows",
    "create_spark_session",
    "build_streaming_pipeline",
]
