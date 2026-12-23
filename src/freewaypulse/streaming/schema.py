"""
Schema definitions for FreewayPulse Streaming Ingestion and Aggregations.
Strictly conforms to the Data Contracts defined in docs/reference/kafka.md and BigData_Checklist.xlsx.
"""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Raw JSON Event schema as published by Replay Producer into 'traffic-events' topic
RAW_TRAFFIC_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=True),
    StructField("event_time", StringType(), nullable=True),
    StructField("station_id", IntegerType(), nullable=True),
    StructField("speed", DoubleType(), nullable=True),
    StructField("flow", IntegerType(), nullable=True),
    StructField("occupancy", DoubleType(), nullable=True),
    StructField("observed_percent", DoubleType(), nullable=True),
    StructField("latitude", DoubleType(), nullable=True),
    StructField("longitude", DoubleType(), nullable=True),
    StructField("freeway", StringType(), nullable=True),
    StructField("direction", StringType(), nullable=True),
    StructField("lane_type", StringType(), nullable=True),
])

# Parsed Event schema with event_time converted to TimestampType
PARSED_TRAFFIC_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=True),
    StructField("event_time", TimestampType(), nullable=True),
    StructField("station_id", IntegerType(), nullable=True),
    StructField("speed", DoubleType(), nullable=True),
    StructField("flow", IntegerType(), nullable=True),
    StructField("occupancy", DoubleType(), nullable=True),
    StructField("observed_percent", DoubleType(), nullable=True),
    StructField("latitude", DoubleType(), nullable=True),
    StructField("longitude", DoubleType(), nullable=True),
    StructField("freeway", StringType(), nullable=True),
    StructField("direction", StringType(), nullable=True),
    StructField("lane_type", StringType(), nullable=True),
])

# Standardized Metrics Output Schema (Handoff to Analytics and Platform)
WINDOWED_METRICS_SCHEMA = StructType([
    StructField("window_start", TimestampType(), nullable=False),
    StructField("window_end", TimestampType(), nullable=False),
    StructField("station_id", IntegerType(), nullable=False),
    StructField("avg_speed", DoubleType(), nullable=True),
    StructField("total_flow", LongType(), nullable=False),
    StructField("avg_occupancy", DoubleType(), nullable=True),
    StructField("valid_count", LongType(), nullable=False),
])

# ---------------------------------------------------------------------------
# PORTAL v1 schemas (Task S01 — docs/data-contract.md & implementation-handoff.md)
# ---------------------------------------------------------------------------

# Canonical transport event emitted by I01 on freewaypulse.portal.events.v1
PORTAL_CANONICAL_TRANSPORT_SCHEMA = StructType([
    StructField("schema_version", IntegerType(), nullable=False),
    StructField("event_id", StringType(), nullable=False),
    StructField("revision_id", StringType(), nullable=False),
    StructField("payload_sha256", StringType(), nullable=False),
    StructField("source", StringType(), nullable=False),
    StructField("source_record_id", StringType(), nullable=True),
    StructField("detector_key", StringType(), nullable=False),
    StructField("event_time_utc", TimestampType(), nullable=False),
    StructField("interval_end_utc", TimestampType(), nullable=False),
    StructField("source_published_at_utc", TimestampType(), nullable=True),
    StructField("available_at_utc", TimestampType(), nullable=False),
    StructField("availability_basis", StringType(), nullable=False),
    StructField("availability_policy_version", StringType(), nullable=False),
    StructField("original_starttime", StringType(), nullable=False),
    StructField("original_offset_minutes", IntegerType(), nullable=False),
    StructField("resolution_seconds", IntegerType(), nullable=False),
    StructField("speed_mph", DoubleType(), nullable=True),
    StructField("occupancy_pct", DoubleType(), nullable=True),
    StructField("volume_raw", DoubleType(), nullable=True),
    StructField("volume_unit", StringType(), nullable=False),
    StructField("countreadings", LongType(), nullable=True),
    StructField("ingested_at_utc", TimestampType(), nullable=False),
    StructField("raw_ref", StringType(), nullable=False),
])

# Silver canonical event schema (canonical transport + D01 metadata + quality-v1 + resolution)
PORTAL_SILVER_EVENT_SCHEMA = StructType([
    StructField("schema_version", IntegerType(), nullable=False),
    StructField("event_id", StringType(), nullable=False),
    StructField("revision_id", StringType(), nullable=False),
    StructField("payload_sha256", StringType(), nullable=False),
    StructField("source", StringType(), nullable=False),
    StructField("source_record_id", StringType(), nullable=True),
    StructField("detector_key", StringType(), nullable=False),
    StructField("station_key", StringType(), nullable=True),
    StructField("event_time_utc", TimestampType(), nullable=False),
    StructField("interval_end_utc", TimestampType(), nullable=False),
    StructField("source_published_at_utc", TimestampType(), nullable=True),
    StructField("available_at_utc", TimestampType(), nullable=False),
    StructField("availability_basis", StringType(), nullable=False),
    StructField("availability_policy_version", StringType(), nullable=False),
    StructField("original_starttime", StringType(), nullable=False),
    StructField("original_offset_minutes", IntegerType(), nullable=False),
    StructField("resolution_seconds", IntegerType(), nullable=False),
    StructField("speed_mph", DoubleType(), nullable=True),
    StructField("occupancy_pct", DoubleType(), nullable=True),
    StructField("volume_raw", DoubleType(), nullable=True),
    StructField("volume_unit", StringType(), nullable=False),
    StructField("countreadings", LongType(), nullable=True),
    StructField("expected_readings", LongType(), nullable=True),
    StructField("metadata_version", StringType(), nullable=True),
    StructField("quality_flags", ArrayType(StringType(), containsNull=False), nullable=False),
    StructField("usable_speed_mph", DoubleType(), nullable=True),
    StructField("usable_occupancy_pct", DoubleType(), nullable=True),
    StructField("policy_version", StringType(), nullable=False),
    StructField("ingested_at_utc", TimestampType(), nullable=False),
    StructField("raw_ref", StringType(), nullable=False),
    StructField("trusted_analytics_eligible", BooleanType(), nullable=False),
    StructField("resolution_decision_id", StringType(), nullable=True),
    StructField("resolution_decided_at_utc", TimestampType(), nullable=True),
    StructField("resolution_reason", StringType(), nullable=True),
    StructField("kafka_arrived_at_utc", TimestampType(), nullable=True),
    StructField("processed_at_utc", TimestampType(), nullable=False),
])

# Quarantine output schema (ROOT/D/quarantine/run_id=R/)
PORTAL_QUARANTINE_SCHEMA = StructType([
    StructField("raw_ref", StringType(), nullable=True),
    StructField("reason", StringType(), nullable=False),
    StructField("observed_at_utc", TimestampType(), nullable=False),
    StructField("raw_payload", StringType(), nullable=True),
])

# Effective-dated D01 detector metadata schema
PORTAL_DETECTOR_METADATA_SCHEMA = StructType([
    StructField("detector_key", StringType(), nullable=False),
    StructField("station_key", StringType(), nullable=True),
    StructField("highway", StringType(), nullable=True),
    StructField("direction", StringType(), nullable=True),
    StructField("lane", IntegerType(), nullable=True),
    StructField("effective_from_utc", TimestampType(), nullable=False),
    StructField("effective_to_utc", TimestampType(), nullable=True),
    StructField("classification_status", StringType(), nullable=False),
    StructField("evidence_ref", StringType(), nullable=True),
    StructField("expected_readings", LongType(), nullable=True),
    StructField("metadata_version", StringType(), nullable=False),
])

# Conflict resolution decision manifest schema (docs/data-contract.md)
PORTAL_DECISION_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("selected_revision_id", StringType(), nullable=False),
    StructField("decision_id", StringType(), nullable=False),
    StructField("decided_at_utc", TimestampType(), nullable=False),
    StructField("reason", StringType(), nullable=False),
])
