"""Unit and contract tests for I01 PORTAL replay producer."""

import gzip
import json
from pathlib import Path
import pytest

from freewaypulse.producer.portal import (
    CanonicalizationError,
    DEFAULT_EVENTS_TOPIC,
    DEFAULT_QUARANTINE_TOPIC,
    PortalReplayProducer,
    build_canonical_transport_event,
    canonicalize_portal_json,
    main as portal_main,
)


FIXTURE_DIR = Path(__file__).resolve().parent / "fixtures" / "portal_v1"


class FakeKafkaProducer:
    def __init__(self, config):
        self.config = config
        self.messages = []
        self.pending = 0
        self.raise_buffer_once = False
        self.fail_indices = set()

    def produce(self, **message):
        if self.raise_buffer_once:
            self.raise_buffer_once = False
            raise BufferError("local queue full")
        self.messages.append(message)

    def poll(self, timeout):
        pass

    def flush(self, timeout):
        confirmed = self.messages[:-self.pending] if self.pending else self.messages
        for idx, message in enumerate(confirmed):
            err = RuntimeError("broker error") if idx in self.fail_indices else None
            message["on_delivery"](err, message)
        return self.pending


def test_f01_canonical_vectors_and_rejections():
    f01 = json.loads((FIXTURE_DIR / "f01_identity.json").read_text(encoding="utf-8"))
    for vec in f01["vectors"]:
        canonical_bytes, digest, _ = canonicalize_portal_json(vec["raw"])
        assert canonical_bytes == vec["canonical_utf8"].encode("utf-8"), vec["name"]
        assert digest == vec["sha256"], vec["name"]

    for bad_raw in f01["reject"]:
        with pytest.raises(CanonicalizationError):
            canonicalize_portal_json(bad_raw)


def test_portal_v1_cases_dst_duplicates_conflicts_and_nulls():
    cases = json.loads((FIXTURE_DIR / "cases.json").read_text(encoding="utf-8"))
    by_name = {c["case"]: c["raw"] for c in cases}

    ev_a = build_canonical_transport_event(json.dumps(by_name["lane_a"]), raw_ref="cases.json#row=0")
    ev_dup = build_canonical_transport_event(json.dumps(by_name["exact_duplicate"]), raw_ref="cases.json#row=3")
    assert ev_a["event_id"] == ev_dup["event_id"]
    assert ev_a["revision_id"] == ev_dup["revision_id"]
    assert ev_a["payload_sha256"] == ev_dup["payload_sha256"]

    # Silver enrichment fields must NOT be created by I01
    for forbidden in ("station_key", "quality_flags", "usable_speed_mph", "observed_percent"):
        assert forbidden not in ev_a

    # Conflicting revisions share event_id but differ in revision_id & payload_sha256
    c1 = build_canonical_transport_event(json.dumps(by_name["conflict_original"]), raw_ref="cases.json#1")
    c2 = build_canonical_transport_event(json.dumps(by_name["conflict_correction"]), raw_ref="cases.json#2")
    assert c1["event_id"] == c2["event_id"]
    assert c1["revision_id"] != c2["revision_id"]
    assert c1["payload_sha256"] != c2["payload_sha256"]

    # DST repeated local hour: 01:30-07:00 vs 01:30-08:00 are distinct UTC instants & IDs
    d1 = build_canonical_transport_event(json.dumps(by_name["dst_first_hour"]), raw_ref="cases.json#d1")
    d2 = build_canonical_transport_event(json.dumps(by_name["dst_second_hour"]), raw_ref="cases.json#d2")
    assert d1["event_time_utc"] == "2026-11-01T08:30:00Z"
    assert d2["event_time_utc"] == "2026-11-01T09:30:00Z"
    assert d1["event_id"] != d2["event_id"]
    assert d1["original_offset_minutes"] == -420
    assert d2["original_offset_minutes"] == -480

    # Null speed, invalid occupancy, negative volume preserved raw
    null_sp = build_canonical_transport_event(json.dumps(by_name["missing_speed"]), raw_ref="cases.json#ns")
    assert null_sp["speed_mph"] is None
    assert null_sp["volume_unit"] == "unresolved"

    inv_occ = build_canonical_transport_event(json.dumps(by_name["invalid_occupancy"]), raw_ref="cases.json#io")
    assert inv_occ["occupancy_pct"] == 6553.0


def test_chunked_compressed_json_and_quarantine_routing(tmp_path):
    rows_text = [
        '{"id":1,"detector_id":9001,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":60.0,"occupancy":5,"volume":10,"countreadings":15}',
        '{"id":2,"detector_id":9001,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":55,"occupancy":5,"volume":10,"countreadings":15}',
        '{"id":3,"detector_id":9001,"starttime":"2026-11-02T00:05:00","resolution":"00:05:00","speed":50}',  # missing offset -> quarantine
        '{"id":4,"detector_id":9001,"starttime":"2026-11-02T00:10:00-08:00","resolution":"00:15:00","speed":50}',  # bad resolution -> quarantine
        '{"id":5,"detector_id":9001,"starttime":"2026-11-02T00:15:00-08:00","speed":NaN}',  # NaN -> quarantine
    ]
    gz_path = tmp_path / "portal_chunk.json.gz"
    with gzip.open(gz_path, "wt", encoding="utf-8") as fh:
        fh.write('{"data": [' + ",".join(rows_text) + "]}")

    producer = PortalReplayProducer("fake:9092", producer_factory=FakeKafkaProducer)
    # Small read_chunk_chars=32 forces multi-chunk boundary scanning
    audit = producer.replay_file(gz_path, source_uri="s3://raw/portal_chunk.json.gz", chunk_size=2, read_chunk_chars=32)

    assert audit["processed_rows"] == 5
    assert audit["attempted"] == 5
    assert audit["delivered"] == 5
    assert audit["failed"] == 0
    assert audit["quarantined"] == 3
    assert audit["conflicting_event_count"] == 1

    ev_msgs = [m for m in producer.producer.messages if m["topic"] == DEFAULT_EVENTS_TOPIC]
    q_msgs = [m for m in producer.producer.messages if m["topic"] == DEFAULT_QUARANTINE_TOPIC]
    assert len(ev_msgs) == 2
    assert len(q_msgs) == 3
    assert ev_msgs[0]["key"] == b"portal:detector:9001"
    q_payload = json.loads(q_msgs[0]["value"].decode("utf-8"))
    assert q_payload["raw_ref"] == "s3://raw/portal_chunk.json.gz#row=2"
    assert "offset" in q_payload["reason"]


def test_backpressure_and_broker_failure_accounting(tmp_path):
    ndjson_gz = tmp_path / "events.jsonl.gz"
    with gzip.open(ndjson_gz, "wt", encoding="utf-8") as fh:
        fh.write('{"id":1,"detector_id":9001,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":60}\n')
        fh.write('{"id":2,"detector_id":9002,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":50}\n')

    producer = PortalReplayProducer("fake:9092", producer_factory=FakeKafkaProducer)
    producer.producer.raise_buffer_once = True
    producer.producer.fail_indices = {1}

    audit = producer.replay_file(ndjson_gz)
    assert audit["attempted"] == 2
    assert audit["delivered"] == 1
    assert audit["failed"] == 1


def test_cli_config_writes_report_and_returns_zero(tmp_path, monkeypatch):
    input_json = tmp_path / "sample.json"
    input_json.write_text(
        '[{"id":1,"detector_id":9001,"starttime":"2026-11-02T00:00:00-08:00","resolution":"00:05:00","speed":60}]',
        encoding="utf-8",
    )
    report_dir = tmp_path / "reports" / "I01"
    cfg_path = tmp_path / "replay.json"
    cfg_path.write_text(
        json.dumps({
            "input_path": str(input_json),
            "bootstrap_servers": "fake:9092",
            "report_dir": str(report_dir),
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr("freewaypulse.producer.portal._KafkaProducer", FakeKafkaProducer)
    rc = portal_main(["--config", str(cfg_path)])
    assert rc == 0
    assert (report_dir / "manifest.json").is_file()
    assert (report_dir / "results.json").is_file()
    results = json.loads((report_dir / "results.json").read_text(encoding="utf-8"))
    assert results["delivered"] == 1
    assert results["failed"] == 0
