"""Local tests for deterministic Kinesis-to-S3 Lambda batch landing."""

from __future__ import annotations

import base64
import hashlib
import io
import json
from typing import Any

import pytest

from ingestion.streaming.events import build_stream_event
from ingestion.streaming.lambda_consumer import land_kinesis_batch, _stream_emf_event
from processing.silver.streaming import published_event_uris


class _MemoryS3:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.metadata: dict[str, dict[str, str]] = {}
        self.calls: list[str] = []
        self.fail_manifest_once = False

    def put_object(self, **kwargs: Any) -> None:
        key = str(kwargs["Key"])
        self.calls.append(key)
        if self.fail_manifest_once and "_manifests/" in key:
            self.fail_manifest_once = False
            raise RuntimeError("simulated marker write failure")
        body = kwargs["Body"]
        assert isinstance(body, bytes)
        self.objects[key] = body
        metadata = kwargs["Metadata"]
        assert isinstance(metadata, dict)
        self.metadata[key] = {str(name): str(value) for name, value in metadata.items()}

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        assert Bucket == "aegisflow-demo"
        return {"Body": io.BytesIO(self.objects[Key])}

    def head_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        assert Bucket == "aegisflow-demo"
        body = self.objects[Key]
        return {"ContentLength": len(body), "Metadata": self.metadata[Key]}


def _record(sequence: str, data: bytes, *, arrival: float = 1_795_000_000.0) -> dict[str, Any]:
    return {
        "eventSourceARN": (
            "arn:aws:kinesis:ap-south-1:123456789012:stream/aegisflow-demo"
        ),
        "eventID": f"shardId-000000000001:{sequence}",
        "kinesis": {
            "sequenceNumber": sequence,
            "approximateArrivalTimestamp": arrival,
            "data": base64.b64encode(data).decode("ascii"),
        },
    }


def _valid_event() -> bytes:
    return build_stream_event(
        "transactions",
        {
            "transaction_id": "txn-1",
            "transaction_timestamp": "2026-11-20T12:00:00Z",
            "customer_id": "c-1",
        },
        source_file="part-000.parquet",
        source_row_number=0,
    ).data


def test_consumer_lands_valid_and_quarantined_rows_then_manifest(tmp_path: Any) -> None:
    del tmp_path  # no filesystem or AWS services are needed by this test
    client = _MemoryS3()
    event = {"Records": [_record("101", _valid_event()), _record("102", b"not-json")]}

    result = land_kinesis_batch(event, client, bucket="aegisflow-demo", prefix="demo/raw")

    assert (
        result["record_count"],
        result["accepted_count"],
        result["quarantined_count"],
    ) == (2, 1, 1)
    manifest_key = result["batches"][0]["manifest_key"]
    assert client.calls[-1] == manifest_key
    marker = json.loads(client.objects[manifest_key])
    assert marker["record_count"] == 2
    assert marker["accepted_count"] == marker["quarantined_count"] == 1
    assert len(marker["objects"]) == 2
    quarantine = next(key for key in client.objects if key.endswith("quarantine.jsonl"))
    assert json.loads(client.objects[quarantine])["rejection_reason"] == "INVALID_JSON"


def test_redelivery_overwrites_identical_objects_at_same_keys() -> None:
    client = _MemoryS3()
    event = {"Records": [_record("201", _valid_event())]}

    first = land_kinesis_batch(event, client, bucket="aegisflow-demo")
    original = dict(client.objects)
    second = land_kinesis_batch(event, client, bucket="aegisflow-demo")

    assert second == first
    assert client.objects == original
    assert len(client.calls) == 2 * len(original)


def test_missing_marker_causes_retry_and_reuses_data_key() -> None:
    client = _MemoryS3()
    client.fail_manifest_once = True
    event = {"Records": [_record("301", _valid_event())]}

    with pytest.raises(RuntimeError, match="marker write failure"):
        land_kinesis_batch(event, client, bucket="aegisflow-demo")
    assert not any("_manifests/" in key for key in client.objects)
    first_data_key = client.calls[0]

    result = land_kinesis_batch(event, client, bucket="aegisflow-demo")

    assert result["accepted_count"] == 1
    assert client.calls[2] == first_data_key
    assert any("_manifests/" in key for key in client.objects)


def test_mismatched_event_identity_is_quarantined() -> None:
    envelope = json.loads(_valid_event())
    envelope["event_id"] = "tampered"
    client = _MemoryS3()

    result = land_kinesis_batch(
        {"Records": [_record("401", json.dumps(envelope).encode())]},
        client,
        bucket="aegisflow-demo",
    )

    assert result["accepted_count"] == 0
    assert result["quarantined_count"] == 1
    quarantine = next(key for key in client.objects if key.endswith("quarantine.jsonl"))
    assert json.loads(client.objects[quarantine])["rejection_reason"] == "EVENT_ID_MISMATCH"


def test_published_manifest_resolves_only_checksummed_accepted_objects() -> None:
    client = _MemoryS3()
    result = land_kinesis_batch(
        {"Records": [_record("501", _valid_event()), _record("502", b"not-json")]},
        client,
        bucket="aegisflow-demo",
    )
    marker_key = result["batches"][0]["manifest_key"]

    uris = published_event_uris(client, [f"s3://aegisflow-demo/{marker_key}"])

    assert len(uris) == 1
    assert uris[0].endswith("/events.jsonl")
    assert "quarantine.jsonl" not in uris[0]
    accepted_key = next(key for key in client.objects if key.endswith("events.jsonl"))
    expected_sha = hashlib.sha256(client.objects[accepted_key]).hexdigest()
    assert client.metadata[accepted_key]["sha256"] == expected_sha


def test_published_manifest_rejects_modified_data_object() -> None:
    client = _MemoryS3()
    result = land_kinesis_batch(
        {"Records": [_record("601", _valid_event())]},
        client,
        bucket="aegisflow-demo",
    )
    accepted_key = next(key for key in client.objects if key.endswith("events.jsonl"))
    client.metadata[accepted_key]["sha256"] = "0" * 64

    with pytest.raises(ValueError, match="does not match its manifest"):
        published_event_uris(
            client,
            [f"s3://aegisflow-demo/{result['batches'][0]['manifest_key']}"]
        )


def test_stream_emf_metrics_have_fixed_dimensions_and_no_event_payload() -> None:
    event = _stream_emf_event(
        {
            "record_count": 5,
            "accepted_count": 4,
            "quarantined_count": 1,
            "batch_count": 2,
            "batches": [
                {"batch_id": "a" * 64, "stream_name": "demo-stream"},
                {"batch_id": "b" * 64, "stream_name": "demo-stream"},
            ],
        },
        timestamp_ms=1234,
    )

    directive = event["_aws"]["CloudWatchMetrics"][0]
    assert directive["Namespace"] == "AegisFlow/Streaming"
    assert directive["Dimensions"] == [["consumer"]]
    assert {metric["Name"] for metric in directive["Metrics"]} == {
        "RecordsReceived",
        "RecordsAccepted",
        "RecordsQuarantined",
        "PublishedBatches",
    }
    assert event["_aws"]["Timestamp"] == 1234
    assert event["RecordsReceived"] == event["RecordsAccepted"] + event["RecordsQuarantined"]
    assert event["stream_names"] == ["demo-stream"]
    assert "payload" not in event
    assert "event_id" not in event
