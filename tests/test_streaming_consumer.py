"""Local tests for deterministic Kinesis-to-S3 Lambda batch landing."""

from __future__ import annotations

import base64
import json
from typing import Any

import pytest

from ingestion.streaming.events import build_stream_event
from ingestion.streaming.lambda_consumer import land_kinesis_batch


class _MemoryS3:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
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
        {"transaction_id": "txn-1", "transaction_timestamp": "2026-11-20T12:00:00Z", "customer_id": "c-1"},
        source_file="part-000.parquet",
        source_row_number=0,
    ).data


def test_consumer_lands_valid_and_quarantined_rows_then_manifest(tmp_path: Any) -> None:
    del tmp_path  # no filesystem or AWS services are needed by this test
    client = _MemoryS3()
    event = {"Records": [_record("101", _valid_event()), _record("102", b"not-json")]}

    result = land_kinesis_batch(event, client, bucket="aegisflow-demo", prefix="demo/raw")

    assert (result["record_count"], result["accepted_count"], result["quarantined_count"]) == (2, 1, 1)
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
