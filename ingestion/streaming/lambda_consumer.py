"""Idempotent S3 landing handler for a Kinesis-triggered Lambda function."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Mapping

from ingestion.streaming.events import build_stream_event

_DATASETS = frozenset({"transactions", "login_events", "fraud_signals"})
_SAFE_COMPONENT = re.compile(r"^[A-Za-z0-9_-]+$")
_STREAM_METRIC_NAMESPACE = "AegisFlow/Streaming"


def handler(event: Mapping[str, Any], context: Any) -> dict[str, Any]:
    """AWS Lambda entry point; configure ``AEGISFLOW_STREAM_BUCKET`` and prefix."""
    bucket = os.environ.get("AEGISFLOW_STREAM_BUCKET", "").strip()
    if not bucket:
        raise RuntimeError("AEGISFLOW_STREAM_BUCKET must name an existing S3 bucket")
    prefix = os.environ.get("AEGISFLOW_STREAM_PREFIX", "aegisflow/streaming").strip("/")
    try:
        import boto3
    except ImportError as exc:  # pragma: no cover - present in the AWS Lambda runtime
        raise RuntimeError("the Lambda runtime must include boto3") from exc
    result = land_kinesis_batch(event, boto3.client("s3"), bucket=bucket, prefix=prefix)
    metric_event = _stream_emf_event(result)
    print(json.dumps(metric_event, sort_keys=True, separators=(",", ":"), allow_nan=False))
    return result


def _stream_emf_event(
    result: Mapping[str, Any], *, timestamp_ms: int | None = None
) -> dict[str, Any]:
    """Build bounded-dimension EMF counts for successfully landed Kinesis data."""
    metrics = {
        "RecordsReceived": result["record_count"],
        "RecordsAccepted": result["accepted_count"],
        "RecordsQuarantined": result["quarantined_count"],
        "PublishedBatches": result["batch_count"],
    }
    if any(
        isinstance(value, bool) or not isinstance(value, int) or value < 0
        for value in metrics.values()
    ):
        raise ValueError("stream EMF metrics must be non-negative integers")
    if timestamp_ms is None:
        timestamp_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    return {
        "_aws": {
            "Timestamp": timestamp_ms,
            "CloudWatchMetrics": [
                {
                    "Namespace": _STREAM_METRIC_NAMESPACE,
                    "Dimensions": [["consumer"]],
                    "Metrics": [{"Name": name, "Unit": "Count"} for name in metrics],
                }
            ],
        },
        "consumer": "kinesis-s3-landing",
        "stream_names": sorted(
            {str(batch["stream_name"]) for batch in result.get("batches", [])}
        ),
        "batch_ids": sorted({str(batch["batch_id"]) for batch in result.get("batches", [])}),
        **metrics,
    }


def land_kinesis_batch(
    event: Mapping[str, Any],
    s3: Any,
    *,
    bucket: str,
    prefix: str = "aegisflow/streaming",
) -> dict[str, Any]:
    """Validate and land one complete Lambda Kinesis batch, publishing markers last.

    Output keys derive from stream, shard, and sequence-number boundaries. A
    retry of the same Lambda batch overwrites the same bytes and marker. Lambda's
    Kinesis event source mapping advances its checkpoint only after this handler
    succeeds, providing at-least-once delivery rather than exactly-once output.
    """
    if not bucket.strip():
        raise ValueError("bucket must be non-empty")
    prefix = prefix.strip("/")
    grouped: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for record in event.get("Records", []):
        if not isinstance(record, Mapping):
            raise ValueError("Kinesis event records must be objects")
        item, day = _prepare_record(record)
        grouped[(item["stream"], item["shard"], day)].append(item)

    published: list[dict[str, Any]] = []
    for (stream, shard, day), records in sorted(grouped.items()):
        first_sequence = records[0]["sequence_number"]
        last_sequence = records[-1]["sequence_number"]
        identity = "\n".join((stream, shard, first_sequence, last_sequence)).encode("utf-8")
        batch_id = hashlib.sha256(identity).hexdigest()
        base_key = "/".join(
            part
            for part in (
                prefix,
                f"stream={stream}",
                f"event_date={day}",
                f"shard={shard}",
                f"batch_id={batch_id}",
            )
            if part
        )
        accepted = [record["output"] for record in records if record["accepted"]]
        rejected = [record["output"] for record in records if not record["accepted"]]
        objects: list[dict[str, Any]] = []
        for name, rows in (("events.jsonl", accepted), ("quarantine.jsonl", rejected)):
            if not rows:
                continue
            key = f"{base_key}/{name}"
            body = b"".join(_canonical_json(row) + b"\n" for row in rows)
            s3.put_object(
                Bucket=bucket,
                Key=key,
                Body=body,
                ContentType="application/x-ndjson",
                Metadata={"sha256": hashlib.sha256(body).hexdigest()},
            )
            objects.append(
                {"key": key, "size_bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()}
            )

        marker_prefix = f"{prefix}/" if prefix else ""
        marker_key = (
            f"{marker_prefix}_manifests/stream={stream}/shard={shard}/"
            f"batch_id={batch_id}.json"
        )
        marker = {
            "version": 1,
            "batch_id": batch_id,
            "stream": stream,
            "shard_id": shard,
            "event_date_utc": day,
            "first_sequence_number": first_sequence,
            "last_sequence_number": last_sequence,
            "record_count": len(records),
            "accepted_count": len(accepted),
            "quarantined_count": len(rejected),
            "objects": objects,
        }
        marker_body = _canonical_json(marker) + b"\n"
        s3.put_object(
            Bucket=bucket,
            Key=marker_key,
            Body=marker_body,
            ContentType="application/json",
            Metadata={"sha256": hashlib.sha256(marker_body).hexdigest()},
        )
        published.append(
            {
                "batch_id": batch_id,
                "stream_name": stream,
                "manifest_key": marker_key,
                "record_count": len(records),
                "accepted_count": len(accepted),
                "quarantined_count": len(rejected),
            }
        )

    return {
        "batch_count": len(published),
        "record_count": sum(item["record_count"] for item in published),
        "accepted_count": sum(item["accepted_count"] for item in published),
        "quarantined_count": sum(item["quarantined_count"] for item in published),
        "batches": published,
    }


def _prepare_record(record: Mapping[str, Any]) -> tuple[dict[str, Any], str]:
    kinesis = record.get("kinesis")
    arn = record.get("eventSourceARN")
    if not isinstance(kinesis, Mapping) or not isinstance(arn, str):
        raise ValueError("Kinesis records require kinesis metadata and eventSourceARN")
    resource = arn.rsplit(":", 1)[-1].split("/")
    event_id = record.get("eventID")
    shard = event_id.split(":", 1)[0] if isinstance(event_id, str) else ""
    if (
        len(resource) != 2
        or resource[0] != "stream"
        or not _SAFE_COMPONENT.fullmatch(resource[1])
        or not _SAFE_COMPONENT.fullmatch(shard)
    ):
        raise ValueError("Kinesis records require a standard stream ARN and shard eventID")
    stream = resource[1]
    sequence = str(kinesis.get("sequenceNumber", ""))
    if not sequence or not sequence.isdigit():
        raise ValueError("Kinesis sequenceNumber must contain digits")
    encoded = kinesis.get("data")
    if not isinstance(encoded, str):
        raise ValueError("Kinesis record data must be base64 text")
    try:
        raw = base64.b64decode(encoded, validate=True)
    except (ValueError, base64.binascii.Error):
        raw = encoded.encode("utf-8")
        reason = "INVALID_BASE64"
    else:
        reason = _validate_envelope(raw)

    arrival = kinesis.get("approximateArrivalTimestamp", 0)
    try:
        arrived = datetime.fromtimestamp(float(arrival), tz=timezone.utc)
    except (TypeError, ValueError, OverflowError, OSError):
        arrived = datetime(1970, 1, 1, tzinfo=timezone.utc)
    day = arrived.date().isoformat()
    transport = {
        "stream": stream,
        "shard": shard,
        "sequence_number": sequence,
        "approximate_arrival_timestamp_utc": arrived.isoformat().replace("+00:00", "Z"),
    }
    if reason is None:
        output = {"transport": transport, "envelope": json.loads(raw)}
    else:
        output = {
            "transport": transport,
            "raw_data_base64": base64.b64encode(raw).decode("ascii"),
            "rejection_reason": reason,
        }
    return ({**transport, "accepted": reason is None, "output": output}, day)


def _validate_envelope(raw: bytes) -> str | None:
    try:
        value = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return "INVALID_JSON"
    if not isinstance(value, dict) or value.get("schema_version") != 1:
        return "UNSUPPORTED_ENVELOPE_VERSION"
    dataset = value.get("event_type")
    if dataset not in _DATASETS:
        return "UNSUPPORTED_EVENT_TYPE"
    payload = value.get("payload")
    source_file = value.get("source_file")
    source_row_number = value.get("source_row_number")
    if (
        not isinstance(payload, dict)
        or (source_file is not None and not isinstance(source_file, str))
        or (
            source_row_number is not None
            and (not isinstance(source_row_number, int) or source_row_number < 0)
        )
    ):
        return "INVALID_ENVELOPE_FIELDS"
    try:
        expected = build_stream_event(
            dataset,
            payload,
            source_file=source_file,
            source_row_number=source_row_number,
        )
    except (TypeError, ValueError, OverflowError):
        return "INVALID_EVENT_PAYLOAD"
    if value.get("event_id") != expected.event_id:
        return "EVENT_ID_MISMATCH"
    if value.get("source_event_id") != json.loads(expected.data).get("source_event_id"):
        return "SOURCE_EVENT_ID_MISMATCH"
    if value.get("occurred_at") != json.loads(expected.data).get("occurred_at"):
        return "OCCURRED_AT_MISMATCH"
    return None


def _canonical_json(value: Mapping[str, Any]) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
