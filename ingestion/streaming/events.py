"""Versioned, replay-stable event envelopes for generated fact rows."""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Mapping


_EVENT_FIELDS: dict[str, tuple[str, str, str]] = {
    "transactions": ("transaction_id", "transaction_timestamp", "customer_id"),
    "login_events": ("event_id", "event_timestamp", "customer_id"),
    "fraud_signals": ("signal_id", "detected_at", "transaction_id"),
}


@dataclass(frozen=True)
class StreamEvent:
    """Serialized event plus the stable Kinesis partition key and event ID."""

    event_id: str
    partition_key: str
    data: bytes


def build_stream_event(
    dataset: str,
    payload: Mapping[str, Any],
    *,
    source_file: str | None = None,
    source_row_number: int | None = None,
) -> StreamEvent:
    """Wrap one source row while preserving its original values for Silver checks.

    The transport event ID hashes the dataset, relative source file, row number,
    and canonical payload. Thus retries/replays of the same file row are stable,
    while two source rows with the same business key remain separate events for
    downstream duplicate-key quality checks. The business key is also exposed as
    ``source_event_id`` and remains in the unchanged payload.
    """
    if dataset not in _EVENT_FIELDS:
        raise ValueError(f"unsupported stream dataset: {dataset}")
    id_field, timestamp_field, partition_field = _EVENT_FIELDS[dataset]
    normalized_payload = _normalize_json(dict(payload))
    source_id = normalized_payload.get(id_field)
    canonical = json.dumps(
        {
            "dataset": dataset,
            "source_file": source_file,
            "source_row_number": source_row_number,
            "payload": normalized_payload,
        },
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    event_id = hashlib.sha256(canonical).hexdigest()

    partition_value = normalized_payload.get(partition_field)
    partition_key = str(partition_value).strip() if partition_value is not None else ""
    if not partition_key:
        partition_key = event_id
    if len(partition_key) > 256:
        partition_key = hashlib.sha256(partition_key.encode("utf-8")).hexdigest()

    event_time = normalized_payload.get(timestamp_field)
    envelope = {
        "schema_version": 1,
        "event_id": event_id,
        "event_type": dataset,
        "source_event_id": source_id,
        "source_file": source_file,
        "source_row_number": source_row_number,
        "occurred_at": event_time,
        "payload": normalized_payload,
    }
    data = json.dumps(
        envelope,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    return StreamEvent(event_id=event_id, partition_key=partition_key, data=data)


def _normalize_json(value: Any) -> Any:
    """Convert Arrow/Python values into strict JSON without losing bad numerics."""
    if isinstance(value, dict):
        return {str(key): _normalize_json(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_normalize_json(item) for item in value]
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc)
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    if hasattr(value, "item"):
        return _normalize_json(value.item())
    raise TypeError(f"unsupported event payload value: {type(value).__name__}")
