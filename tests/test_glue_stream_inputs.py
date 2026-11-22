"""Validation tests for the optional Glue streaming-marker argument."""

from __future__ import annotations

import json

import pytest

from processing.glue import silver_batch_job
from processing.glue.silver_batch_job import InputBatch, _parse_stream_manifest_uris

_MARKER_ID = "a" * 64
_MARKER = (
    "s3://landing-bucket/landing/_manifests/stream=demo/"
    f"shard=shardId-000000000000/batch_id={_MARKER_ID}.json"
)


def test_stream_markers_are_optional_for_batch_runs() -> None:
    assert _parse_stream_manifest_uris(None) == ()
    assert _parse_stream_manifest_uris("") == ()
    assert _parse_stream_manifest_uris("   ") == ()


def test_stream_markers_are_sorted_for_deterministic_publication() -> None:
    other = _MARKER.replace("landing-bucket", "another-bucket")
    assert _parse_stream_manifest_uris(json.dumps([other, _MARKER])) == tuple(
        sorted((other, _MARKER))
    )


@pytest.mark.parametrize(
    "value",
    [
        "not-json",
        "{}",
        "[]",
        '["s3://bucket/_manifests/stream=x/shard=y/batch_id='
        + _MARKER_ID
        + '.json", 3]',
        json.dumps([_MARKER, _MARKER]),
        json.dumps(["https://bucket/key"]),
        json.dumps(
            ["s3://bucket/_manifests/stream=/shard=shardId-1/batch_id=" + _MARKER_ID + ".json"]
        ),
        json.dumps(["s3://bucket/_manifests/stream=x/shard=y/batch_id=bad.json"]),
    ],
)
def test_invalid_stream_marker_arguments_are_rejected(value: str) -> None:
    with pytest.raises(ValueError):
        _parse_stream_manifest_uris(value)


def test_batch_input_loader_preserves_all_parquet_datasets(monkeypatch: pytest.MonkeyPatch) -> None:
    batch = InputBatch(
        batch_id="batch-1",
        manifest_uri="s3://bucket/bronze/_manifests/batch_id=batch-1.json",
        bronze_prefix="bronze",
        files={
            "customers": ("s3://bucket/customers.parquet",),
            "transactions": ("s3://bucket/transactions.parquet",),
        },
    )
    loaded: list[str] = []

    def read_dataset(_spark: object, dataset: str, _uris: tuple[str, ...]) -> str:
        loaded.append(dataset)
        return f"frame:{dataset}"

    monkeypatch.setattr(silver_batch_job, "_read_dataset", read_dataset)
    frames = silver_batch_job._load_input_frames(object(), object(), batch, ())

    assert frames == {"customers": "frame:customers", "transactions": "frame:transactions"}
    assert loaded == ["customers", "transactions"]


def test_stream_input_loader_combines_dimensions_and_landed_facts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    batch = InputBatch(
        batch_id="batch-1",
        manifest_uri="s3://bucket/bronze/_manifests/batch_id=batch-1.json",
        bronze_prefix="bronze",
        files={
            "customers": ("s3://bucket/customers.parquet",),
            "merchants": ("s3://bucket/merchants.parquet",),
            "devices": ("s3://bucket/devices.parquet",),
            "transactions": ("s3://bucket/transactions.parquet",),
        },
    )
    loaded: list[tuple[str, object]] = []
    marker_uris = ("s3://bucket/accepted/events.jsonl",)

    def read_dataset(_spark: object, dataset: str, _uris: tuple[str, ...]) -> str:
        return f"dimension:{dataset}"

    def resolve_markers(_s3: object, markers: tuple[str, ...]) -> tuple[str, ...]:
        assert markers == (_MARKER,)
        return marker_uris

    def read_events(_spark: object, uris: tuple[str, ...], dataset: str) -> str:
        loaded.append((dataset, uris))
        return f"stream:{dataset}"

    monkeypatch.setattr(silver_batch_job, "_read_dataset", read_dataset)
    monkeypatch.setattr(silver_batch_job, "published_event_uris", resolve_markers)
    monkeypatch.setattr(silver_batch_job, "read_streaming_events", read_events)
    frames = silver_batch_job._load_input_frames(object(), object(), batch, (_MARKER,))

    assert frames == {
        "customers": "dimension:customers",
        "merchants": "dimension:merchants",
        "devices": "dimension:devices",
        "transactions": "stream:transactions",
        "login_events": "stream:login_events",
        "fraud_signals": "stream:fraud_signals",
    }
    assert loaded == [
        (dataset, marker_uris)
        for dataset in ("transactions", "login_events", "fraud_signals")
    ]


def test_stream_input_loader_requires_dimensions_if_no_facts_landed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    batch = InputBatch("batch-1", "s3://bucket/marker", "bronze", {})
    monkeypatch.setattr(silver_batch_job, "published_event_uris", lambda _s3, _markers: ())

    with pytest.raises(ValueError, match="dimension snapshots"):
        silver_batch_job._load_input_frames(object(), object(), batch, (_MARKER,))
