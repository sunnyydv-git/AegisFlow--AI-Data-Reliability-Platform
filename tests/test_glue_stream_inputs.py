"""Validation tests for the optional Glue streaming-marker argument."""

from __future__ import annotations

import json

import pytest

from processing.glue.silver_batch_job import _parse_stream_manifest_uris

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
