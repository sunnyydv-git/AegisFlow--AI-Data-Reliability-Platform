"""Tests for local batch staging and the dependency-injected S3 adapter."""

from __future__ import annotations

import hashlib
from datetime import date
from pathlib import Path

import pytest

from ingestion.batch import BatchConflictError, S3BatchUploader, read_manifest, stage_batch


def _source_file(root: Path, dataset: str, relative: str, content: bytes) -> Path:
    path = root / dataset / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return path


def test_stage_preserves_partition_keys_and_skips_csv(tmp_path: Path) -> None:
    source = tmp_path / "input"
    _source_file(source, "customers", "customers.parquet", b"customer parquet")
    _source_file(source, "transactions", "year=2026/month=01/part-00000.parquet", b"transaction parquet")
    _source_file(source, "transactions", "year=2026/month=01/part-00000.csv", b"duplicate representation")
    bronze = tmp_path / "bronze"

    manifest = stage_batch(source, bronze, "dev-001", ingest_date=date(2026, 11, 21))

    assert [item.dataset for item in manifest.files] == ["customers", "transactions"]
    transaction = manifest.files[1]
    assert transaction.bronze_key == (
        "source=transactions/ingest_date=2026-11-21/batch_id=dev-001/"
        "year=2026/month=01/part-00000.parquet"
    )
    staged = bronze / transaction.bronze_key
    assert staged.read_bytes() == b"transaction parquet"
    assert transaction.sha256 == hashlib.sha256(staged.read_bytes()).hexdigest()
    assert (bronze / manifest.marker_relative_path).is_file()
    assert read_manifest(bronze / manifest.marker_relative_path) == manifest


def test_repeating_same_batch_is_idempotent_and_changed_input_conflicts(tmp_path: Path) -> None:
    source = tmp_path / "input"
    path = _source_file(source, "customers", "customers.parquet", b"same")
    bronze = tmp_path / "bronze"

    first = stage_batch(source, bronze, "batch-1", ingest_date=date(2026, 11, 21))
    second = stage_batch(source, bronze, "batch-1", ingest_date=date(2026, 11, 21))
    assert second == first

    path.write_bytes(b"changed")
    with pytest.raises(BatchConflictError, match="already exists"):
        stage_batch(source, bronze, "batch-1", ingest_date=date(2026, 11, 21))


def test_stage_rejects_unsafe_batch_id_and_empty_source(tmp_path: Path) -> None:
    source = tmp_path / "input"
    source.mkdir()
    with pytest.raises(ValueError, match="batch_id"):
        stage_batch(source, tmp_path / "bronze", "../bad")
    with pytest.raises(ValueError, match="no Parquet"):
        stage_batch(source, tmp_path / "bronze", "valid-1")


class _NotFound(Exception):
    response = {"Error": {"Code": "404"}}


class _MemoryS3:
    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], tuple[bytes, dict[str, str]]] = {}
        self.calls: list[tuple[str, str]] = []

    def head_object(self, *, Bucket: str, Key: str) -> dict[str, object]:
        try:
            body, metadata = self.objects[(Bucket, Key)]
        except KeyError as exc:
            raise _NotFound from exc
        return {"ContentLength": len(body), "Metadata": metadata}

    def upload_file(
        self, filename: str, bucket: str, key: str, *, ExtraArgs: dict[str, object]
    ) -> None:
        self.calls.append(("file", key))
        self.objects[(bucket, key)] = (
            Path(filename).read_bytes(),
            dict(ExtraArgs["Metadata"]),  # type: ignore[arg-type]
        )

    def put_object(self, **kwargs: object) -> None:
        bucket = str(kwargs["Bucket"])
        key = str(kwargs["Key"])
        body = kwargs["Body"]
        assert isinstance(body, bytes)
        self.calls.append(("manifest", key))
        metadata = kwargs["Metadata"]
        assert isinstance(metadata, dict)
        self.objects[(bucket, key)] = (body, metadata)


def test_s3_upload_publishes_manifest_last_and_is_idempotent(tmp_path: Path) -> None:
    source = tmp_path / "input"
    _source_file(source, "customers", "customers.parquet", b"parquet-bytes")
    bronze = tmp_path / "bronze"
    manifest = stage_batch(source, bronze, "batch-s3", ingest_date=date(2026, 11, 21))
    client = _MemoryS3()
    uploader = S3BatchUploader(client)

    marker_uri = uploader.upload(bronze, manifest, "aegisflow-example", "demo/bronze")

    assert marker_uri == "s3://aegisflow-example/demo/bronze/_manifests/batch_id=batch-s3.json"
    assert client.calls[-1] == ("manifest", "demo/bronze/_manifests/batch_id=batch-s3.json")
    call_count = len(client.calls)
    assert uploader.upload(bronze, manifest, "aegisflow-example", "demo/bronze") == marker_uri
    assert len(client.calls) == call_count


def test_s3_upload_rejects_modified_staged_file(tmp_path: Path) -> None:
    source = tmp_path / "input"
    _source_file(source, "customers", "customers.parquet", b"before")
    bronze = tmp_path / "bronze"
    manifest = stage_batch(source, bronze, "batch-tamper", ingest_date=date(2026, 11, 21))
    (bronze / manifest.files[0].bronze_key).write_bytes(b"after")

    with pytest.raises(ValueError, match="no longer matches"):
        S3BatchUploader(_MemoryS3()).upload(bronze, manifest, "bucket", "prefix")


def test_s3_upload_rejects_unsafe_prefix(tmp_path: Path) -> None:
    source = tmp_path / "input"
    _source_file(source, "customers", "customers.parquet", b"parquet")
    bronze = tmp_path / "bronze"
    manifest = stage_batch(source, bronze, "batch-prefix", ingest_date=date(2026, 11, 21))

    with pytest.raises(ValueError, match="relative S3 key prefix"):
        S3BatchUploader(_MemoryS3()).upload(bronze, manifest, "bucket", "../outside")
