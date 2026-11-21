"""Publish a completed local Bronze batch to Amazon S3."""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

from ingestion.batch.manifest import BatchManifest


class S3BatchUploader:
    """Upload files idempotently and publish the S3 manifest last.

    A client may be injected for local tests. If omitted, boto3 is imported
    lazily and uses its normal AWS credential chain; this module never reads or
    stores access keys itself.
    """

    def __init__(self, s3_client: Any | None = None) -> None:
        if s3_client is None:
            try:
                import boto3
            except ImportError as exc:
                raise RuntimeError("S3 upload requires the optional 'aws' extra: pip install .[aws]") from exc
            s3_client = boto3.client("s3")
        self._client = s3_client

    def upload(self, bronze_root: Path, manifest: BatchManifest, bucket: str, prefix: str) -> str:
        """Upload a batch and return the S3 URI of its completion marker."""
        if not bucket or "/" in bucket:
            raise ValueError("bucket must be a non-empty S3 bucket name")
        if prefix.startswith("/") or "\\" in prefix or any(
            part in {".", ".."} for part in prefix.split("/")
        ):
            raise ValueError("prefix must be a relative S3 key prefix without dot segments")
        prefix = prefix.strip("/")
        root = bronze_root.resolve(strict=True)
        marker_path = root / manifest.marker_relative_path
        if not marker_path.is_file():
            raise ValueError(f"local completion marker is missing: {marker_path}")
        if marker_path.read_bytes() != manifest.to_bytes():
            raise ValueError(f"local completion marker differs from manifest: {marker_path}")

        marker_body = manifest.to_bytes()
        marker_hash = hashlib.sha256(marker_body).hexdigest()
        marker_key = _join_key(prefix, manifest.marker_relative_path)
        marker_already_published = self._object_matches(
            bucket, marker_key, marker_hash, len(marker_body)
        )

        for entry in manifest.files:
            source = (root / entry.bronze_key).resolve(strict=True)
            if root not in source.parents or not source.is_file():
                raise ValueError(f"manifest path escapes Bronze root or is not a file: {entry.bronze_key}")
            digest = _sha256(source)
            if digest != entry.sha256 or source.stat().st_size != entry.size_bytes:
                raise ValueError(f"staged file no longer matches manifest: {entry.bronze_key}")
            key = _join_key(prefix, entry.bronze_key)
            if self._object_matches(bucket, key, entry.sha256, entry.size_bytes):
                continue
            self._client.upload_file(
                str(source),
                bucket,
                key,
                ExtraArgs={"Metadata": {"sha256": entry.sha256}},
            )

        if not marker_already_published:
            self._client.put_object(
                Bucket=bucket,
                Key=marker_key,
                Body=marker_body,
                ContentType="application/json",
                Metadata={"sha256": marker_hash},
            )
        return f"s3://{bucket}/{marker_key}"

    def _object_matches(self, bucket: str, key: str, digest: str, size: int) -> bool:
        try:
            response = self._client.head_object(Bucket=bucket, Key=key)
        except Exception as exc:
            if _is_not_found(exc):
                return False
            raise
        metadata = response.get("Metadata", {})
        if response.get("ContentLength") == size and metadata.get("sha256") == digest:
            return True
        raise ValueError(f"S3 object already exists with different content: s3://{bucket}/{key}")


def _join_key(prefix: str, relative_key: str) -> str:
    return f"{prefix}/{relative_key}" if prefix else relative_key


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _is_not_found(exc: Exception) -> bool:
    response = getattr(exc, "response", None)
    code = response.get("Error", {}).get("Code") if isinstance(response, dict) else None
    return code in {"404", "NoSuchKey", "NotFound"}
