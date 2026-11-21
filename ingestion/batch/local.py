"""Stage generator Parquet outputs into an immutable local Bronze batch."""

from __future__ import annotations

import hashlib
import re
import shutil
from datetime import date, datetime, timezone
from pathlib import Path

from ingestion.batch.manifest import BatchManifest, ManifestFile, build_manifest

SOURCE_DATASETS = frozenset(
    {"customers", "merchants", "devices", "transactions", "login_events", "fraud_signals"}
)
_BATCH_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


class BatchConflictError(RuntimeError):
    """Raised when a batch ID or Bronze object already has different content."""


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def stage_batch(
    source_root: Path,
    bronze_root: Path,
    batch_id: str,
    *,
    ingest_date: date | None = None,
    datasets: set[str] | None = None,
) -> BatchManifest:
    """Copy Parquet source files into Bronze and publish a local manifest.

    Only files beneath known generator dataset directories are considered.
    CSV siblings are ignored so `format=both` does not ingest each record twice.
    Repeating an identical call with the same batch ID is safe; reusing that ID
    for changed inputs raises :class:`BatchConflictError`.
    """
    source_root = source_root.resolve(strict=True)
    bronze_root = bronze_root.resolve()
    if not source_root.is_dir():
        raise ValueError(f"source root is not a directory: {source_root}")
    if source_root == bronze_root or source_root in bronze_root.parents:
        raise ValueError("Bronze root must not be inside the source root")
    if not _BATCH_ID_PATTERN.fullmatch(batch_id):
        raise ValueError("batch_id must be 1-128 safe ASCII letters, digits, '.', '_' or '-'")
    selected = datasets or set(SOURCE_DATASETS)
    unknown = selected - SOURCE_DATASETS
    if unknown:
        raise ValueError(f"unsupported dataset name(s): {sorted(unknown)}")
    run_date = ingest_date or datetime.now(timezone.utc).date()

    sources: list[tuple[str, Path, str]] = []
    for dataset in sorted(selected):
        folder = source_root / dataset
        if not folder.exists():
            continue
        if folder.is_symlink() or not folder.is_dir():
            raise ValueError(f"dataset path must be a regular directory: {folder}")
        for path in sorted(folder.rglob("*.parquet")):
            if path.is_symlink() or not path.is_file():
                raise ValueError(f"source file must be regular and not a symlink: {path}")
            relative = path.relative_to(folder).as_posix()
            bronze_key = (
                f"source={dataset}/ingest_date={run_date.isoformat()}"
                f"/batch_id={batch_id}/{relative}"
            )
            sources.append((dataset, path, bronze_key))
    if not sources:
        raise ValueError(f"no Parquet files found under {source_root}")

    manifest_files = tuple(
        ManifestFile(
            dataset=dataset,
            source_path=source.relative_to(source_root).as_posix(),
            bronze_key=bronze_key,
            size_bytes=source.stat().st_size,
            sha256=_sha256(source),
        )
        for dataset, source, bronze_key in sources
    )
    manifest = build_manifest(batch_id, run_date, manifest_files)
    marker_path = bronze_root / manifest.marker_relative_path
    if marker_path.exists():
        from ingestion.batch.manifest import read_manifest

        previous = read_manifest(marker_path)
        if (
            previous.batch_id != manifest.batch_id
            or previous.ingest_date != manifest.ingest_date
            or previous.files != manifest.files
        ):
            raise BatchConflictError(f"batch_id already exists with different content: {batch_id}")
        return previous

    for (_, source, bronze_key), entry in zip(sources, manifest.files, strict=True):
        target = bronze_root / bronze_key
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists():
            if target.is_file() and target.stat().st_size == entry.size_bytes and _sha256(target) == entry.sha256:
                continue
            raise BatchConflictError(f"Bronze object exists with different content: {target}")
        temporary = target.with_name(target.name + ".tmp")
        with source.open("rb") as source_stream, temporary.open("wb") as target_stream:
            shutil.copyfileobj(source_stream, target_stream, length=1024 * 1024)
        if _sha256(temporary) != entry.sha256:
            temporary.unlink(missing_ok=True)
            raise OSError(f"source changed while staging: {source}")
        temporary.replace(target)

    # The manifest is the local completion marker and is written last.
    manifest.write(marker_path)
    return manifest
