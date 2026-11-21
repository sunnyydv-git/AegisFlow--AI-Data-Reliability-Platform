"""Versioned metadata contract for an immutable ingested batch."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

MANIFEST_VERSION = 1


@dataclass(frozen=True)
class ManifestFile:
    """One source file and its stable Bronze-relative location."""

    dataset: str
    source_path: str
    bronze_key: str
    size_bytes: int
    sha256: str


@dataclass(frozen=True)
class BatchManifest:
    """Batch identity, ingestion date, and checksummed source file inventory."""

    batch_id: str
    ingest_date: str
    created_at_utc: str
    files: tuple[ManifestFile, ...]
    version: int = MANIFEST_VERSION

    @property
    def marker_relative_path(self) -> str:
        """Path of the completion marker relative to the Bronze root."""
        return f"_manifests/batch_id={self.batch_id}.json"

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-compatible representation with stable field order."""
        value = asdict(self)
        value["files"] = [asdict(item) for item in self.files]
        return value

    def to_bytes(self) -> bytes:
        """Serialize deterministically so retries produce the same marker."""
        return (json.dumps(self.to_dict(), indent=2, sort_keys=True) + "\n").encode("utf-8")

    def write(self, path: Path) -> None:
        """Atomically write this manifest to a local completion-marker path."""
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(path.name + ".tmp")
        temporary.write_bytes(self.to_bytes())
        temporary.replace(path)


def build_manifest(
    batch_id: str,
    ingest_date: date,
    files: tuple[ManifestFile, ...],
    created_at: datetime | None = None,
) -> BatchManifest:
    """Create a manifest using a supplied or current UTC timestamp."""
    timestamp = created_at or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        raise ValueError("created_at must be timezone-aware")
    timestamp = timestamp.astimezone(timezone.utc).replace(microsecond=0)
    return BatchManifest(
        batch_id=batch_id,
        ingest_date=ingest_date.isoformat(),
        created_at_utc=timestamp.isoformat().replace("+00:00", "Z"),
        files=tuple(sorted(files, key=lambda item: (item.dataset, item.source_path))),
    )


def read_manifest(path: Path) -> BatchManifest:
    """Read and validate a versioned batch manifest from JSON."""
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict) or raw.get("version") != MANIFEST_VERSION:
        raise ValueError(f"unsupported or malformed batch manifest: {path}")
    try:
        files = tuple(ManifestFile(**item) for item in raw["files"])
        manifest = BatchManifest(
            batch_id=raw["batch_id"],
            ingest_date=date.fromisoformat(raw["ingest_date"]).isoformat(),
            created_at_utc=raw["created_at_utc"],
            files=files,
            version=raw["version"],
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"malformed batch manifest: {path}") from exc
    if not manifest.files:
        raise ValueError(f"batch manifest has no files: {path}")
    return manifest
