"""Deterministic, bounded iteration over generated Parquet event datasets."""

from __future__ import annotations

from pathlib import Path
from typing import Iterator

from ingestion.streaming.events import StreamEvent, build_stream_event

SUPPORTED_DATASETS = frozenset({"transactions", "login_events", "fraud_signals"})


def iter_parquet_events(
    source: Path,
    dataset: str,
    *,
    max_events: int,
    batch_size: int = 1_000,
) -> Iterator[StreamEvent]:
    """Yield at most ``max_events`` from one file or a dataset directory."""
    if dataset not in SUPPORTED_DATASETS:
        raise ValueError(f"unsupported stream dataset: {dataset}")
    if max_events <= 0:
        raise ValueError("max_events must be positive")
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    root = source.resolve(strict=True)
    if root.is_file():
        files = [root] if root.suffix.lower() == ".parquet" else []
    elif root.is_dir():
        files = sorted(root.rglob("*.parquet"))
    else:
        files = []
    if not files:
        raise ValueError(f"no Parquet files found at {root}")

    try:
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise RuntimeError(
            "Parquet event input requires pyarrow; install -e '.[stream]'"
        ) from exc

    emitted = 0
    for path in files:
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"Parquet input must be a regular file: {path}")
        parquet = pq.ParquetFile(path)
        source_file = path.relative_to(root).as_posix() if root.is_dir() else path.name
        source_row_number = 0
        for batch in parquet.iter_batches(batch_size=batch_size):
            for row in batch.to_pylist():
                yield build_stream_event(
                    dataset,
                    row,
                    source_file=source_file,
                    source_row_number=source_row_number,
                )
                source_row_number += 1
                emitted += 1
                if emitted >= max_events:
                    return
