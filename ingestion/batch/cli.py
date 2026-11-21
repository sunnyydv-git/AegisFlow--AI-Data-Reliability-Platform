"""Command-line entry point for local staging and optional S3 publication."""

from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path

from ingestion.batch.local import SOURCE_DATASETS, stage_batch
from ingestion.batch.s3 import S3BatchUploader


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Stage AegisFlow Parquet input as a Bronze batch.")
    parser.add_argument("--source", type=Path, required=True, help="directory containing dataset subfolders")
    parser.add_argument("--bronze-root", type=Path, required=True, help="local immutable Bronze directory")
    parser.add_argument("--batch-id", required=True, help="stable ID used for replay and idempotency")
    parser.add_argument("--ingest-date", type=date.fromisoformat, help="UTC ingestion date (default: today)")
    parser.add_argument("--dataset", action="append", choices=sorted(SOURCE_DATASETS), help="limit to named dataset; repeatable")
    parser.add_argument("--s3-bucket", help="optional existing bucket; enables S3 upload")
    parser.add_argument("--s3-prefix", default="aegisflow/bronze", help="S3 key prefix")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    if args.s3_prefix.startswith("/") or ".." in Path(args.s3_prefix).parts:
        raise SystemExit("--s3-prefix must be a relative S3 key prefix")
    manifest = stage_batch(
        args.source,
        args.bronze_root,
        args.batch_id,
        ingest_date=args.ingest_date,
        datasets=set(args.dataset) if args.dataset else None,
    )
    if args.s3_bucket:
        marker = S3BatchUploader().upload(args.bronze_root, manifest, args.s3_bucket, args.s3_prefix)
        print(f"Published {len(manifest.files)} files; completion marker: {marker}")
    else:
        print(f"Staged {len(manifest.files)} files; manifest: {args.bronze_root / manifest.marker_relative_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
