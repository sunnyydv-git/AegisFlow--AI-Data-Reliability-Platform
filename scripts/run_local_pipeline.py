"""Run a complete local Parquet-to-Silver batch without accessing AWS."""

from __future__ import annotations

import argparse
import json
import os
import sys
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from ingestion.batch.local import stage_batch
from processing.silver import transform_batch


def run_local_pipeline(
    *,
    source: Path,
    bronze_root: Path,
    output_root: Path,
    batch_id: str,
    ingest_date: date | None = None,
    event_start: str | None = None,
    event_end: str | None = None,
    spark: Any | None = None,
) -> dict[str, Any]:
    """Stage immutable Bronze input, run all Silver rules, and publish locally.

    Each invocation writes a unique attempt directory. The batch manifest is
    replaced atomically only after all Silver and quarantine outputs complete.
    Reusing ``batch_id`` with changed source bytes is rejected by ``stage_batch``.
    """
    source = source.resolve(strict=True)
    bronze_root = bronze_root.resolve()
    output_root = output_root.resolve()
    roots = (source, bronze_root, output_root)
    if len(set(roots)) != len(roots):
        raise ValueError("source, Bronze, and output roots must be different directories")
    for index, root in enumerate(roots):
        if any(root in other.parents or other in root.parents for other in roots[index + 1 :]):
            raise ValueError("source, Bronze, and output roots must not overlap")

    manifest = stage_batch(source, bronze_root, batch_id, ingest_date=ingest_date)
    owned_spark = spark is None
    if owned_spark:
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.master("local[1]")
            .appName("aegisflow-local-silver")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.pyspark.python", sys.executable)
            .config("spark.pyspark.driver.python", sys.executable)
            .config("spark.executorEnv.PYSPARK_PYTHON", sys.executable)
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")

    attempt_id = f"local-{uuid.uuid4().hex}"
    attempt_root = output_root / "attempts" / f"batch_id={batch_id}" / f"run_id={attempt_id}"
    cached: list[Any] = []
    try:
        files_by_dataset: dict[str, list[str]] = {}
        for entry in manifest.files:
            files_by_dataset.setdefault(entry.dataset, []).append(
                str(bronze_root / entry.bronze_key)
            )
        input_frames = {
            dataset: spark.read.parquet(*sorted(paths))
            for dataset, paths in files_by_dataset.items()
        }
        for dataset in ("transactions", "login_events"):
            if dataset in input_frames:
                partition_columns = [
                    name for name in ("year", "month") if name in input_frames[dataset].columns
                ]
                if partition_columns:
                    input_frames[dataset] = input_frames[dataset].drop(*partition_columns)

        results = transform_batch(
            input_frames,
            manifest.batch_id,
            event_start=event_start,
            event_end=event_end,
        )
        for result in results.values():
            result._labeled.persist()
            cached.append(result._labeled)

        quality: dict[str, dict[str, Any]] = {}
        output_locations: dict[str, dict[str, str]] = {}
        for dataset, result in results.items():
            metrics = result.metrics()
            if metrics["input_rows"] != metrics["accepted_rows"] + metrics["quarantined_rows"]:
                raise RuntimeError(f"quality metrics do not reconcile for dataset {dataset}")
            silver_path = attempt_root / "silver" / f"dataset={dataset}"
            quarantine_path = attempt_root / "quarantine" / f"dataset={dataset}"
            result.silver.drop("batch_id").write.mode("errorifexists").parquet(str(silver_path))
            result.quarantine.drop("batch_id").write.mode("errorifexists").parquet(
                str(quarantine_path)
            )
            quality[dataset] = metrics
            output_locations[dataset] = {
                "silver_uri": silver_path.resolve().as_uri(),
                "quarantine_uri": quarantine_path.resolve().as_uri(),
            }
    finally:
        for frame in cached:
            frame.unpersist()
        if owned_spark:
            spark.stop()

    marker = {
        "version": 1,
        "status": "SUCCEEDED",
        "batch_id": batch_id,
        "attempt_id": attempt_id,
        "bronze_manifest_uri": (bronze_root / manifest.marker_relative_path).resolve().as_uri(),
        "completed_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "outputs": output_locations,
        "quality": quality,
    }
    marker_path = output_root / "_manifests" / f"batch_id={batch_id}.json"
    marker_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = marker_path.with_name(marker_path.name + ".tmp")
    temporary.write_text(
        json.dumps(marker, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n",
        encoding="utf-8",
    )
    temporary.replace(marker_path)
    return marker


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source", type=Path, required=True, help="generator output with dataset folders"
    )
    parser.add_argument(
        "--bronze-root", type=Path, required=True, help="local immutable Bronze directory"
    )
    parser.add_argument(
        "--output-root", type=Path, required=True, help="local Silver/quarantine directory"
    )
    parser.add_argument(
        "--batch-id", required=True, help="stable ID used for replay and idempotency"
    )
    parser.add_argument(
        "--ingest-date",
        type=date.fromisoformat,
        help="UTC ingestion date (default: today)",
    )
    parser.add_argument("--event-start", help="optional inclusive ISO event date")
    parser.add_argument("--event-end", help="optional exclusive ISO event date")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    try:
        marker = run_local_pipeline(
            source=args.source,
            bronze_root=args.bronze_root,
            output_root=args.output_root,
            batch_id=args.batch_id,
            ingest_date=args.ingest_date,
            event_start=args.event_start,
            event_end=args.event_end,
        )
    except (OSError, RuntimeError, ValueError) as exc:
        raise SystemExit(f"local pipeline failed: {exc}") from exc
    counts = {
        dataset: {
            "input": quality["input_rows"],
            "accepted": quality["accepted_rows"],
            "quarantined": quality["quarantined_rows"],
        }
        for dataset, quality in marker["quality"].items()
    }
    print(
        json.dumps(
            {"status": marker["status"], "batch_id": marker["batch_id"], "quality": counts},
            indent=2,
        )
    )
    marker_path = args.output_root / "_manifests" / f"batch_id={args.batch_id}.json"
    print(f"Completion marker: {marker_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
