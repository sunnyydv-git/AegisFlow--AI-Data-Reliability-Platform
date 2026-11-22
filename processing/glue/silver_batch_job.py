"""AWS Glue driver for manifested Bronze-to-Silver batch publication."""

from __future__ import annotations

import hashlib
import json
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Any
from urllib.parse import urlsplit

from processing.silver import published_event_uris, read_streaming_events, transform_batch

_BATCH_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_DATASETS = frozenset(
    {"customers", "merchants", "devices", "transactions", "login_events", "fraud_signals"}
)
_QUALITY_METRIC_NAMESPACE = "AegisFlow/DataQuality"


@dataclass(frozen=True)
class InputBatch:
    batch_id: str
    manifest_uri: str
    bronze_prefix: str
    files: dict[str, tuple[str, ...]]


def _quality_emf_event(
    *,
    dataset: str,
    metrics: dict[str, Any],
    batch_id: str,
    job_name: str,
    job_run_id: str,
    timestamp_ms: int | None = None,
) -> dict[str, Any]:
    """Build a CloudWatch Embedded Metric Format event with bounded dimensions."""
    metric_values = {
        "InputRows": metrics["input_rows"],
        "AcceptedRows": metrics["accepted_rows"],
        "QuarantinedRows": metrics["quarantined_rows"],
        **{
            f"Rule_{code}": count
            for code, count in sorted(metrics.get("rule_counts", {}).items())
        },
    }
    if any(
        isinstance(value, bool) or not isinstance(value, int) or value < 0
        for value in metric_values.values()
    ):
        raise ValueError("quality EMF metrics must be non-negative integers")
    if timestamp_ms is None:
        timestamp_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    return {
        "_aws": {
            "Timestamp": timestamp_ms,
            "CloudWatchMetrics": [
                {
                    "Namespace": _QUALITY_METRIC_NAMESPACE,
                    "Dimensions": [["dataset", "glue_job_name"]],
                    "Metrics": [{"Name": name, "Unit": "Count"} for name in metric_values],
                }
            ],
        },
        "dataset": dataset,
        "glue_job_name": job_name,
        "batch_id": batch_id,
        "glue_job_run_id": job_run_id,
        **metric_values,
    }


def _emit_quality_metrics(
    quality: dict[str, dict[str, Any]], batch_id: str, job_name: str, job_run_id: str
) -> None:
    """Write one EMF log event per published dataset; CloudWatch extracts metrics."""
    for dataset, metrics in sorted(quality.items()):
        event = _quality_emf_event(
            dataset=dataset,
            metrics=metrics,
            batch_id=batch_id,
            job_name=job_name,
            job_run_id=job_run_id,
        )
        print(json.dumps(event, sort_keys=True, separators=(",", ":"), allow_nan=False))


def _parse_s3_uri(uri: str) -> tuple[str, str]:
    parsed = urlsplit(uri)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.startswith("/"):
        raise ValueError("S3 URI must have the form s3://bucket/key")
    if parsed.query or parsed.fragment:
        raise ValueError("S3 URI must not include a query string or fragment")
    key = parsed.path.lstrip("/")
    if not key or "\\" in key or any(part in {".", ".."} for part in key.split("/")):
        raise ValueError("S3 URI key must be non-empty and contain no dot segments")
    return parsed.netloc, key


def _parse_stream_manifest_uris(serialized: str | None) -> tuple[str, ...]:
    """Parse optional Step Functions JSON input listing completed Kinesis markers."""
    if not serialized or not serialized.strip():
        return ()
    try:
        values = json.loads(serialized)
    except json.JSONDecodeError as exc:
        raise ValueError("STREAM_MANIFEST_URIS must be a JSON array of S3 URIs") from exc
    if not isinstance(values, list) or not values:
        raise ValueError("STREAM_MANIFEST_URIS must be a non-empty JSON array")
    if any(not isinstance(value, str) for value in values):
        raise ValueError("STREAM_MANIFEST_URIS entries must be S3 URI strings")
    if len(set(values)) != len(values):
        raise ValueError("STREAM_MANIFEST_URIS must not contain duplicate markers")
    for uri in values:
        _, key = _parse_s3_uri(uri)
        parts = key.split("/")
        marker_index = len(parts) - 4
        if (
            any(not part for part in parts)
            or marker_index < 0
            or parts[marker_index] != "_manifests"
            or not re.fullmatch(r"stream=[A-Za-z0-9_-]+", parts[marker_index + 1])
            or not re.fullmatch(r"shard=[A-Za-z0-9_-]+", parts[marker_index + 2])
            or not re.fullmatch(r"batch_id=[0-9a-f]{64}\.json", parts[marker_index + 3])
        ):
            raise ValueError(f"not a supported Kinesis completion marker: {uri}")
    return tuple(sorted(values))


def _read_and_validate_manifest(
    s3: Any, manifest_uri: str, expected_batch_id: str
) -> InputBatch:
    if not _BATCH_ID.fullmatch(expected_batch_id):
        raise ValueError("batch_id must be 1-128 safe ASCII letters, digits, '.', '_' or '-'")
    bucket, marker_key = _parse_s3_uri(manifest_uri)
    marker_suffix = f"_manifests/batch_id={expected_batch_id}.json"
    if marker_key != marker_suffix and not marker_key.endswith(f"/{marker_suffix}"):
        raise ValueError("manifest URI must point to the completion marker for this batch_id")
    bronze_prefix = marker_key[: -len(marker_suffix)].rstrip("/")

    response = s3.get_object(Bucket=bucket, Key=marker_key)
    try:
        manifest = json.loads(response["Body"].read().decode("utf-8"))
    finally:
        response["Body"].close()
    if not isinstance(manifest, dict) or manifest.get("version") != 1:
        raise ValueError("unsupported or malformed Bronze manifest")
    if manifest.get("batch_id") != expected_batch_id:
        raise ValueError("manifest batch_id does not match the workflow input")
    if not isinstance(manifest.get("files"), list) or not manifest["files"]:
        raise ValueError("Bronze manifest must contain at least one file")

    grouped: dict[str, list[str]] = {}
    seen_keys: set[str] = set()
    for entry in manifest["files"]:
        if not isinstance(entry, dict):
            raise ValueError("manifest file entries must be objects")
        dataset = entry.get("dataset")
        relative_key = entry.get("bronze_key")
        size_bytes = entry.get("size_bytes")
        sha256 = entry.get("sha256")
        if dataset not in _DATASETS:
            raise ValueError(f"unsupported dataset in manifest: {dataset!r}")
        if (
            not isinstance(relative_key, str)
            or not relative_key
            or "\\" in relative_key
            or PurePosixPath(relative_key).is_absolute()
            or any(part in {".", ".."} for part in relative_key.split("/"))
            or not relative_key.startswith(f"source={dataset}/")
        ):
            raise ValueError(f"invalid Bronze key for dataset {dataset!r}")
        if relative_key in seen_keys:
            raise ValueError(f"duplicate Bronze key in manifest: {relative_key}")
        if isinstance(size_bytes, bool) or not isinstance(size_bytes, int) or size_bytes < 0:
            raise ValueError(f"invalid size_bytes for {relative_key}")
        if not isinstance(sha256, str) or not _SHA256.fullmatch(sha256):
            raise ValueError(f"invalid SHA-256 value for {relative_key}")

        seen_keys.add(relative_key)
        object_key = f"{bronze_prefix}/{relative_key}" if bronze_prefix else relative_key
        head = s3.head_object(Bucket=bucket, Key=object_key)
        metadata = {str(k).lower(): v for k, v in head.get("Metadata", {}).items()}
        if head.get("ContentLength") != size_bytes or metadata.get("sha256") != sha256:
            raise ValueError(f"Bronze object does not match its manifest: s3://{bucket}/{object_key}")
        grouped.setdefault(dataset, []).append(f"s3://{bucket}/{object_key}")

    return InputBatch(
        batch_id=expected_batch_id,
        manifest_uri=manifest_uri,
        bronze_prefix=bronze_prefix,
        files={name: tuple(sorted(paths)) for name, paths in grouped.items()},
    )


def _validate_output_prefix(output_prefix: str, bronze_prefix: str, same_bucket: bool) -> str:
    if not output_prefix or output_prefix.startswith("/") or "\\" in output_prefix:
        raise ValueError("output_prefix must be a non-empty relative S3 key prefix")
    parts = output_prefix.strip("/").split("/")
    if not output_prefix.strip("/") or any(part in {".", ".."} for part in parts):
        raise ValueError("output_prefix must not contain dot segments")
    normalized = "/".join(parts)
    if same_bucket and bronze_prefix and (
        normalized == bronze_prefix
        or normalized.startswith(f"{bronze_prefix}/")
        or bronze_prefix.startswith(f"{normalized}/")
    ):
        raise ValueError("output_prefix must not overlap the Bronze input prefix")
    return normalized


def _write_frame(frame: Any, uri: str) -> None:
    frame.write.mode("errorifexists").parquet(uri)


def _read_dataset(spark: Any, dataset: str, uris: tuple[str, ...]) -> Any:
    frame = spark.read.parquet(*uris)
    # The generator stores year/month in Hive paths for these two facts, not
    # in their Arrow file schemas. Spark can infer them from explicit S3 paths.
    if dataset in {"transactions", "login_events"}:
        partition_columns = [name for name in ("year", "month") if name in frame.columns]
        if partition_columns:
            frame = frame.drop(*partition_columns)
    return frame


def _load_input_frames(
    spark: Any,
    s3: Any,
    batch: InputBatch,
    stream_manifest_uris: tuple[str, ...],
) -> dict[str, Any]:
    """Load batch Parquet inputs or combine Bronze dimensions with landed facts."""
    if not stream_manifest_uris:
        return {
            dataset: _read_dataset(spark, dataset, uris)
            for dataset, uris in batch.files.items()
        }

    dimension_datasets = {"customers", "merchants", "devices"}
    input_frames = {
        dataset: _read_dataset(spark, dataset, uris)
        for dataset, uris in batch.files.items()
        if dataset in dimension_datasets
    }
    event_uris = published_event_uris(s3, stream_manifest_uris)
    if event_uris:
        input_frames.update(
            {
                dataset: read_streaming_events(spark, event_uris, dataset)
                for dataset in ("transactions", "login_events", "fraud_signals")
            }
        )
    if not input_frames:
        raise ValueError(
            "stream processing requires accepted dimension snapshots in the Bronze manifest"
        )
    return input_frames


def _glue_type(data_type: Any) -> str:
    from pyspark.sql.types import (
        ArrayType,
        BinaryType,
        BooleanType,
        ByteType,
        DateType,
        DecimalType,
        DoubleType,
        FloatType,
        IntegerType,
        LongType,
        ShortType,
        StringType,
        TimestampType,
    )

    if isinstance(data_type, StringType):
        return "string"
    if isinstance(data_type, BooleanType):
        return "boolean"
    if isinstance(data_type, (ByteType, ShortType, IntegerType)):
        return "int"
    if isinstance(data_type, LongType):
        return "bigint"
    if isinstance(data_type, FloatType):
        return "float"
    if isinstance(data_type, DoubleType):
        return "double"
    if isinstance(data_type, DecimalType):
        return data_type.simpleString()
    if isinstance(data_type, DateType):
        return "date"
    if isinstance(data_type, TimestampType):
        return "timestamp"
    if isinstance(data_type, BinaryType):
        return "binary"
    if isinstance(data_type, ArrayType):
        return f"array<{_glue_type(data_type.elementType)}>"
    raise TypeError(f"unsupported Spark type for Glue Catalog: {data_type.simpleString()}")


def _parquet_storage_descriptor(frame: Any, location: str) -> dict[str, Any]:
    columns = [
        {"Name": field.name, "Type": _glue_type(field.dataType)}
        for field in frame.schema.fields
        if field.name != "batch_id"
    ]
    return {
        "Columns": columns,
        "Location": location,
        "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
        "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
        "SerdeInfo": {
            "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
            "Parameters": {"serialization.format": "1"},
        },
        "Parameters": {"classification": "parquet"},
    }


def _is_entity_not_found(exc: Exception) -> bool:
    response = getattr(exc, "response", None)
    code = response.get("Error", {}).get("Code") if isinstance(response, dict) else None
    return code == "EntityNotFoundException"


def _register_parquet_table_and_partition(
    glue: Any,
    database: str,
    table_name: str,
    frame: Any,
    table_location: str,
    partition_location: str,
    batch_id: str,
    run_id: str,
) -> None:
    partition_keys = [
        {"Name": "batch_id", "Type": "string"},
        {"Name": "run_id", "Type": "string"},
    ]
    table_input = {
        "Name": table_name,
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {"EXTERNAL": "TRUE", "classification": "parquet"},
        "PartitionKeys": partition_keys,
        "StorageDescriptor": _parquet_storage_descriptor(frame, table_location),
    }
    try:
        existing = glue.get_table(DatabaseName=database, Name=table_name)["Table"]
    except Exception as exc:
        if not _is_entity_not_found(exc):
            raise
        glue.create_table(DatabaseName=database, TableInput=table_input)
    else:
        existing_columns = [
            (column["Name"], column["Type"])
            for column in existing["StorageDescriptor"].get("Columns", [])
        ]
        expected_columns = [
            (column["Name"], column["Type"])
            for column in table_input["StorageDescriptor"]["Columns"]
        ]
        existing_partition_keys = [
            (key.get("Name"), key.get("Type")) for key in existing.get("PartitionKeys", [])
        ]
        expected_partition_keys = [(key["Name"], key["Type"]) for key in partition_keys]
        if existing_columns != expected_columns or existing_partition_keys != expected_partition_keys:
            raise ValueError(
                f"Glue Catalog schema differs from current {table_name} output; "
                "perform an explicit schema migration"
            )

    values = [batch_id, run_id]
    partition_input = {
        "Values": values,
        "StorageDescriptor": _parquet_storage_descriptor(frame, partition_location),
        "Parameters": {"classification": "parquet"},
    }
    try:
        glue.get_partition(
            DatabaseName=database,
            TableName=table_name,
            PartitionValues=values,
        )
    except Exception as exc:
        if not _is_entity_not_found(exc):
            raise
        glue.create_partition(
            DatabaseName=database,
            TableName=table_name,
            PartitionInput=partition_input,
        )
    else:
        glue.update_partition(
            DatabaseName=database,
            TableName=table_name,
            PartitionValueList=values,
            PartitionInput=partition_input,
        )


def _ensure_publication_table(glue: Any, database: str, location: str) -> None:
    table_input = {
        "Name": "batch_publications",
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {"EXTERNAL": "TRUE", "classification": "json"},
        "PartitionKeys": [],
        "StorageDescriptor": {
            "Columns": [
                {"Name": "batch_id", "Type": "string"},
                {"Name": "status", "Type": "string"},
                {"Name": "glue_job_run_id", "Type": "string"},
            ],
            "Location": location,
            "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
            "SerdeInfo": {
                "SerializationLibrary": "org.openx.data.jsonserde.JsonSerDe",
                "Parameters": {},
            },
            "Parameters": {"classification": "json"},
        },
    }
    try:
        existing = glue.get_table(DatabaseName=database, Name="batch_publications")["Table"]
    except Exception as exc:
        if not _is_entity_not_found(exc):
            raise
        glue.create_table(DatabaseName=database, TableInput=table_input)
        return

    existing_columns = [
        (column["Name"], column["Type"])
        for column in existing["StorageDescriptor"].get("Columns", [])
    ]
    expected_columns = [(column["Name"], column["Type"]) for column in table_input["StorageDescriptor"]["Columns"]]
    if existing_columns != expected_columns:
        raise ValueError("Glue batch_publications table has an incompatible schema")


def run_job(
    *,
    spark: Any,
    s3: Any,
    glue: Any,
    batch_id: str,
    manifest_uri: str,
    output_bucket: str,
    output_prefix: str,
    job_name: str,
    job_run_id: str,
    catalog_database: str,
    stream_manifest_uris: tuple[str, ...] = (),
    event_start: str | None = None,
    event_end: str | None = None,
    commit_job: Any | None = None,
) -> dict[str, Any]:
    """Validate a manifest, publish attempt outputs, then write the marker last."""
    if not output_bucket.strip():
        raise ValueError("output_bucket must be non-empty")
    if not _BATCH_ID.fullmatch(job_run_id):
        raise ValueError("job_run_id must be a safe path component")
    started_at = datetime.now(timezone.utc)
    batch = _read_and_validate_manifest(s3, manifest_uri, batch_id)
    from pyspark.storagelevel import StorageLevel

    output_prefix = _validate_output_prefix(
        output_prefix, batch.bronze_prefix, output_bucket == _parse_s3_uri(manifest_uri)[0]
    )
    input_frames = _load_input_frames(spark, s3, batch, stream_manifest_uris)
    results = transform_batch(
        input_frames,
        batch.batch_id,
        event_start=event_start,
        event_end=event_end,
    )

    attempt_root = (
        f"s3://{output_bucket}/{output_prefix}/attempts/"
        f"batch_id={batch_id}/run_id={job_run_id}"
    )
    quality: dict[str, dict[str, Any]] = {}
    output_uris: dict[str, dict[str, str]] = {}
    catalog_entries: list[tuple[str, Any, str]] = []
    cached: list[Any] = []
    try:
        for result in results.values():
            result._labeled.persist(StorageLevel.MEMORY_AND_DISK)
            cached.append(result._labeled)

        for dataset, result in results.items():
            metrics = result.metrics()
            if metrics["input_rows"] != metrics["accepted_rows"] + metrics["quarantined_rows"]:
                raise RuntimeError(f"quality metrics do not reconcile for dataset {dataset}")
            silver_uri = f"{attempt_root}/silver/dataset={dataset}"
            quarantine_uri = f"{attempt_root}/quarantine/dataset={dataset}"
            silver_frame = result.silver.drop("batch_id")
            quarantine_frame = result.quarantine.drop("batch_id")
            _write_frame(silver_frame, silver_uri)
            _write_frame(quarantine_frame, quarantine_uri)
            catalog_entries.extend(
                [
                    (dataset, silver_frame, silver_uri),
                    (f"quarantine_{dataset}", quarantine_frame, quarantine_uri),
                ]
            )
            quality[dataset] = metrics
            output_uris[dataset] = {
                "silver_uri": silver_uri,
                "quarantine_uri": quarantine_uri,
            }
    finally:
        for frame in cached:
            frame.unpersist()

    catalog_root = f"s3://{output_bucket}/{output_prefix}/attempts"
    for table_name, frame, partition_uri in catalog_entries:
        _register_parquet_table_and_partition(
            glue=glue,
            database=catalog_database,
            table_name=table_name,
            frame=frame,
            table_location=catalog_root,
            partition_location=partition_uri,
            batch_id=batch_id,
            run_id=job_run_id,
        )
    _ensure_publication_table(
        glue=glue,
        database=catalog_database,
        location=f"s3://{output_bucket}/{output_prefix}/_manifests/",
    )

    if commit_job is not None:
        commit_job()

    completed_at = datetime.now(timezone.utc)
    marker = {
        "version": 1,
        "status": "SUCCEEDED",
        "batch_id": batch_id,
        "bronze_manifest_uri": manifest_uri,
        "glue_job_name": job_name,
        "glue_job_run_id": job_run_id,
        "stream_manifest_uris": list(stream_manifest_uris),
        "started_at_utc": started_at.isoformat().replace("+00:00", "Z"),
        "completed_at_utc": completed_at.isoformat().replace("+00:00", "Z"),
        "outputs": output_uris,
        "quality": quality,
    }
    body = (json.dumps(marker, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")
    marker_key = f"{output_prefix}/_manifests/batch_id={batch_id}.json"
    s3.put_object(
        Bucket=output_bucket,
        Key=marker_key,
        Body=body,
        ContentType="application/json",
        Metadata={"sha256": hashlib.sha256(body).hexdigest()},
    )
    _emit_quality_metrics(quality, batch_id, job_name, job_run_id)
    return marker


def main() -> None:
    import boto3

    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(
        sys.argv,
        [
            "JOB_NAME",
            "JOB_RUN_ID",
            "MANIFEST_URI",
            "BATCH_ID",
            "OUTPUT_BUCKET",
            "OUTPUT_PREFIX",
            "CATALOG_DATABASE",
            "STREAM_MANIFEST_URIS",
        ],
    )
    glue_context = GlueContext(SparkContext.getOrCreate())
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)
    s3 = boto3.client("s3")
    glue = boto3.client("glue")

    result = run_job(
        spark=glue_context.spark_session,
        s3=s3,
        glue=glue,
        batch_id=args["BATCH_ID"],
        manifest_uri=args["MANIFEST_URI"],
        output_bucket=args["OUTPUT_BUCKET"],
        output_prefix=args["OUTPUT_PREFIX"],
        job_name=args["JOB_NAME"],
        job_run_id=args["JOB_RUN_ID"],
        catalog_database=args["CATALOG_DATABASE"],
        stream_manifest_uris=_parse_stream_manifest_uris(args["STREAM_MANIFEST_URIS"]),
        commit_job=job.commit,
    )
    print(json.dumps({"batch_id": result["batch_id"], "quality": result["quality"]}, sort_keys=True))


if __name__ == "__main__":
    main()
