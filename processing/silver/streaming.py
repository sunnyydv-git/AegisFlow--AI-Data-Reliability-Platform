"""Read complete Lambda-landed Kinesis event batches for local/AWS Silver ETL."""

from __future__ import annotations

import json
import re
from typing import Any, Iterable
from urllib.parse import quote, urlsplit

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

from processing.silver import contracts

STREAM_DATASETS = frozenset({"transactions", "login_events", "fraud_signals"})
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


def published_event_uris(s3: Any, manifest_uris: Iterable[str]) -> tuple[str, ...]:
    """Resolve only checksummed ``events.jsonl`` objects listed by completion markers.

    Quarantine objects are intentionally excluded. Object size and SHA-256
    metadata are verified before the URIs are returned to Spark. Callers supply
    the stable processing ``batch_id`` separately to ``transform_batch``.
    """
    uris: set[str] = set()
    for marker_uri in sorted(set(manifest_uris)):
        bucket, marker_key = _parse_s3_uri(marker_uri)
        response = s3.get_object(Bucket=bucket, Key=marker_key)
        try:
            marker = json.loads(response["Body"].read().decode("utf-8"))
        finally:
            response["Body"].close()
        if (
            not isinstance(marker, dict)
            or marker.get("version") != 1
            or not isinstance(marker.get("batch_id"), str)
            or not isinstance(marker.get("objects"), list)
        ):
            raise ValueError(f"invalid streaming completion manifest: {marker_uri}")
        for item in marker["objects"]:
            if not isinstance(item, dict):
                raise ValueError(f"invalid object entry in streaming manifest: {marker_uri}")
            key = item.get("key")
            size = item.get("size_bytes")
            checksum = item.get("sha256")
            if (
                not isinstance(key, str)
                or key.startswith("/")
                or "\\" in key
                or any(part in {"", ".", ".."} for part in key.split("/"))
                or isinstance(size, bool)
                or not isinstance(size, int)
                or size < 0
                or not isinstance(checksum, str)
                or not _SHA256.fullmatch(checksum)
            ):
                raise ValueError(f"invalid object metadata in streaming manifest: {marker_uri}")
            if not key.endswith("/events.jsonl"):
                continue
            head = s3.head_object(Bucket=bucket, Key=key)
            metadata = {
                str(name).lower(): value for name, value in head.get("Metadata", {}).items()
            }
            if head.get("ContentLength") != size or metadata.get("sha256") != checksum:
                raise ValueError(
                    "streaming object does not match its manifest: "
                    f"s3://{bucket}/{key}"
                )
            uris.add(f"s3://{bucket}/{quote(key, safe='/=._-')}")
    return tuple(sorted(uris))


def read_streaming_events(
    spark: SparkSession,
    uris: Iterable[str],
    dataset: str,
) -> DataFrame:
    """Read one producer dataset from published accepted-event JSON Lines.

    Envelope IDs are used to remove transport replay duplicates before the
    resulting source-shaped frame is passed to ``transform_batch``. Duplicate
    business keys with different transport IDs remain visible to Silver's
    normal quality rules.
    """
    paths = tuple(sorted(set(uris)))
    if dataset not in STREAM_DATASETS:
        raise ValueError(f"unsupported streaming Silver dataset: {dataset}")
    if not paths:
        raise ValueError("at least one published event object URI is required")

    payload = contracts.SOURCE_SPARK_SCHEMAS[dataset]
    envelope = StructType(
        [
            StructField("schema_version", IntegerType(), True),
            StructField("event_id", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("source_event_id", StringType(), True),
            StructField("source_file", StringType(), True),
            StructField("source_row_number", LongType(), True),
            StructField("occurred_at", StringType(), True),
            StructField("payload", payload, True),
        ]
    )
    schema = StructType(
        [
            StructField("transport", StructType([
                StructField("stream", StringType(), True),
                StructField("shard", StringType(), True),
                StructField("sequence_number", StringType(), True),
                StructField("approximate_arrival_timestamp_utc", StringType(), True),
            ]), True),
            StructField("envelope", envelope, True),
        ]
    )
    frame = spark.read.schema(schema).json(list(paths))
    return (
        frame.filter(F.col("envelope.event_type") == dataset)
        .withColumn("_transport_event_id", F.col("envelope.event_id"))
        .dropDuplicates(["_transport_event_id"])
        .select("envelope.payload.*")
    )


def _parse_s3_uri(uri: str) -> tuple[str, str]:
    parsed = urlsplit(uri)
    key = parsed.path.lstrip("/")
    if (
        parsed.scheme != "s3"
        or not parsed.netloc
        or not key
        or parsed.query
        or parsed.fragment
        or "\\" in key
        or any(part in {".", ".."} for part in key.split("/"))
    ):
        raise ValueError(f"invalid S3 URI: {uri!r}")
    return parsed.netloc, key
