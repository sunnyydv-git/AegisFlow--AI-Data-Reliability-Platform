"""Bounded Kinesis PutRecords publisher with per-record transient retries."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Iterable

from ingestion.streaming.events import StreamEvent

_MAX_RECORD_BYTES = 1 * 1024 * 1024
# Keep headroom below the service request cap for JSON/protocol overhead.
_MAX_BATCH_BYTES = 4 * 1024 * 1024
_MAX_BATCH_RECORDS = 500
_RETRYABLE_RECORD_ERRORS = frozenset(
    {
        "ProvisionedThroughputExceededException",
        "InternalFailure",
        "KMSThrottlingException",
        "KMSInternalException",
    }
)


@dataclass(frozen=True)
class PublishStats:
    submitted: int
    succeeded: int
    failed: int
    retried_records: int
    failed_event_ids: tuple[str, ...]


class KinesisPublishError(RuntimeError):
    """Raised after the bounded retry budget is exhausted for one or more rows."""

    def __init__(self, stats: PublishStats) -> None:
        self.stats = stats
        super().__init__(
            f"Kinesis publish failed for {stats.failed}/{stats.submitted} records "
            f"after retries; replay uses the same stable event IDs"
        )


class KinesisStreamPublisher:
    """Send at most the caller-provided event bound to an existing stream."""

    def __init__(
        self,
        stream_name: str,
        client: Any | None = None,
        *,
        region_name: str | None = None,
    ) -> None:
        if not stream_name or not stream_name.strip():
            raise ValueError("stream_name must be non-empty")
        if client is None:
            try:
                import boto3
            except ImportError as exc:
                raise RuntimeError(
                    "Kinesis publication requires the optional 'stream' extra: "
                    "pip install -e '.[stream]'"
                ) from exc
            client = boto3.client("kinesis", region_name=region_name)
        self.stream_name = stream_name
        self._client = client

    def publish(
        self,
        events: Iterable[StreamEvent],
        *,
        max_events: int,
        max_retries: int = 3,
        backoff_seconds: float = 0.5,
    ) -> PublishStats:
        """Publish no more than ``max_events`` and retry failed records only.

        Network-level timeouts are allowed to surface because accepted records
        may be ambiguous; rerunning uses stable IDs and the consumer is expected
        to be idempotent. Per-record retryable service failures are retried with
        exponential backoff.
        """
        if max_events <= 0:
            raise ValueError("max_events must be positive")
        if max_retries < 0:
            raise ValueError("max_retries cannot be negative")
        if backoff_seconds < 0:
            raise ValueError("backoff_seconds cannot be negative")

        submitted = succeeded = retried = 0
        failed_ids: list[str] = []
        batch: list[StreamEvent] = []
        batch_bytes = 0

        def flush(items: list[StreamEvent]) -> tuple[int, int, list[str]]:
            return self._publish_batch(items, max_retries, backoff_seconds)

        for event in events:
            if submitted >= max_events:
                break
            partition_key_size = len(event.partition_key.encode("utf-8"))
            size = len(event.data) + partition_key_size
            if not event.partition_key or len(event.partition_key) > 256:
                raise ValueError("Kinesis partition key must contain 1-256 characters")
            if size > _MAX_RECORD_BYTES:
                raise ValueError(
                    f"event {event.event_id} exceeds the producer's conservative 1 MiB safety cap"
                )
            if batch and (
                len(batch) >= _MAX_BATCH_RECORDS
                or batch_bytes + size > _MAX_BATCH_BYTES
            ):
                ok, retried_count, failed = flush(batch)
                succeeded += ok
                retried += retried_count
                failed_ids.extend(failed)
                batch = []
                batch_bytes = 0
            batch.append(event)
            batch_bytes += size
            submitted += 1

        if batch:
            ok, retried_count, failed = flush(batch)
            succeeded += ok
            retried += retried_count
            failed_ids.extend(failed)

        stats = PublishStats(
            submitted=submitted,
            succeeded=succeeded,
            failed=len(failed_ids),
            retried_records=retried,
            failed_event_ids=tuple(failed_ids),
        )
        if stats.failed:
            raise KinesisPublishError(stats)
        return stats

    def _publish_batch(
        self,
        events: list[StreamEvent],
        max_retries: int,
        backoff_seconds: float,
    ) -> tuple[int, int, list[str]]:
        pending = events
        succeeded = retried = 0
        failed_ids: list[str] = []
        attempt = 0
        while pending:
            response = self._client.put_records(
                StreamName=self.stream_name,
                Records=[
                    {"Data": event.data, "PartitionKey": event.partition_key}
                    for event in pending
                ],
            )
            results = response.get("Records", [])
            if len(results) != len(pending):
                raise RuntimeError("Kinesis PutRecords returned a mismatched record count")
            next_pending: list[StreamEvent] = []
            for event, result in zip(pending, results, strict=True):
                error_code = result.get("ErrorCode")
                if error_code is None:
                    succeeded += 1
                elif error_code in _RETRYABLE_RECORD_ERRORS and attempt < max_retries:
                    next_pending.append(event)
                else:
                    failed_ids.append(event.event_id)
            if not next_pending:
                break
            attempt += 1
            retried += len(next_pending)
            time.sleep(backoff_seconds * (2 ** (attempt - 1)))
            pending = next_pending
        return succeeded, retried, failed_ids
