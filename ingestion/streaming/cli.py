"""Bounded local Parquet-to-Kinesis demonstration command."""

from __future__ import annotations

import argparse
from pathlib import Path

from ingestion.streaming.source import SUPPORTED_DATASETS, iter_parquet_events


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Publish a bounded number of generated events to an existing Kinesis stream."
    )
    parser.add_argument("--source", type=Path, required=True, help="Parquet file or directory")
    parser.add_argument("--dataset", choices=sorted(SUPPORTED_DATASETS), required=True)
    parser.add_argument("--stream-name", required=True, help="existing Kinesis stream name")
    parser.add_argument("--region", default="ap-south-1", help="AWS region (default: ap-south-1)")
    parser.add_argument("--max-events", type=int, required=True, help="hard upper bound for this run")
    parser.add_argument("--max-retries", type=int, default=3)
    return parser


def main() -> int:
    args = build_parser().parse_args()
    if args.max_events <= 0:
        raise SystemExit("--max-events must be positive")
    if args.max_retries < 0:
        raise SystemExit("--max-retries cannot be negative")
    from ingestion.streaming.kinesis import KinesisPublishError, KinesisStreamPublisher

    publisher = KinesisStreamPublisher(args.stream_name, region_name=args.region)
    events = iter_parquet_events(args.source, args.dataset, max_events=args.max_events)
    try:
        stats = publisher.publish(
            events,
            max_events=args.max_events,
            max_retries=args.max_retries,
        )
    except KinesisPublishError as exc:
        failed_sample = ",".join(exc.stats.failed_event_ids[:20])
        print(
            f"{exc}; succeeded={exc.stats.succeeded}, "
            f"failed_event_id_sample={failed_sample}"
        )
        return 2
    print(
        f"Published {stats.succeeded} events to {args.stream_name}; "
        f"retried {stats.retried_records} per-record failures."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
