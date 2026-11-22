"""Local Spark contract tests for the six Silver transformations."""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ingestion.streaming.events import build_stream_event
from processing.silver import transform_batch
from processing.silver.streaming import read_streaming_events
from scripts.run_local_pipeline import run_local_pipeline

# The development host has a stale global PYSPARK_PYTHON pointing at a removed
# Python 3.8 install. Pin local workers to this test process's interpreter.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
_HAS_WINDOWS_WINUTILS = any(
    (Path(os.environ.get(variable, "")) / "bin" / "winutils.exe").is_file()
    for variable in ("HADOOP_HOME", "SPARK_HOME")
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.master("local[1]")
        .appName("aegisflow-silver-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.executorEnv.PYSPARK_PYTHON", sys.executable)
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _frames(spark: SparkSession) -> dict[str, object]:
    return {
        "customers": spark.createDataFrame(
            [
                ("C1", "Ava", "One", "US", "2025-01-01", "BASIC", "LOW", "25-34"),
                ("C1", "Ava", "Duplicate", "US", "2025-01-01", "BASIC", "LOW", "25-34"),
                ("C2", "Noah", "BadTier", "US", "2025-01-01", "BASIC", "INVALID", "35-44"),
            ],
            "customer_id string, first_name string, last_name string, country string, signup_date string, account_type string, risk_tier string, age_group string",
        ),
        "merchants": spark.createDataFrame(
            [("M1", "Corner Grocer", "US", "GROCERY", "LOW", "2020-01-01")],
            "merchant_id string, merchant_name string, country string, category string, merchant_risk string, created_date string",
        ),
        "devices": spark.createDataFrame(
            [
                ("D1", "C1", "MOBILE", "Android", "Chrome", "2025-01-02 00:00:00", True),
                ("D2", "C404", "DESKTOP", "Windows", "Edge", "2025-01-02 00:00:00", False),
            ],
            "device_id string, customer_id string, device_type string, operating_system string, browser string, first_seen string, trusted boolean",
        ),
        "transactions": spark.createDataFrame(
            [
                ("T1", "C1", "M1", "D1", "2026-02-01 10:00:00", 12.345, "USD", "CARD", "US", "SUCCESS", "MOBILE", "10.0.0.1"),
                ("T1", "C1", "M1", "D1", "2026-02-01 10:01:00", 12.35, "USD", "CARD", "US", "SUCCESS", "MOBILE", "10.0.0.1"),
                ("T2", "C404", "M404", "D404", "not-a-date", 0.0, "XXX", "CARD", "US", "SUCCESS", "MOBILE", "10.0.0.2"),
            ],
            "transaction_id string, customer_id string, merchant_id string, device_id string, transaction_timestamp string, amount double, currency string, payment_method string, country string, status string, channel string, ip_address string",
        ),
        "login_events": spark.createDataFrame(
            [
                ("E1", "C1", "D1", "2026-02-01 09:00:00", "US", "10.0.0.1", "SUCCESS", "MFA"),
                ("E2", "C404", "D404", "bad-time", "ZZ", "10.0.0.2", "SUCCESS", "MFA"),
            ],
            "event_id string, customer_id string, device_id string, event_timestamp string, country string, ip_address string, login_status string, authentication_method string",
        ),
        "fraud_signals": spark.createDataFrame(
            [
                ("S1", "T1", "NEW_DEVICE", 0.8, "HIGH", "2026-02-01 10:01:00"),
                ("S2", "T2", "HIGH_AMOUNT", 0.9, "CRITICAL", "2026-02-01 10:02:00"),
            ],
            "signal_id string, transaction_id string, signal_type string, signal_value double, severity string, detected_at string",
        ),
    }


def test_six_datasets_standardize_quarantine_and_report_metrics(spark: SparkSession) -> None:
    results = transform_batch(
        _frames(spark),
        "spark-contract-1",
        ingested_at=datetime(2026, 11, 21, tzinfo=timezone.utc),
        source_uris={name: f"s3://test/{name}.parquet" for name in (
            "customers", "merchants", "devices", "transactions", "login_events", "fraud_signals"
        )},
        event_start="2026-01-01",
        event_end="2026-09-01",
    )

    assert set(results) == {
        "customers", "merchants", "devices", "transactions", "login_events", "fraud_signals"
    }
    for result in results.values():
        result._labeled.cache()

    labeled = None
    for dataset, result in results.items():
        for accepted, output in ((True, result.silver), (False, result.quarantine)):
            payload = F.to_json(F.struct(*[F.col(name) for name in output.columns]))
            part = output.select(
                F.lit(dataset).alias("dataset"),
                F.lit(accepted).alias("accepted"),
                payload.alias("payload"),
            )
            labeled = part if labeled is None else labeled.unionByName(part)
    rows = labeled.collect()
    by_dataset = {
        dataset: [row for row in rows if row["dataset"] == dataset]
        for dataset in results
    }

    assert sum(row["accepted"] for row in by_dataset["customers"]) == 1
    assert sum(not row["accepted"] for row in by_dataset["customers"]) == 2
    customer_reasons = [
        reason for row in by_dataset["customers"]
        for reason in json.loads(row["payload"]).get("rejection_reasons", [])
    ]
    all_customer_reasons = set(customer_reasons)
    assert {"DUPLICATE_KEY", "INVALID_CUSTOMER_RISK_TIER"} <= all_customer_reasons

    assert sum(row["accepted"] for row in by_dataset["merchants"]) == 1
    assert sum(row["accepted"] for row in by_dataset["devices"]) == 1
    device_reasons = [
        reason for row in by_dataset["devices"] if not row["accepted"]
        for reason in json.loads(row["payload"])["rejection_reasons"]
    ]
    assert "UNKNOWN_CUSTOMER_ID" in device_reasons

    transaction_rows = by_dataset["transactions"]
    assert sum(row["accepted"] for row in transaction_rows) == 1
    accepted_transaction = next(
        json.loads(row["payload"], parse_float=Decimal)
        for row in transaction_rows if row["accepted"]
    )
    assert accepted_transaction["amount"] == Decimal("12.35")
    assert accepted_transaction["transaction_timestamp"].startswith("2026-")
    all_transaction_reasons = {
        reason for row in transaction_rows if not row["accepted"]
        for reason in json.loads(row["payload"])["rejection_reasons"]
    }
    assert {"DUPLICATE_KEY", "INVALID_TRANSACTION_TIMESTAMP", "INVALID_AMOUNT", "INVALID_CURRENCY"} <= all_transaction_reasons
    assert "UNKNOWN_CUSTOMER_ID" in all_transaction_reasons
    transaction_duplicate = next(
        json.loads(row["payload"])
        for row in transaction_rows
        if not row["accepted"] and "DUPLICATE_KEY" in json.loads(row["payload"])["rejection_reasons"]
    )
    assert transaction_duplicate["duplicate_winner_row_id"]

    assert sum(row["accepted"] for row in by_dataset["login_events"]) == 1
    assert sum(row["accepted"] for row in by_dataset["fraud_signals"]) == 1
    signal_reasons = [
        reason for row in by_dataset["fraud_signals"] if not row["accepted"]
        for reason in json.loads(row["payload"])["rejection_reasons"]
    ]
    assert "UNKNOWN_TRANSACTION_ID" in signal_reasons

    metrics = results["customers"].metrics()
    assert metrics["input_rows"] == metrics["accepted_rows"] + metrics["quarantined_rows"]
    assert metrics["dataset"] == "customers"
    for result in results.values():
        result._labeled.unpersist()


def test_schema_mismatch_fails_before_actions(spark: SparkSession) -> None:
    frames = _frames(spark)
    frames["customers"] = spark.createDataFrame([(1,)], ["unexpected"])
    with pytest.raises(ValueError, match="source schema mismatch"):
        transform_batch(frames, "bad-schema")


def test_event_window_requires_valid_ordered_iso_dates(spark: SparkSession) -> None:
    with pytest.raises(ValueError, match="later than"):
        transform_batch(_frames(spark), "bad-window", event_start="2026-09-01", event_end="2026-01-01")


def test_missing_source_dataset_becomes_typed_empty_result(spark: SparkSession) -> None:
    frames = _frames(spark)
    frames.pop("fraud_signals")
    results = transform_batch(frames, "no-signals")
    assert results["fraud_signals"].silver.columns[:6] == [
        "signal_id", "transaction_id", "signal_type", "signal_value", "severity", "detected_at"
    ]


def test_streaming_events_become_source_shaped_rows_and_transport_replays_deduplicate(
    spark: SparkSession, tmp_path
) -> None:
    payload = {
        "transaction_id": "STREAM-T1",
        "customer_id": "C1",
        "merchant_id": "M1",
        "device_id": "D1",
        "transaction_timestamp": "2026-02-01 10:00:00",
        "amount": 12.5,
        "currency": "USD",
        "payment_method": "CARD",
        "country": "US",
        "status": "SUCCESS",
        "channel": "MOBILE",
        "ip_address": "10.0.0.1",
    }
    event = json.loads(
        build_stream_event(
            "transactions", payload, source_file="transactions.parquet", source_row_number=8
        ).data
    )
    first = {
        "transport": {"stream": "demo", "shard": "shardId-0", "sequence_number": "700"},
        "envelope": event,
    }
    replay = {
        "transport": {"stream": "demo", "shard": "shardId-0", "sequence_number": "701"},
        "envelope": event,
    }
    first_path = tmp_path / "first.jsonl"
    replay_path = tmp_path / "replay.jsonl"
    first_path.write_text(json.dumps(first) + "\n", encoding="utf-8")
    replay_path.write_text(json.dumps(replay) + "\n", encoding="utf-8")

    frame = read_streaming_events(spark, [str(first_path), str(replay_path)], "transactions")

    assert frame.columns == list(payload)
    rows = frame.collect()
    assert len(rows) == 1
    assert rows[0]["transaction_id"] == "STREAM-T1"

    dimensions = _frames(spark)
    results = transform_batch(
        {
            "customers": dimensions["customers"],
            "merchants": dimensions["merchants"],
            "devices": dimensions["devices"],
            "transactions": frame,
        },
        "stream-silver-1",
    )
    accepted = results["transactions"].silver.collect()
    assert [row["transaction_id"] for row in accepted] == ["STREAM-T1"]
    assert results["transactions"].metrics()["accepted_rows"] == 1


@pytest.mark.skipif(
    os.name == "nt" and not _HAS_WINDOWS_WINUTILS,
    reason="local Parquet writes on Windows require Hadoop winutils.exe",
)
def test_local_pipeline_publishes_six_dataset_quality_marker(spark: SparkSession, tmp_path) -> None:
    source = tmp_path / "generator-output"
    for dataset, frame in _frames(spark).items():
        frame.write.mode("overwrite").parquet(str(source / dataset))

    marker = run_local_pipeline(
        source=source,
        bronze_root=tmp_path / "bronze",
        output_root=tmp_path / "silver",
        batch_id="local-e2e-001",
        spark=spark,
    )

    marker_path = tmp_path / "silver" / "_manifests" / "batch_id=local-e2e-001.json"
    assert marker_path.is_file()
    assert json.loads(marker_path.read_text(encoding="utf-8")) == marker
    assert marker["status"] == "SUCCEEDED"
    assert set(marker["quality"]) == {
        "customers", "merchants", "devices", "transactions", "login_events", "fraud_signals"
    }
    for metrics in marker["quality"].values():
        assert metrics["input_rows"] == metrics["accepted_rows"] + metrics["quarantined_rows"]
    silver_uri = marker["outputs"]["transactions"]["silver_uri"]
    assert Path(silver_uri.removeprefix("file:///")).is_dir()
