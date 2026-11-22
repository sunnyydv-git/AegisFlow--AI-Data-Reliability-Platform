"""CloudWatch Embedded Metric Format contract for Silver quality output."""

from __future__ import annotations

import pytest

from processing.glue.silver_batch_job import _quality_emf_event


def test_quality_metric_event_has_bounded_dimensions_and_batch_metadata() -> None:
    event = _quality_emf_event(
        dataset="transactions",
        metrics={
            "input_rows": 10,
            "accepted_rows": 8,
            "quarantined_rows": 2,
            "rule_counts": {"INVALID_AMOUNT": 1, "DUPLICATE_KEY": 1},
        },
        batch_id="batch-01",
        job_name="aegisflow-silver-dev",
        job_run_id="jr_01",
        timestamp_ms=1234,
    )

    directive = event["_aws"]["CloudWatchMetrics"][0]
    assert directive["Namespace"] == "AegisFlow/DataQuality"
    assert directive["Dimensions"] == [["dataset", "glue_job_name"]]
    assert {item["Name"] for item in directive["Metrics"]} == {
        "InputRows",
        "AcceptedRows",
        "QuarantinedRows",
        "Rule_DUPLICATE_KEY",
        "Rule_INVALID_AMOUNT",
    }
    assert event["_aws"]["Timestamp"] == 1234
    assert event["batch_id"] == "batch-01"
    assert event["glue_job_run_id"] == "jr_01"
    assert event["AcceptedRows"] + event["QuarantinedRows"] == event["InputRows"]


def test_quality_metric_event_rejects_negative_or_non_integer_counts() -> None:
    with pytest.raises(ValueError, match="non-negative integers"):
        _quality_emf_event(
            dataset="customers",
            metrics={
                "input_rows": 1,
                "accepted_rows": 1,
                "quarantined_rows": 0,
                "rule_counts": {"INVALID": True},
            },
            batch_id="batch-02",
            job_name="aegisflow-silver-dev",
            job_run_id="jr_02",
        )
