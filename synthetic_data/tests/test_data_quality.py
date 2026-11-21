"""Data-quality injection, and its separation from fraud.

The two things this file must prove:

1. Every configured defect class is actually produced, at roughly the
   configured rate. A silently inactive injector would leave the downstream
   pipeline with nothing to detect while appearing to work.
2. Defects and fraud are independent. Disabling data quality must leave the
   fraud scenarios completely intact, and vice versa.
"""

from __future__ import annotations

from dataclasses import replace

import pandas as pd
import pytest

from generator.main import run
from generator.quality import injectors
from generator.utils import reference_data as ref
from tests.conftest import make_config, read_dataset


@pytest.fixture(scope="module")
def clean_run(tmp_path_factory):
    """A run with data quality switched off entirely."""
    directory = tmp_path_factory.mktemp("clean")
    config = make_config(directory)
    config = replace(
        config,
        data_quality=replace(config.data_quality, enabled=False),
        runtime=replace(config.runtime, validate=True, progress=False),
    )
    return run(config), config


# --------------------------------------------------------------------------
# Defects are produced
# --------------------------------------------------------------------------

def test_every_defect_class_is_produced(generated):
    """All five configured rates must yield observable defects."""
    summary, _ = generated
    defects = summary.defects

    assert any(".null_" in key for key in defects), "no null injection"
    assert any(".orphan_" in key for key in defects), "no orphan injection"
    assert any(".duplicate_" in key for key in defects), "no duplicate injection"
    invalid = {"negative_amount", "zero_amount", "invalid_currency", "invalid_country"}
    bare = {key.split(".", 1)[-1] for key in defects}
    assert invalid & bare, "no invalid-value injection"
    late = {"malformed_timestamp", "future_timestamp", "out_of_order"}
    assert late & bare, "no late-event injection"


def test_defect_volume_tracks_configured_rates(generated):
    """Counts should be in the right order of magnitude for the rates set."""
    summary, config = generated
    rows = summary.rows["transactions"]

    nulls = sum(
        v for k, v in summary.defects.items() if k.startswith("transactions.null_")
    )
    expected = rows * config.data_quality.null_rate
    assert 0.5 * expected <= nulls <= 1.6 * expected, (
        f"{nulls} transaction nulls against an expected {expected:.0f}"
    )

    orphans = sum(
        v for k, v in summary.defects.items() if k.startswith("transactions.orphan_")
    )
    expected_orphans = rows * config.data_quality.orphan_rate
    assert 0.5 * expected_orphans <= orphans <= 1.6 * expected_orphans, (
        f"{orphans} transaction orphans against an expected {expected_orphans:.0f}"
    )


def test_defects_are_observable_in_the_written_data(datasets, generated):
    """The counts must correspond to real rows on disk, not just a tally."""
    summary, _ = generated
    transactions = datasets["transactions"]

    if summary.defects.get("transactions.negative_amount"):
        assert (pd.to_numeric(transactions["amount"], errors="coerce") < 0).any()
    if summary.defects.get("transactions.invalid_currency"):
        assert (~transactions["currency"].isin(ref.VALID_CURRENCIES)).any()
    if summary.defects.get("transactions.invalid_country"):
        assert (~transactions["country"].isin(ref.VALID_COUNTRIES)).any()
    if summary.defects.get("transactions.malformed_timestamp"):
        parsed = pd.to_datetime(
            transactions["transaction_timestamp"], errors="coerce", format="mixed"
        )
        assert parsed.isna().any()
    if any(".null_" in k for k in summary.defects):
        assert transactions[["customer_id", "merchant_id", "device_id"]].isna().any().any()


def test_duplicate_ids_actually_repeat(datasets, generated):
    summary, _ = generated
    injected = summary.defects.get("transactions.duplicate_transaction_id", 0)
    if not injected:
        pytest.skip("no duplicates injected")
    repeats = int(datasets["transactions"]["transaction_id"].duplicated().sum())
    assert repeats > 0


def test_orphan_keys_point_outside_the_dimension(datasets, generated):
    """An orphan must reference an entity that genuinely does not exist."""
    summary, _ = generated
    if not summary.defects.get("transactions.orphan_customer_id"):
        pytest.skip("no customer orphans injected")
    known = set(datasets["customers"]["customer_id"])
    values = datasets["transactions"]["customer_id"].dropna()
    assert (~values.isin(known)).any()


def test_malformed_timestamps_route_to_a_default_partition(generated):
    """Unparseable rows must be kept, not silently dropped.

    They land in a Hive default partition so the pipeline can find and
    quarantine them.
    """
    summary, config = generated
    if not summary.defects.get("transactions.malformed_timestamp"):
        pytest.skip("no malformed timestamps injected")
    partitions = [p.name for p in (config.output.directory / "transactions").iterdir()]
    assert any("__HIVE_DEFAULT_PARTITION__" in name for name in partitions)


# --------------------------------------------------------------------------
# Separation from fraud
# --------------------------------------------------------------------------

def test_disabling_data_quality_yields_pristine_data(clean_run):
    """With defects off, every strict invariant must hold exactly."""
    summary, config = clean_run
    assert summary.defects == {}

    transactions = read_dataset(config.output.directory, "transactions")
    customers = read_dataset(config.output.directory, "customers")
    merchants = read_dataset(config.output.directory, "merchants")
    devices = read_dataset(config.output.directory, "devices")

    assert transactions["customer_id"].notna().all()
    assert transactions["merchant_id"].notna().all()
    assert transactions["device_id"].notna().all()
    assert transactions["ip_address"].notna().all()
    assert transactions["transaction_id"].is_unique

    assert transactions["customer_id"].isin(set(customers["customer_id"])).all()
    assert transactions["merchant_id"].isin(set(merchants["merchant_id"])).all()
    assert transactions["device_id"].isin(set(devices["device_id"])).all()

    assert (pd.to_numeric(transactions["amount"]) > 0).all()
    assert transactions["currency"].isin(ref.VALID_CURRENCIES).all()
    assert transactions["country"].isin(ref.VALID_COUNTRIES).all()

    parsed = pd.to_datetime(transactions["transaction_timestamp"], errors="coerce")
    assert parsed.notna().all()
    assert (parsed >= pd.Timestamp(config.time.start)).all()
    assert (parsed < pd.Timestamp(config.time.end)).all()


def test_fraud_survives_with_data_quality_disabled(clean_run):
    """Fraud is a behavioural property, so it cannot depend on defect injection."""
    summary, _ = clean_run
    assert set(summary.scenario_counts) == set(
        __import__("generator.fraud.scenarios", fromlist=["x"]).SCENARIO_NAMES
    )
    assert summary.detector["recall"] > 0.0


def test_clean_run_passes_strict_validation(clean_run):
    """With nothing injected, every reconciled check has an expectation of zero."""
    summary, _ = clean_run
    assert summary.report is not None
    assert summary.report.passed, summary.report.render()


def test_signals_never_reference_a_corrupted_row_key(datasets):
    """Detection runs before injection, so every signal key must resolve."""
    signals = datasets["fraud_signals"]
    if not len(signals):
        pytest.skip("no signals")
    known = set(datasets["transactions"]["transaction_id"].dropna())
    assert signals["transaction_id"].isin(known).all()


# --------------------------------------------------------------------------
# Injector unit behaviour
# --------------------------------------------------------------------------

def test_zero_rates_inject_nothing(tmp_path):
    from generator.config import DataQualityConfig

    config = make_config(tmp_path)
    config = replace(
        config,
        data_quality=DataQualityConfig(
            enabled=True, duplicate_rate=0.0, null_rate=0.0,
            invalid_rate=0.0, orphan_rate=0.0, late_event_rate=0.0,
        ),
    )
    injector = injectors.QualityInjector(config, 10, 10, 10)
    frame = pd.DataFrame(
        {
            "transaction_id": ["T1", "T2"],
            "customer_id": ["C1", "C2"],
            "merchant_id": ["M1", "M2"],
            "device_id": ["D1", "D2"],
            "transaction_timestamp": ["2026-01-01 00:00:00", "2026-01-02 00:00:00"],
            "amount": [10.0, 20.0],
            "currency": ["USD", "USD"],
            "payment_method": ["CARD", "CARD"],
            "country": ["US", "US"],
            "status": ["SUCCESS", "SUCCESS"],
            "channel": ["WEB", "WEB"],
            "ip_address": ["10.0.0.1", "10.0.0.2"],
        }
    )
    result = injector.inject_transactions(frame)
    pd.testing.assert_frame_equal(result, frame)
    assert injector.summary() == {}


def test_orphan_ids_never_collide_with_real_keys(tmp_path):
    """Orphan identifiers start beyond the real key space."""
    import numpy as np

    config = make_config(tmp_path)
    injector = injectors.QualityInjector(
        config, customer_count=100, merchant_count=50, device_count=200
    )
    ordinals = np.arange(20, dtype=np.int64)
    generated_ids = injector._orphan_ids("C", ordinals, np.arange(5))
    real = {f"C{i:06d}" for i in range(100)}
    assert not (set(generated_ids) & real)


def test_orphan_ids_are_stable_per_row(tmp_path):
    """The same row always gets the same dangling reference.

    Derived from the row ordinal rather than a running counter, so chunking
    cannot change which non-existent entity a broken row points at.
    """
    import numpy as np

    config = make_config(tmp_path)
    injector = injectors.QualityInjector(config, 100, 50, 200)
    ordinals = np.array([7, 11, 99], dtype=np.int64)
    first = injector._orphan_ids("C", ordinals, np.arange(3))
    second = injector._orphan_ids("C", ordinals, np.arange(3))
    assert list(first) == list(second)
