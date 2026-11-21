"""Referential, temporal and cross-column consistency of the generated data.

These assertions run against the written Parquet files, so they exercise the
writers as well as the generators. Rows carrying deliberately injected defects
are excluded where relevant -- the point is that *undamaged* data is coherent,
not that defects do not exist.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from generator.utils import reference_data as ref


def defect_budget(summary, *keys: str) -> int:
    """Rows that may legitimately violate an invariant.

    Includes the duplicate count, because the duplicate injector runs after the
    others: re-emitting a row that already had a corrupted timestamp yields two
    violating rows from a single injected defect. A re-delivered bad record is
    still bad, so this is correct behaviour rather than double counting.
    """
    total = sum(summary.defects.get(f"transactions.{key}", 0) for key in keys)
    return total + summary.defects.get("transactions.duplicate_transaction_id", 0)


def test_dimension_keys_are_unique(datasets):
    assert datasets["customers"]["customer_id"].is_unique
    assert datasets["merchants"]["merchant_id"].is_unique
    assert datasets["devices"]["device_id"].is_unique
    assert datasets["fraud_signals"]["signal_id"].is_unique


def test_every_device_belongs_to_a_real_customer(datasets):
    """Never corrupted by the injector, so this is unconditional."""
    known = set(datasets["customers"]["customer_id"])
    assert datasets["devices"]["customer_id"].isin(known).all()


@pytest.mark.parametrize(
    "column, dimension, key",
    [
        ("customer_id", "customers", "customer_id"),
        ("merchant_id", "merchants", "merchant_id"),
        ("device_id", "devices", "device_id"),
    ],
)
def test_transaction_foreign_keys_resolve(datasets, generated, column, dimension, key):
    """All references resolve except the orphans that were injected on purpose."""
    summary, _ = generated
    known = set(datasets[dimension][key])
    values = datasets["transactions"][column].dropna()
    unresolved = int((~values.isin(known)).sum())
    assert unresolved <= defect_budget(summary, f"orphan_{column}")


def test_signals_reference_real_transactions(datasets):
    """Signals are produced before defect injection, so this is unconditional."""
    signals = datasets["fraud_signals"]
    if not len(signals):
        pytest.skip("no signals generated")
    known = set(datasets["transactions"]["transaction_id"].dropna())
    assert signals["transaction_id"].isin(known).all()


def test_customers_signed_up_before_they_transacted(datasets, generated):
    summary, _ = generated
    transactions = datasets["transactions"]
    stamps = pd.to_datetime(transactions["transaction_timestamp"], errors="coerce", format="mixed")
    signup = pd.to_datetime(
        datasets["customers"].set_index("customer_id")["signup_date"]
    ).reindex(transactions["customer_id"]).to_numpy()

    usable = ~pd.isna(signup) & stamps.notna().to_numpy()
    violations = int((stamps.to_numpy()[usable] < signup[usable]).sum())
    # Back-dated late arrivals legitimately break this; nothing else may.
    assert violations <= defect_budget(summary, "out_of_order")


def test_devices_existed_before_they_transacted(datasets, generated):
    summary, _ = generated
    transactions = datasets["transactions"]
    stamps = pd.to_datetime(transactions["transaction_timestamp"], errors="coerce", format="mixed")
    first_seen = pd.to_datetime(
        datasets["devices"].set_index("device_id")["first_seen"]
    ).reindex(transactions["device_id"]).to_numpy()

    usable = ~pd.isna(first_seen) & stamps.notna().to_numpy()
    violations = int((stamps.to_numpy()[usable] < first_seen[usable]).sum())
    assert violations <= defect_budget(summary, "out_of_order")


def test_every_customer_owns_at_least_one_device(datasets):
    owners = datasets["devices"]["customer_id"].nunique()
    assert owners == len(datasets["customers"])


def test_most_customers_hold_one_to_three_devices(datasets):
    counts = datasets["devices"]["customer_id"].value_counts()
    within = ((counts >= 1) & (counts <= 3)).mean()
    assert within >= 0.85, f"only {within:.0%} of customers hold 1-3 devices"
    assert counts.max() <= 8


def test_device_platform_combinations_are_possible(datasets):
    """A phone never runs Windows and Safari never runs on Android."""
    devices = datasets["devices"]
    pairs = set(zip(devices["device_type"], devices["operating_system"]))
    for device_type, operating_system in pairs:
        allowed = ref.OS_BY_DEVICE_TYPE[device_type][0]
        assert operating_system in allowed, f"{operating_system} on {device_type}"

    for operating_system, browser in set(
        zip(devices["operating_system"], devices["browser"])
    ):
        assert browser in ref.BROWSER_BY_OS[operating_system][0]

    apple_only = devices[devices["browser"] == "Safari"]["operating_system"].unique()
    assert set(apple_only) <= {"iOS", "macOS"}


def test_currency_follows_country(datasets, generated):
    """Currency is derived from country, so it must agree on undamaged rows."""
    summary, _ = generated
    transactions = datasets["transactions"]
    valid = transactions[
        transactions["country"].isin(ref.VALID_COUNTRIES)
        & transactions["currency"].isin(ref.VALID_CURRENCIES)
    ]
    expected = valid["country"].map(
        {code: country.currency for code, country in ref.COUNTRY_BY_CODE.items()}
    )
    mismatches = int((valid["currency"] != expected).sum())
    # Only the injector can break this pairing, by replacing one field or the other.
    assert mismatches <= defect_budget(summary, "invalid_currency", "invalid_country")


def test_enum_columns_stay_within_their_domain(datasets):
    """Status, channel and payment method are never corrupted."""
    transactions = datasets["transactions"]
    assert transactions["status"].isin(ref.TRANSACTION_STATUSES).all()
    assert transactions["channel"].isin(ref.CHANNELS).all()
    assert transactions["payment_method"].isin(ref.PAYMENT_METHODS).all()

    logins = datasets["login_events"]
    assert logins["login_status"].isin(ref.LOGIN_STATUSES).all()
    assert logins["authentication_method"].isin(ref.AUTH_METHODS).all()

    signals = datasets["fraud_signals"]
    if len(signals):
        assert signals["signal_type"].isin(ref.SIGNAL_TYPES).all()
        assert signals["severity"].isin(ref.SEVERITIES).all()


def test_timestamps_fall_inside_the_configured_window(datasets, generated):
    summary, config = generated
    stamps = pd.to_datetime(
        datasets["transactions"]["transaction_timestamp"], errors="coerce", format="mixed"
    ).dropna()
    before_start = int((stamps < pd.Timestamp(config.time.start)).sum())
    assert before_start <= defect_budget(summary, "out_of_order")
    beyond = int((stamps > pd.Timestamp(config.time.end)).sum())
    assert beyond <= defect_budget(summary, "future_timestamp")


def test_ip_addresses_are_non_routable(datasets):
    """Generated addresses must never be able to reach a real host."""
    for name, column in (("transactions", "ip_address"), ("login_events", "ip_address")):
        values = datasets[name][column].dropna()
        assert values.str.startswith("10.").all(), f"{name} has a routable address"


def test_no_indian_name_locales_are_used():
    """A hard project constraint, enforced at the reference-data level."""
    locales = {country.locale for country in ref.COUNTRIES}
    assert not any(locale.endswith("_IN") for locale in locales)


def test_names_are_populated(datasets):
    customers = datasets["customers"]
    assert customers["first_name"].notna().all()
    assert customers["last_name"].notna().all()
    assert (customers["first_name"].str.len() > 0).all()
    # Diversity: a recombining pool must not collapse to a handful of names.
    assert customers["last_name"].nunique() > len(customers) * 0.3
