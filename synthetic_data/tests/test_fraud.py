"""Fraud scenarios and the behavioural detector.

The central assertion of this file is the separation of concerns: scenarios
author *behaviour*, the detector earns *signals* from that behaviour without
seeing the ground truth, and neither has anything to do with data quality.
"""

from __future__ import annotations

import pathlib
import tempfile
from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from generator.fraud import scenarios as sc
from generator.generators import fraud_signals as fs


def test_all_five_scenarios_are_produced(generated):
    summary, _ = generated
    assert set(summary.scenario_counts) == set(sc.SCENARIO_NAMES)


def test_fraud_volume_tracks_the_configured_rate(generated):
    summary, config = generated
    fraud = sum(summary.scenario_counts.values())
    expected = config.dataset.transactions * config.fraud.fraud_rate
    # Scenarios emit whole bursts, so the total lands near the target rather
    # than exactly on it.
    assert 0.5 * expected <= fraud <= 1.8 * expected


def test_every_scenario_is_detectable_from_behaviour_alone(generated):
    """A scenario whose recall is near zero is not producing its pattern."""
    summary, _ = generated
    recalls = summary.detector["recall_by_scenario"]
    for scenario in sc.SCENARIO_NAMES:
        assert recalls.get(scenario, 0.0) >= 0.25, f"{scenario}: {recalls.get(scenario)}"


def test_detector_is_deliberately_imperfect(generated):
    """Perfect separation would make the downstream exercise worthless.

    At 100% precision a single rule would solve fraud detection and the
    pipeline would have nothing to learn. At a near-total flag rate the signals
    would carry no information. Both bounds are the point.
    """
    summary, _ = generated
    assert 0.0 < summary.detector["recall"] < 1.0
    assert summary.detector["precision"] < 0.9
    assert summary.detector["flag_rate"] < 0.35


def test_fraud_rows_are_structurally_valid(datasets, generated):
    """Business fraud is good data describing bad behaviour.

    A fraudulent transaction must have working foreign keys, a parseable
    timestamp and a non-zero amount. Anything else would be a data-quality
    defect, which is a different concern entirely.
    """
    summary, _ = generated
    signals = datasets["fraud_signals"]
    if not len(signals):
        pytest.skip("no signals generated")

    flagged = set(signals["transaction_id"])
    transactions = datasets["transactions"]
    rows = transactions[transactions["transaction_id"].isin(flagged)]

    # A flagged row may coincidentally also have been corrupted, so allow only
    # the number of defects actually injected.
    budget = sum(
        count for key, count in summary.defects.items()
        if ".null_" in key or ".orphan_" in key
    )
    assert int(rows["customer_id"].isna().sum()) <= budget
    non_zero = int((pd.to_numeric(rows["amount"], errors="coerce") != 0).sum())
    assert non_zero >= len(rows) - budget


def test_impossible_travel_really_is_impossible(datasets):
    """Every signal of this type must carry a superhuman implied speed."""
    travel = datasets["fraud_signals"].query("signal_type == 'IMPOSSIBLE_TRAVEL'")
    if not len(travel):
        pytest.skip("no impossible-travel signals")
    assert (travel["signal_value"] >= fs.IMPOSSIBLE_SPEED_KMH).all()


def test_travellers_are_not_flagged_merely_for_travelling(datasets):
    """Multiple countries must not by itself imply fraud.

    This is the property the TRAVELER profile exists to create. A NEW_COUNTRY
    signal is still emitted, but only ever at LOW severity, so anything keying
    off country changes alone drowns in false positives -- the intended lesson.
    """
    country = datasets["fraud_signals"].query("signal_type == 'NEW_COUNTRY'")
    if not len(country):
        pytest.skip("no new-country signals")
    assert (country["severity"] == "LOW").all()


def test_high_amount_is_relative_to_the_customer(datasets):
    """The signal value is a multiple of that customer's own running average."""
    amounts = datasets["fraud_signals"].query("signal_type == 'HIGH_AMOUNT'")
    if not len(amounts):
        pytest.skip("no high-amount signals")
    assert (amounts["signal_value"] >= fs.HIGH_AMOUNT_RATIO).all()


def test_rapid_transactions_window_is_respected(datasets):
    rapid = datasets["fraud_signals"].query("signal_type == 'RAPID_TRANSACTIONS'")
    if not len(rapid):
        pytest.skip("no rapid-transaction signals")
    assert (rapid["signal_value"] <= fs.RAPID_WINDOW_SECONDS).all()


def test_severity_escalates_with_magnitude(datasets):
    """A larger measured deviation must map to a higher severity band."""
    amounts = datasets["fraud_signals"].query("signal_type == 'HIGH_AMOUNT'")
    if len(amounts) < 20:
        pytest.skip("not enough high-amount signals to compare")
    order = {"LOW": 0, "MEDIUM": 1, "HIGH": 2, "CRITICAL": 3}
    ranked = amounts.assign(rank=amounts["severity"].map(order))
    assert ranked.groupby("rank")["signal_value"].median().is_monotonic_increasing


def test_detection_never_precedes_the_transaction(datasets, generated):
    """detected_at must follow the transaction it describes.

    Compared against the window rather than every row, because the quality
    injector re-dates a few transactions months into the future *after*
    detection ran. For those rows the recorded timestamp is the corrupt value,
    so detection legitimately appears to precede it -- which is itself a
    data-quality problem for the pipeline to notice, not a generator bug.
    """
    summary, config = generated
    signals = datasets["fraud_signals"]
    if not len(signals):
        pytest.skip("no signals")

    transactions = datasets["transactions"].drop_duplicates("transaction_id")
    stamps = pd.to_datetime(
        transactions.set_index("transaction_id")["transaction_timestamp"],
        errors="coerce", format="mixed",
    ).reindex(signals["transaction_id"])
    detected = pd.to_datetime(signals["detected_at"]).to_numpy()

    usable = stamps.notna().to_numpy()
    violations = int((detected[usable] < stamps.to_numpy()[usable]).sum())
    budget = (
        summary.defects.get("transactions.future_timestamp", 0)
        + summary.defects.get("transactions.duplicate_transaction_id", 0)
    )
    assert violations <= budget


def test_multiple_signals_can_share_a_transaction(datasets):
    """An account takeover should trip several detectors at once."""
    signals = datasets["fraud_signals"]
    if len(signals) < 10:
        pytest.skip("too few signals")
    assert signals["transaction_id"].value_counts().max() > 1


def test_signal_types_all_appear_at_scale(datasets):
    """Every detector must be reachable, not dead code."""
    signals = datasets["fraud_signals"]
    if len(signals) < 100:
        pytest.skip("too few signals to expect full coverage")
    produced = set(signals["signal_type"])
    # Velocity spike needs sustained daily volume that a small run may not reach.
    expected = set(fs.ref.SIGNAL_TYPES) - {"VELOCITY_SPIKE", "MULTIPLE_FAILED_LOGINS"}
    assert expected <= produced, f"missing detectors: {expected - produced}"


def test_zero_fraud_rate_produces_no_scenarios(tmp_path):
    from generator.main import run
    from tests.conftest import make_config

    config = make_config(tmp_path)
    config = replace(
        config,
        fraud=replace(config.fraud, fraud_rate=0.0),
        runtime=replace(config.runtime, validate=False, progress=False),
    )
    summary = run(config)
    assert summary.scenario_counts == {}
    assert summary.detector["fraud_transactions"] == 0


def test_scenario_planning_needs_customers():
    """With no eligible victims the planner yields nothing rather than failing."""
    from generator.profiles import CustomerBehaviour
    from tests.conftest import make_config

    empty = CustomerBehaviour(
        profile_index=np.empty(0, np.int8),
        home_country=np.empty(0, np.int16),
        roam_country=np.empty((0, 4), np.int16),
        roam_count=np.empty(0, np.int8),
        preferred_category=np.empty((0, 6), np.int8),
        preferred_count=np.empty(0, np.int8),
        signup_epoch=np.empty(0, np.int64),
        amount_scale=np.empty(0),
        activity_weight=np.empty(0),
    )
    config = make_config(pathlib.Path(tempfile.mkdtemp()))
    assert len(sc.plan_scenarios(config, empty)) == 0


def test_account_takeover_requests_an_attacker_device(generated):
    """The new device must become a real dimension row, not a dangling key."""
    _, config = generated
    from generator.generators.customers import generate_customers

    _, behaviour = generate_customers(config)
    plan = sc.plan_scenarios(config, behaviour)
    takeover = plan.kind == sc.SCENARIO_INDEX["ACCOUNT_TAKEOVER"]
    assert len(plan.device_owner) == int(takeover.sum())
    if takeover.any():
        # The attacker device appears just before the scenario begins.
        assert (plan.device_first_seen <= plan.anchor[takeover]).all()


def test_attacker_devices_are_untrusted(datasets, generated):
    """A device enrolled during a takeover cannot be a trusted one."""
    _, config = generated
    devices = datasets["devices"]
    from generator.generators.customers import generate_customers

    _, behaviour = generate_customers(config)
    plan = sc.plan_scenarios(config, behaviour)
    if not len(plan.device_owner):
        pytest.skip("no takeovers planned")
    attacker_rows = devices.tail(len(plan.device_owner))
    assert not attacker_rows["trusted"].any()
