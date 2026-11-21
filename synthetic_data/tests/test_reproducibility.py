"""Determinism guarantees.

The seed contract has two halves, and both matter:

* the same seed and config produce byte-identical data, so a downstream
  pipeline can be tested against a fixed expectation;
* each component's randomness is independent, so editing one generator does
  not silently change every other dataset.

The second half is what makes the first half maintainable.
"""

from __future__ import annotations

from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from generator.generators.customers import generate_customers
from generator.generators.merchants import generate_merchants
from generator.main import run
from generator.utils import random_utils as ru
from tests.conftest import make_config, read_dataset

DATASETS = ("customers", "merchants", "devices", "transactions", "login_events", "fraud_signals")


def tiny(directory, **overrides):
    config = make_config(directory, **overrides)
    return replace(
        config,
        runtime=replace(config.runtime, validate=False, progress=False),
    )


def test_same_seed_reproduces_every_dataset(tmp_path):
    first = run(tiny(tmp_path / "a"))
    second = run(tiny(tmp_path / "b"))

    assert first.rows == second.rows
    assert first.defects == second.defects

    for name in DATASETS:
        left = read_dataset(first.config.output.directory, name)
        right = read_dataset(second.config.output.directory, name)
        pd.testing.assert_frame_equal(left, right, check_exact=True)


def test_different_seed_changes_the_data(tmp_path):
    first = run(tiny(tmp_path / "a"))
    second = run(replace(tiny(tmp_path / "b"), seed=4242))

    left = read_dataset(first.config.output.directory, "transactions")
    right = read_dataset(second.config.output.directory, "transactions")
    assert not left["amount"].equals(right["amount"])


def test_derived_seeds_are_stable_across_processes():
    """Component seeds must not depend on PYTHONHASHSEED.

    Python salts `hash()` on strings per process. If seed derivation used it,
    two runs of the same command would produce different data -- the exact
    opposite of the guarantee. These values are pinned to catch a regression
    back to a salted hash.
    """
    assert ru.derive_seed(42, "customers") == 12256643696517483167
    assert ru.derive_seed(42, "transactions") != ru.derive_seed(42, "customers")
    assert ru.derive_seed(43, "customers") != ru.derive_seed(42, "customers")


def test_components_are_independent(tmp_path):
    """Changing how many merchants exist must not perturb the customers.

    Per-component seeding is what buys this. Under a single global RNG, drawing
    a different number of merchant values would shift every subsequent draw and
    silently rewrite the customer table.
    """
    base = tiny(tmp_path / "a")
    more_merchants = replace(
        base, dataset=replace(base.dataset, merchants=base.dataset.merchants * 3)
    )

    customers_a, behaviour_a = generate_customers(base)
    customers_b, behaviour_b = generate_customers(more_merchants)

    pd.testing.assert_frame_equal(customers_a, customers_b)
    np.testing.assert_array_equal(behaviour_a.profile_index, behaviour_b.profile_index)


def test_merchants_unaffected_by_customer_count(tmp_path):
    base = tiny(tmp_path / "a")
    more_customers = replace(
        base, dataset=replace(base.dataset, customers=base.dataset.customers * 2,
                              devices=base.dataset.devices * 3)
    )
    merchants_a, _ = generate_merchants(base)
    merchants_b, _ = generate_merchants(more_customers)
    pd.testing.assert_frame_equal(merchants_a, merchants_b)


def test_rng_helpers_are_deterministic():
    left = ru.derive_rng(42, "x").integers(0, 10_000, 50)
    right = ru.derive_rng(42, "x").integers(0, 10_000, 50)
    np.testing.assert_array_equal(left, right)
