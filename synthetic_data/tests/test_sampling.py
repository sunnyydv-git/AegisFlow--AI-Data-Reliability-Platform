"""Constraint guarantees of the time-aware samplers.

These two classes carry the temporal invariants of the whole dataset --
``signup_date <= transaction_timestamp`` and
``device.first_seen <= transaction_timestamp`` -- so they are tested directly
rather than only through their effect on generated output.
"""

from __future__ import annotations

import numpy as np
import pytest

from generator.utils import random_utils as ru
from generator.utils.sampling import (
    OwnedResourceSampler,
    TimeEligibleSampler,
    composite_time_key,
)


@pytest.fixture
def rng():
    return ru.derive_rng(42, "sampling-test")


def test_never_returns_an_unavailable_candidate(rng):
    available = np.arange(20) * 100
    sampler = TimeEligibleSampler(available, np.ones(20))
    times = rng.integers(0, 2000, 5000)
    times = np.maximum(times, 0)
    picks = sampler.sample(rng, times)
    assert (available[picks] <= times).all()


def test_only_available_candidates_are_reachable(rng):
    available = np.array([0, 10, 20, 30, 40])
    sampler = TimeEligibleSampler(available, np.ones(5))
    picks = sampler.sample(rng, np.full(3000, 25))
    # 25 makes candidates 0..2 available and 3..4 not.
    assert set(picks.tolist()) == {0, 1, 2}


def test_weights_are_respected_within_the_available_prefix(rng):
    available = np.zeros(3, dtype=np.int64)
    sampler = TimeEligibleSampler(available, np.array([1.0, 1.0, 8.0]))
    picks = sampler.sample(rng, np.zeros(20_000, dtype=np.int64))
    share = (picks == 2).mean()
    assert 0.75 < share < 0.85


def test_impossible_time_raises(rng):
    sampler = TimeEligibleSampler(np.array([100, 200]), np.ones(2))
    with pytest.raises(ValueError, match="no candidate is available"):
        sampler.sample(rng, np.array([50]))


def test_rejects_empty_and_non_positive_weights():
    with pytest.raises(ValueError):
        TimeEligibleSampler(np.empty(0, np.int64), np.empty(0))
    with pytest.raises(ValueError, match="strictly positive"):
        TimeEligibleSampler(np.array([0, 1]), np.array([1.0, 0.0]))


def test_owned_resource_respects_owner_and_time(rng):
    owner = np.array([0, 0, 0, 1, 2, 2])
    exists_from = np.array([0, 50, 90, 0, 0, 30])
    sampler = OwnedResourceSampler(owner, exists_from, owner_count=3, time_origin=0)

    owners = np.repeat([0, 1, 2], 2000)
    times = np.repeat([70, 500, 45], 2000)
    picks = sampler.sample(rng, owners, times)

    assert (owner[picks] == owners).all()
    assert (exists_from[picks] <= times).all()


def test_owned_resource_widens_as_resources_appear(rng):
    owner = np.zeros(3, dtype=np.int64)
    exists_from = np.array([0, 50, 90])
    sampler = OwnedResourceSampler(
        owner, exists_from, owner_count=1, time_origin=0, primary_bias=0.0
    )
    for moment, expected in ((10, {0}), (60, {0, 1}), (95, {0, 1, 2})):
        picks = sampler.sample(rng, np.zeros(2000, np.int64), np.full(2000, moment))
        assert set(picks.tolist()) == expected


def test_primary_bias_concentrates_on_the_first_resource(rng):
    owner = np.zeros(4, dtype=np.int64)
    exists_from = np.zeros(4, dtype=np.int64)
    sampler = OwnedResourceSampler(
        owner, exists_from, owner_count=1, time_origin=0, primary_bias=0.8
    )
    picks = sampler.sample(rng, np.zeros(20_000, np.int64), np.zeros(20_000, np.int64))
    assert 0.82 < (picks == 0).mean() < 0.88  # 0.8 + 0.2/4


def test_composite_key_orders_by_group_then_time():
    keys = composite_time_key(np.array([0, 0, 1, 1]), np.array([50, 10, 5, 99]), 0)
    assert keys[1] < keys[0] < keys[2] < keys[3]


def test_composite_key_rejects_out_of_range_offsets():
    with pytest.raises(ValueError, match="32 unsigned bits"):
        composite_time_key(np.array([0]), np.array([-5]), 0)


def test_scales_to_a_million_candidates(rng):
    """The prefix-sum design must stay O(rows log n), not O(rows x candidates)."""
    size = 1_000_000
    available = np.sort(rng.integers(0, 10**7, size))
    sampler = TimeEligibleSampler(available, rng.gamma(2.0, 0.5, size) + 1e-6)
    times = np.sort(rng.integers(int(available.min()), 10**7, size))
    picks = sampler.sample(rng, times)
    assert (available[picks] <= times).all()
