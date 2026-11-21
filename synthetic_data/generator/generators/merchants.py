"""Merchant dimension.

Merchant names are composed from per-category word pools rather than drawn from
Faker's company provider, because a payments dataset needs the *name to match
the category*: "Copper Bistro" should be a restaurant and "Volt Electronics" an
electronics retailer. A generic company name would leave category and name
unrelated, and anyone eyeballing the output would immediately see it was fake.

Repeated names are resolved by appending a branch number ("Fresh Mart Ltd #3"),
which is both a valid deduplication strategy and closer to reality than
inventing ever-stranger words: large merchant tables genuinely are full of
numbered branches of the same brand.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from generator.config import Config
from generator.utils import random_utils as ru
from generator.utils import reference_data as ref

SCHEMA: tuple[str, ...] = (
    "merchant_id", "merchant_name", "country", "category",
    "merchant_risk", "created_date",
)

#: Years of merchant onboarding history before the generation window.
ONBOARDING_YEARS = 6.0
#: Share of merchants that already existed when the window opened. Higher than
#: the customer equivalent: merchant onboarding is a slower, sales-led process.
EXISTING_MERCHANT_SHARE = 0.90
#: Merchants stop being onboarded this far into the window, so a new merchant
#: still has time to receive transactions.
NEW_MERCHANT_HEADROOM = 0.75


def generate_merchants(config: Config) -> tuple[pd.DataFrame, dict[str, np.ndarray]]:
    """Generate the merchant dimension plus the index arrays generators need.

    Returns the frame and a dict of raw arrays (category index, country index,
    creation epoch, sampling weight) so the transaction generator can work in
    integer index space instead of repeatedly parsing string columns.
    """
    count = config.dataset.merchants
    rng = ru.derive_rng(config.seed, "merchants")

    category_index = ru.weighted_indices(
        rng, count, ref.MERCHANT_CATEGORY_WEIGHTS
    ).astype(np.int8)
    categories = np.asarray(ref.MERCHANT_CATEGORIES, dtype=object)[category_index]

    country_index = ru.weighted_indices(
        rng, count, [c.weight for c in ref.COUNTRIES]
    ).astype(np.int16)

    merchant_risk = ru.conditional_draw(
        rng,
        categories,
        {
            category: (ref.RISK_TIERS, weights)
            for category, weights in ref.MERCHANT_RISK_BY_CATEGORY.items()
        },
    )

    created_epoch = _sample_created_epochs(rng, count, config)

    # Merchant popularity is heavily skewed: a handful of large merchants take a
    # large share of volume, most see very little. A Pareto-shaped weight gives
    # the transaction generator that concentration for free.
    popularity = rng.pareto(1.6, size=count) + 0.05

    frame = pd.DataFrame(
        {
            "merchant_id": ru.make_ids("M", count, ru.id_width_for(count)),
            "merchant_name": _generate_names(rng, category_index),
            "country": np.asarray(ref.COUNTRY_CODES, dtype=object)[country_index],
            "category": categories,
            "merchant_risk": merchant_risk,
            "created_date": ru.epoch_to_dates(created_epoch),
        }
    )

    index = {
        "category_index": category_index,
        "country_index": country_index,
        "created_epoch": created_epoch,
        "popularity": popularity,
    }
    return frame, index


def _sample_created_epochs(
    rng: np.random.Generator, count: int, config: Config
) -> np.ndarray:
    """Draw merchant creation dates, mostly before the generation window."""
    start = config.time.start_epoch
    window = config.time.end_epoch - start
    history = int(ONBOARDING_YEARS * 365 * ru.SECONDS_PER_DAY)

    is_existing = rng.random(count) < EXISTING_MERCHANT_SHARE
    existing_epoch = start - (rng.random(count) ** 1.5 * history).astype(np.int64) - 1
    in_window_epoch = start + (
        rng.random(count) * window * NEW_MERCHANT_HEADROOM
    ).astype(np.int64)

    created = np.where(is_existing, existing_epoch, in_window_epoch)
    created = (created // ru.SECONDS_PER_DAY) * ru.SECONDS_PER_DAY

    # At least one merchant must pre-date the window so the earliest
    # transactions have somewhere to go.
    if count:
        created[int(np.argmin(created))] = min(
            int(created.min()), start - ru.SECONDS_PER_DAY
        )
    return created.astype(np.int64)


def _generate_names(rng: np.random.Generator, category_index: np.ndarray) -> np.ndarray:
    """Compose category-appropriate brand names and de-duplicate by branch number."""
    count = len(category_index)
    names = np.empty(count, dtype=object)
    if count == 0:
        return names

    suffixes = np.asarray(ref.MERCHANT_SUFFIXES, dtype=object)
    for index, category in enumerate(ref.MERCHANT_CATEGORIES):
        mask = category_index == index
        needed = int(mask.sum())
        if not needed:
            continue
        prefixes, cores = ref.MERCHANT_NAME_PARTS[category]
        picked = (
            np.asarray(prefixes, dtype=object)[rng.integers(0, len(prefixes), needed)]
            + " "
            + np.asarray(cores, dtype=object)[rng.integers(0, len(cores), needed)]
            + " "
            + suffixes[rng.integers(0, len(suffixes), needed)]
        )
        names[mask] = picked

    return _disambiguate(names)


def _disambiguate(names: np.ndarray) -> np.ndarray:
    """Append a branch number to each repeat of a name after the first."""
    order = np.argsort(names.astype(str), kind="stable")
    sorted_names = names[order]
    # Position of each element within its run of equal values.
    is_new_run = np.empty(len(sorted_names), dtype=bool)
    is_new_run[0] = True
    if len(sorted_names) > 1:
        is_new_run[1:] = sorted_names[1:] != sorted_names[:-1]
    run_start = np.maximum.accumulate(np.where(is_new_run, np.arange(len(sorted_names)), 0))
    rank = np.arange(len(sorted_names)) - run_start

    result = sorted_names.copy()
    repeat = rank > 0
    if repeat.any():
        result[repeat] = (
            sorted_names[repeat] + " #" + (rank[repeat] + 1).astype(str).astype(object)
        )

    out = np.empty_like(names)
    out[order] = result
    return out
