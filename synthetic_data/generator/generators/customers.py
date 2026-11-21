"""Customer dimension.

Name generation
---------------
Faker gives genuinely diverse, locale-appropriate names, but each call costs
tens of microseconds -- fine for a thousand customers, half a minute for a
million. So rather than calling Faker once per customer, this builds a *name
pool* per locale and recombines first and last names from it. A 2,000 x 2,000
pool yields four million distinct combinations per locale at roughly 0.1% of the
Faker call count. Recombination does reuse surnames more mechanically than
reality, but real populations reuse names heavily too, and no downstream fraud
or quality logic depends on name uniqueness.

Signup cohorts
--------------
Most customers pre-date the generation window; the rest sign up during it, which
is what gives the dataset a growing customer base. That mid-window cohort is
also the reason ``signup_date <= transaction_timestamp`` needs enforcing rather
than assuming -- see ``generator/generators/transactions.py``.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from generator import profiles as prof
from generator.config import Config
from generator.utils import random_utils as ru
from generator.utils import reference_data as ref

SCHEMA: tuple[str, ...] = (
    "customer_id", "first_name", "last_name", "country",
    "signup_date", "account_type", "risk_tier", "age_group",
)

#: Years of history before the generation window that signups are spread over.
TENURE_YEARS = 3.0
#: Share of customers who existed before the window opened.
EXISTING_CUSTOMER_SHARE = 0.72
#: A mid-window signup needs time left to actually transact, so new signups stop
#: this far short of the window end.
NEW_SIGNUP_HEADROOM = 0.85


def generate_customers(config: Config) -> tuple[pd.DataFrame, prof.CustomerBehaviour]:
    """Generate the customer dimension and its behavioural state table."""
    count = config.dataset.customers
    rng = ru.derive_rng(config.seed, "customers")

    profile_index = prof.weighted_profile_indices(rng, count)
    country_index = ru.weighted_indices(
        rng, count, [c.weight for c in ref.COUNTRIES]
    ).astype(np.int16)
    country_codes = np.asarray(ref.COUNTRY_CODES, dtype=object)[country_index]

    signup_epoch = _sample_signup_epochs(rng, count, config)

    first_name, last_name = _generate_names(config.seed, country_index)

    account_type = _draw_by_profile(
        rng, profile_index, ref.ACCOUNT_TYPES, "account_type_weights"
    )
    risk_tier = _draw_by_profile(rng, profile_index, ref.RISK_TIERS, "risk_tier_weights")
    age_group = ru.weighted_choices(rng, count, ref.AGE_GROUPS, ref.AGE_GROUP_WEIGHTS)

    frame = pd.DataFrame(
        {
            "customer_id": ru.make_ids("C", count, ru.id_width_for(count)),
            "first_name": first_name,
            "last_name": last_name,
            "country": country_codes,
            "signup_date": ru.epoch_to_dates(signup_epoch),
            "account_type": account_type,
            "risk_tier": risk_tier,
            "age_group": age_group,
        }
    )

    behaviour = prof.build_behaviour(rng, profile_index, country_index, signup_epoch)
    return frame, behaviour


def _sample_signup_epochs(
    rng: np.random.Generator, count: int, config: Config
) -> np.ndarray:
    """Draw signup instants, split between pre-existing and in-window cohorts."""
    start = config.time.start_epoch
    end = config.time.end_epoch
    window = end - start
    history = int(TENURE_YEARS * 365 * ru.SECONDS_PER_DAY)

    is_existing = rng.random(count) < EXISTING_CUSTOMER_SHARE

    # Pre-window signups skew recent: platforms acquire faster as they grow, so
    # squaring a uniform draw concentrates tenure near the window start.
    recency = rng.random(count) ** 2
    existing_epoch = start - (recency * history).astype(np.int64) - 1

    in_window_epoch = start + (
        rng.random(count) * window * NEW_SIGNUP_HEADROOM
    ).astype(np.int64)

    signup = np.where(is_existing, existing_epoch, in_window_epoch)

    # Truncate to whole days -- signup_date is a date, and the transaction
    # eligibility check compares against this exact value.
    signup = (signup // ru.SECONDS_PER_DAY) * ru.SECONDS_PER_DAY

    # At least one customer must pre-date the window, otherwise the earliest
    # transactions would have no eligible customer to attach to.
    if count:
        signup[int(np.argmin(signup))] = min(int(signup.min()), start - ru.SECONDS_PER_DAY)
    return signup.astype(np.int64)


def _draw_by_profile(
    rng: np.random.Generator,
    profile_index: np.ndarray,
    values: tuple[str, ...],
    weight_attribute: str,
) -> np.ndarray:
    """Draw a categorical attribute using each profile's own weight vector.

    This is what makes account_type and risk_tier correlate with behaviour: a
    HIGH_VALUE customer is usually PREMIUM or BUSINESS, a HIGH_RISK customer
    usually carries a MEDIUM or HIGH tier. The correlation is deliberately
    imperfect so the pipeline cannot use risk_tier as a fraud oracle.
    """
    out = np.empty(len(profile_index), dtype=object)
    for index, profile in enumerate(prof.PROFILES):
        mask = profile_index == index
        picks = int(mask.sum())
        if picks:
            out[mask] = ru.weighted_choices(
                rng, picks, values, getattr(profile, weight_attribute)
            )
    return out


def _generate_names(
    master_seed: int, country_index: np.ndarray
) -> tuple[np.ndarray, np.ndarray]:
    """Build locale-appropriate names by recombining per-locale name pools."""
    count = len(country_index)
    first = np.empty(count, dtype=object)
    last = np.empty(count, dtype=object)
    if count == 0:
        return first, last

    locales = np.asarray([c.locale for c in ref.COUNTRIES], dtype=object)[country_index]
    rng = ru.derive_rng(master_seed, "customer_names")

    for locale in sorted(set(locales.tolist())):
        mask = locales == locale
        needed = int(mask.sum())
        pool_size = int(np.clip(needed, 32, 2_000))
        fake = ru.derive_faker(master_seed, f"names:{locale}", [locale])

        first_pool = np.array(
            sorted({fake.first_name() for _ in range(pool_size * 2)}), dtype=object
        )
        last_pool = np.array(
            sorted({fake.last_name() for _ in range(pool_size * 2)}), dtype=object
        )
        first[mask] = first_pool[rng.integers(0, len(first_pool), needed)]
        last[mask] = last_pool[rng.integers(0, len(last_pool), needed)]

    return first, last
