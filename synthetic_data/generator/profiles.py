"""Behavioural profiles: the reason customers behave like people.

Without profiles, every "customer" is statistically identical, and the only way
to make a transaction look anomalous is to stamp a label on it. With profiles,
each customer carries a persistent baseline -- typical spend, typical velocity,
typical countries, typical merchant categories -- and anomaly becomes a real
*relative* concept: $2,900 is unremarkable for a HIGH_VALUE customer and a
five-sigma event for a NORMAL one.

Two profiles exist specifically to keep the downstream fraud problem honest:

* TRAVELER transacts from several countries legitimately, so a naive
  "multiple countries == fraud" rule will generate false positives. Geography
  has to be judged against time and distance, not on its own.
* HIGH_RISK produces more genuinely suspicious behaviour without being fraud by
  definition, so the pipeline cannot simply key off the profile.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import NamedTuple

import numpy as np

from generator.utils import random_utils as ru
from generator.utils import reference_data as ref


class Profile(NamedTuple):
    name: str
    #: Share of the customer population.
    weight: float
    #: Multiplier on the category-typical purchase amount.
    amount_multiplier: float
    #: Extra lognormal spread added to the category sigma. Higher means a
    #: customer's own spending is less predictable.
    amount_sigma_bonus: float
    #: Multiplier on transactions per customer, relative to NORMAL.
    activity: float
    #: P(transaction occurs in the customer's home country).
    home_country_bias: float
    #: Number of additional countries this customer legitimately transacts from.
    roam_countries: int
    #: Mean number of devices, before the global 1-3 shaping.
    device_lambda: float
    #: P(a login attempt fails) for this customer.
    failed_login_rate: float
    #: P(a transaction ends FAILED or DECLINED).
    decline_rate: float
    #: Number of merchant categories the customer habitually uses.
    preferred_categories: int
    #: P(a transaction strays outside those preferred categories).
    category_exploration: float
    #: Relative likelihood of being targeted by a fraud scenario.
    scenario_susceptibility: float
    #: P(LOW), P(MEDIUM), P(HIGH) risk_tier -- the assigned tier is a *view* of
    #: the customer, correlated with behaviour but not a perfect oracle for it.
    risk_tier_weights: tuple[float, float, float]
    #: P(BASIC), P(STANDARD), P(PREMIUM), P(BUSINESS) account_type.
    account_type_weights: tuple[float, float, float, float]


PROFILES: tuple[Profile, ...] = (
    Profile(
        name="NORMAL",
        weight=0.62,
        amount_multiplier=1.00,
        amount_sigma_bonus=0.00,
        activity=1.00,
        home_country_bias=0.985,
        roam_countries=1,
        device_lambda=1.6,
        failed_login_rate=0.035,
        decline_rate=0.045,
        preferred_categories=4,
        category_exploration=0.10,
        scenario_susceptibility=0.7,
        risk_tier_weights=(0.86, 0.13, 0.01),
        account_type_weights=(0.46, 0.38, 0.13, 0.03),
    ),
    Profile(
        name="HIGH_VALUE",
        weight=0.10,
        amount_multiplier=6.00,
        amount_sigma_bonus=0.15,
        activity=0.70,
        home_country_bias=0.94,
        roam_countries=2,
        device_lambda=2.3,
        failed_login_rate=0.025,
        decline_rate=0.030,
        preferred_categories=5,
        category_exploration=0.16,
        scenario_susceptibility=1.6,
        risk_tier_weights=(0.78, 0.19, 0.03),
        account_type_weights=(0.04, 0.20, 0.46, 0.30),
    ),
    Profile(
        name="FREQUENT",
        weight=0.15,
        amount_multiplier=0.55,
        amount_sigma_bonus=0.05,
        activity=3.20,
        home_country_bias=0.975,
        roam_countries=1,
        device_lambda=1.9,
        failed_login_rate=0.040,
        decline_rate=0.055,
        preferred_categories=6,
        category_exploration=0.14,
        scenario_susceptibility=1.0,
        risk_tier_weights=(0.80, 0.18, 0.02),
        account_type_weights=(0.34, 0.40, 0.22, 0.04),
    ),
    Profile(
        name="TRAVELER",
        weight=0.08,
        amount_multiplier=1.60,
        amount_sigma_bonus=0.20,
        activity=1.20,
        # Deliberately low: a traveler is abroad often enough that country
        # changes alone must not be treated as evidence of fraud.
        home_country_bias=0.55,
        roam_countries=4,
        device_lambda=2.1,
        failed_login_rate=0.055,
        decline_rate=0.070,
        preferred_categories=5,
        category_exploration=0.22,
        scenario_susceptibility=1.2,
        risk_tier_weights=(0.62, 0.32, 0.06),
        account_type_weights=(0.22, 0.36, 0.32, 0.10),
    ),
    Profile(
        name="HIGH_RISK",
        weight=0.05,
        amount_multiplier=1.30,
        amount_sigma_bonus=0.55,
        activity=1.50,
        home_country_bias=0.80,
        roam_countries=3,
        device_lambda=3.4,
        failed_login_rate=0.180,
        decline_rate=0.190,
        preferred_categories=4,
        category_exploration=0.40,
        scenario_susceptibility=3.5,
        risk_tier_weights=(0.20, 0.44, 0.36),
        account_type_weights=(0.56, 0.28, 0.11, 0.05),
    ),
)

PROFILE_NAMES: tuple[str, ...] = tuple(p.name for p in PROFILES)
PROFILE_BY_NAME: dict[str, Profile] = {p.name: p for p in PROFILES}
PROFILE_INDEX: dict[str, int] = {p.name: i for i, p in enumerate(PROFILES)}

MAX_ROAM_COUNTRIES = max(p.roam_countries for p in PROFILES)
MAX_PREFERRED_CATEGORIES = max(p.preferred_categories for p in PROFILES)


def profile_field(field_name: str) -> np.ndarray:
    """Return one profile attribute as an array indexed by profile index.

    Lets per-row lookups stay vectorised: ``profile_field("activity")[profile_idx]``
    gives every customer's activity multiplier in one indexing operation.
    """
    return np.array([getattr(p, field_name) for p in PROFILES], dtype=np.float64)


@dataclass
class CustomerBehaviour:
    """Per-customer behavioural state, stored column-wise.

    Deliberately arrays-of-columns rather than a list of objects: at one million
    customers a per-customer Python object costs hundreds of megabytes and makes
    every lookup a dict access, whereas these arrays are contiguous and index in
    bulk. This is the table the transaction, login and fraud generators all read
    from, so it is the single source of truth for "how does this customer
    normally behave".
    """

    profile_index: np.ndarray        # (n,) int8  -> index into PROFILES
    home_country: np.ndarray         # (n,) int16 -> index into ref.COUNTRIES
    roam_country: np.ndarray         # (n, MAX_ROAM) int16, padded with home
    roam_count: np.ndarray           # (n,) int8  -> usable columns of roam_country
    preferred_category: np.ndarray   # (n, MAX_PREF) int8 -> index into categories
    preferred_count: np.ndarray      # (n,) int8
    signup_epoch: np.ndarray         # (n,) int64
    #: Customer-specific multiplier on top of the profile's amount multiplier,
    #: so two NORMAL customers still differ from each other.
    amount_scale: np.ndarray         # (n,) float64
    activity_weight: np.ndarray      # (n,) float64, unnormalised sampling weight

    def __len__(self) -> int:
        return len(self.profile_index)

    @property
    def profile_name(self) -> np.ndarray:
        return np.asarray(PROFILE_NAMES, dtype=object)[self.profile_index]


def assign_profiles(rng: np.random.Generator, count: int) -> np.ndarray:
    """Draw a behavioural profile index for each customer."""
    return weighted_profile_indices(rng, count)


def weighted_profile_indices(rng: np.random.Generator, count: int) -> np.ndarray:
    weights = [p.weight for p in PROFILES]
    return ru.weighted_indices(rng, count, weights).astype(np.int8)


def build_behaviour(
    rng: np.random.Generator,
    profile_index: np.ndarray,
    home_country: np.ndarray,
    signup_epoch: np.ndarray,
) -> CustomerBehaviour:
    """Derive the full behavioural state table from profiles and geography."""
    count = len(profile_index)
    country_count = len(ref.COUNTRIES)
    category_count = len(ref.MERCHANT_CATEGORIES)

    roam_needed = profile_field("roam_countries").astype(np.int64)[profile_index]
    roam_country = np.repeat(
        home_country.astype(np.int16).reshape(-1, 1), MAX_ROAM_COUNTRIES, axis=1
    )
    # Alternate countries are drawn by global popularity, so a traveler's
    # secondary countries are plausible destinations rather than uniform noise.
    # Column 0 is always the home country, so alternates start at column 1 and a
    # customer needing `roam_needed` countries fills columns 1..roam_needed-1.
    # Unused columns keep the home value, which makes an out-of-range draw
    # degrade to "stayed home" rather than to a wrong country.
    country_weights = ru.normalize([c.weight for c in ref.COUNTRIES])
    for column in range(1, MAX_ROAM_COUNTRIES):
        active = roam_needed > column
        picks = int(active.sum())
        if picks:
            roam_country[active, column] = rng.choice(
                country_count, size=picks, p=country_weights
            ).astype(np.int16)

    preferred_needed = profile_field("preferred_categories").astype(np.int64)[profile_index]
    preferred_category = np.zeros((count, MAX_PREFERRED_CATEGORIES), dtype=np.int8)
    category_weights = ru.normalize(ref.MERCHANT_CATEGORY_WEIGHTS)
    for column in range(MAX_PREFERRED_CATEGORIES):
        active = preferred_needed > column
        picks = int(active.sum())
        if picks:
            preferred_category[active, column] = rng.choice(
                category_count, size=picks, p=category_weights
            ).astype(np.int8)

    # Per-customer spend multiplier: lognormal around 1.0 so individuals differ
    # within a profile without changing the profile's central tendency.
    amount_scale = rng.lognormal(mean=0.0, sigma=0.35, size=count)

    # Activity weight decides how many transactions each customer receives.
    # The gamma factor produces the long tail real platforms have, where a small
    # minority of accounts drive a large share of volume.
    activity = profile_field("activity")[profile_index]
    activity_weight = activity * rng.gamma(shape=2.0, scale=0.5, size=count)
    activity_weight = np.maximum(activity_weight, 1e-6)

    return CustomerBehaviour(
        profile_index=profile_index.astype(np.int8),
        home_country=home_country.astype(np.int16),
        roam_country=roam_country,
        roam_count=np.clip(roam_needed, 1, MAX_ROAM_COUNTRIES).astype(np.int8),
        preferred_category=preferred_category,
        preferred_count=np.clip(preferred_needed, 1, MAX_PREFERRED_CATEGORIES).astype(np.int8),
        signup_epoch=signup_epoch.astype(np.int64),
        amount_scale=amount_scale,
        activity_weight=activity_weight,
    )
