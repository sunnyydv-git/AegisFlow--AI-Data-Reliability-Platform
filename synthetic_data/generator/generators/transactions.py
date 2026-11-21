"""Transaction fact table -- the primary dataset.

Column derivation, not column randomisation
-------------------------------------------
Almost nothing here is drawn independently. The dependency chain is::

    customer (weighted by activity)
        -> timestamp   (truncated to >= signup, shaped by their local timezone)
        -> country     (home / roam / merchant, per their profile)
        -> currency    (from country)
        -> ip_address  (from country)
        -> device      (owned by them, existing by then)
        -> channel     (from device type)
        -> payment     (from channel)
        -> category    (from their habitual categories)
        -> merchant    (of that category, created by then, weighted by size)
        -> amount      (category basket x profile level x personal scale)
        -> status      (profile decline rate, amplified by amount and merchant risk)

That chain is the whole point: a $4,000 grocery purchase on a brand-new device
in a country the customer has never visited is *detectable* precisely because
each of those fields normally follows from the others.

Memory model
------------
Timestamps and customer assignments for the entire run are drawn up front (12
bytes per row -- 120 MB at ten million) and sorted once, so the stream is
globally time-ordered for the behavioural detector. Every other column is
materialised per chunk and released, so peak memory tracks ``chunk_size``
rather than total scale.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterator

import numpy as np
import pandas as pd

from generator import profiles as prof
from generator.config import Config
from generator.utils import random_utils as ru
from generator.utils import reference_data as ref
from generator.utils.sampling import OwnedResourceSampler, TimeEligibleSampler

SCHEMA: tuple[str, ...] = (
    "transaction_id", "customer_id", "merchant_id", "device_id",
    "transaction_timestamp", "amount", "currency", "payment_method",
    "country", "status", "channel", "ip_address",
)

#: P(a non-home transaction happens in a roam country) vs at the merchant's
#: country. The remainder models a cross-border online purchase.
ROAM_VS_MERCHANT_SPLIT = 0.62
#: Amount above which declines start rising, as a multiple of the customer's
#: own typical spend.
DECLINE_AMOUNT_THRESHOLD = 6.0
#: Of non-successful transactions, the share that are DECLINED rather than FAILED.
DECLINED_SHARE = 0.68


@dataclass
class EntityIndex:
    """Integer-space view of the dimension tables.

    Generators work in index space and only touch the string ID columns when
    building output rows. At ten million transactions, looking up a merchant
    category through a pandas string column per row is the difference between
    seconds and minutes.
    """

    customer_ids: np.ndarray
    merchant_ids: np.ndarray
    device_ids: np.ndarray
    behaviour: prof.CustomerBehaviour
    merchant_category: np.ndarray
    merchant_country: np.ndarray
    merchant_created: np.ndarray
    merchant_popularity: np.ndarray
    device_owner: np.ndarray
    device_first_seen: np.ndarray
    device_type: np.ndarray

    @property
    def customer_count(self) -> int:
        return len(self.behaviour)


def build_entity_index(
    customers: pd.DataFrame,
    behaviour: prof.CustomerBehaviour,
    merchants: pd.DataFrame,
    merchant_index: dict[str, np.ndarray],
    devices: pd.DataFrame,
    device_index: dict[str, np.ndarray],
) -> EntityIndex:
    return EntityIndex(
        customer_ids=customers["customer_id"].to_numpy(),
        merchant_ids=merchants["merchant_id"].to_numpy(),
        device_ids=devices["device_id"].to_numpy(),
        behaviour=behaviour,
        merchant_category=merchant_index["category_index"],
        merchant_country=merchant_index["country_index"],
        merchant_created=merchant_index["created_epoch"],
        merchant_popularity=merchant_index["popularity"],
        device_owner=device_index["owner_index"],
        device_first_seen=device_index["first_seen_epoch"],
        device_type=device_index["device_type"],
    )


class TransactionFactory:
    """Turns (customer, timestamp) pairs into fully-derived transaction rows.

    Kept as a class because the merchant and device samplers are expensive to
    build and are reused across every chunk and by the fraud scenario engine,
    which needs to create transactions that obey the same rules as ordinary ones
    while overriding specific fields.
    """

    def __init__(self, config: Config, entities: EntityIndex) -> None:
        self.config = config
        self.entities = entities
        self.rng = ru.derive_rng(config.seed, "transactions")

        country_lat = np.array([c.latitude for c in ref.COUNTRIES])
        country_lon = np.array([c.longitude for c in ref.COUNTRIES])
        self.country_offsets = np.array([c.utc_offset for c in ref.COUNTRIES])
        self.country_coords = np.column_stack([country_lat, country_lon])
        self.country_currency = np.asarray(
            [c.currency for c in ref.COUNTRIES], dtype=object
        )
        self.currency_scale = np.array(
            [ref.CURRENCY_SCALE[c.currency] for c in ref.COUNTRIES]
        )
        self.zero_decimal = np.array(
            [c.currency in ref.ZERO_DECIMAL_CURRENCIES for c in ref.COUNTRIES]
        )
        self.category_median = np.array(
            [ref.CATEGORY_AMOUNT_PROFILE[c][0] for c in ref.MERCHANT_CATEGORIES]
        )
        self.category_sigma = np.array(
            [ref.CATEGORY_AMOUNT_PROFILE[c][1] for c in ref.MERCHANT_CATEGORIES]
        )
        self.risk_multiplier = {"LOW": 1.0, "MEDIUM": 1.6, "HIGH": 2.8}

        # One merchant sampler per category, plus a global fallback for rows
        # whose chosen category has no merchant that existed yet.
        self._category_samplers: dict[int, TimeEligibleSampler] = {}
        for category in range(len(ref.MERCHANT_CATEGORIES)):
            members = np.flatnonzero(entities.merchant_category == category)
            if members.size:
                self._category_samplers[category] = _SubsetSampler(
                    members,
                    entities.merchant_created[members],
                    entities.merchant_popularity[members],
                )
        self._global_merchant_sampler = _SubsetSampler(
            np.arange(len(entities.merchant_created)),
            entities.merchant_created,
            entities.merchant_popularity,
        )

        self._device_sampler = OwnedResourceSampler(
            owner=entities.device_owner,
            exists_from=entities.device_first_seen,
            owner_count=entities.customer_count,
            time_origin=_time_origin(config, entities),
        )

        merchant_risk_names = np.asarray(["LOW", "MEDIUM", "HIGH"], dtype=object)
        self._merchant_risk_multiplier = np.array(
            [self.risk_multiplier[r] for r in merchant_risk_names]
        )

    # ------------------------------------------------------------------
    # Column derivation
    # ------------------------------------------------------------------

    def pick_countries(self, customer_index: np.ndarray, merchant_index: np.ndarray) -> np.ndarray:
        """Choose the country each transaction happens in.

        Home-country bias comes from the profile, so a TRAVELER genuinely
        transacts abroad about half the time while a NORMAL customer almost
        never does. Non-home transactions split between the customer's own roam
        countries and the merchant's country, the latter standing in for a
        cross-border online purchase.
        """
        behaviour = self.entities.behaviour
        size = customer_index.size
        bias = prof.profile_field("home_country_bias")[behaviour.profile_index][customer_index]

        home = behaviour.home_country[customer_index].astype(np.int64)
        at_home = self.rng.random(size) < bias

        roam_count = behaviour.roam_count[customer_index].astype(np.int64)
        roam_slot = (self.rng.random(size) * roam_count).astype(np.int64)
        roam_slot = np.minimum(roam_slot, roam_count - 1)
        roam = behaviour.roam_country[customer_index, roam_slot].astype(np.int64)

        merchant_country = self.entities.merchant_country[merchant_index].astype(np.int64)
        use_roam = self.rng.random(size) < ROAM_VS_MERCHANT_SPLIT
        away = np.where(use_roam, roam, merchant_country)

        return np.where(at_home, home, away)

    def pick_categories(self, customer_index: np.ndarray) -> np.ndarray:
        """Choose a merchant category from the customer's habitual set.

        Most transactions land inside the handful of categories the customer
        actually uses; ``category_exploration`` governs how often they stray.
        This baseline is exactly what the MERCHANT_ANOMALY scenario violates and
        what the UNUSUAL_MERCHANT detector looks for.
        """
        behaviour = self.entities.behaviour
        size = customer_index.size
        exploration = prof.profile_field("category_exploration")[
            behaviour.profile_index
        ][customer_index]

        preferred_count = behaviour.preferred_count[customer_index].astype(np.int64)
        slot = (self.rng.random(size) * preferred_count).astype(np.int64)
        slot = np.minimum(slot, preferred_count - 1)
        habitual = behaviour.preferred_category[customer_index, slot].astype(np.int64)

        explored = ru.weighted_indices(self.rng, size, ref.MERCHANT_CATEGORY_WEIGHTS)
        return np.where(self.rng.random(size) < exploration, explored, habitual)

    def pick_merchants(self, category: np.ndarray, timestamp: np.ndarray) -> np.ndarray:
        """Pick a merchant of the requested category that already existed."""
        out = np.empty(category.size, dtype=np.int64)
        unresolved = np.ones(category.size, dtype=bool)

        for category_id, sampler in self._category_samplers.items():
            mask = (category == category_id) & (timestamp >= sampler.earliest_available)
            if mask.any():
                out[mask] = sampler.sample(self.rng, timestamp[mask])
                unresolved[mask] = False

        # Rows whose category had no merchant yet fall back to any merchant that
        # did exist. Rare, and only near the window start at small scale.
        if unresolved.any():
            out[unresolved] = self._global_merchant_sampler.sample(
                self.rng, timestamp[unresolved]
            )
        return out

    def pick_devices(self, customer_index: np.ndarray, timestamp: np.ndarray) -> np.ndarray:
        return self._device_sampler.sample(self.rng, customer_index, timestamp)

    def compute_amounts(
        self,
        customer_index: np.ndarray,
        category: np.ndarray,
        country: np.ndarray,
        multiplier: np.ndarray | None = None,
    ) -> np.ndarray:
        """Derive amounts in the transaction's own currency.

        A lognormal is the right shape for purchase values: strictly positive,
        right-skewed, with a fat tail of large purchases. Its centre is the
        category's typical basket scaled by the customer's profile level and
        their personal multiplier, so "large" is always relative to the person.
        ``multiplier`` lets the fraud engine push a specific transaction well
        outside a customer's own baseline without special-casing the maths.
        """
        behaviour = self.entities.behaviour
        size = customer_index.size

        profile_amount = prof.profile_field("amount_multiplier")[behaviour.profile_index]
        sigma_bonus = prof.profile_field("amount_sigma_bonus")[behaviour.profile_index]

        centre = (
            self.category_median[category]
            * profile_amount[customer_index]
            * behaviour.amount_scale[customer_index]
        )
        if multiplier is not None:
            centre = centre * multiplier

        sigma = self.category_sigma[category] + sigma_bonus[customer_index]
        usd = np.exp(np.log(centre) + sigma * self.rng.standard_normal(size))

        local = usd * self.currency_scale[country]
        rounded = np.where(
            self.zero_decimal[country], np.round(local, 0), np.round(local, 2)
        )
        # Keep every legitimate amount strictly positive; zero and negative
        # amounts exist only where the quality injector deliberately puts them.
        return np.maximum(rounded, np.where(self.zero_decimal[country], 1.0, 0.01))

    def typical_amount_usd(self, customer_index: np.ndarray) -> np.ndarray:
        """The customer's own baseline spend in USD, used for relative thresholds."""
        behaviour = self.entities.behaviour
        profile_amount = prof.profile_field("amount_multiplier")[behaviour.profile_index]
        return (
            float(np.median(self.category_median))
            * profile_amount[customer_index]
            * behaviour.amount_scale[customer_index]
        )

    def compute_statuses(
        self,
        customer_index: np.ndarray,
        amount_usd_ratio: np.ndarray,
        merchant_risk_index: np.ndarray,
    ) -> np.ndarray:
        """Assign SUCCESS / FAILED / DECLINED.

        Failure is not uniform noise: it rises with the customer's own profile
        decline rate, with how far the amount exceeds their normal spend, and
        with the merchant's risk band. That correlation is what makes a burst of
        declines a usable fraud indicator downstream.
        """
        behaviour = self.entities.behaviour
        size = customer_index.size
        base = prof.profile_field("decline_rate")[behaviour.profile_index][customer_index]

        amount_pressure = 1.0 + np.clip(
            (amount_usd_ratio - DECLINE_AMOUNT_THRESHOLD) / DECLINE_AMOUNT_THRESHOLD,
            0.0, 3.0,
        )
        risk_pressure = self._merchant_risk_multiplier[merchant_risk_index]
        failure_probability = np.clip(base * amount_pressure * risk_pressure, 0.0, 0.85)

        failed = self.rng.random(size) < failure_probability
        declined = failed & (self.rng.random(size) < DECLINED_SHARE)

        status = np.full(size, "SUCCESS", dtype=object)
        status[failed] = "FAILED"
        status[declined] = "DECLINED"
        return status

    def pick_channels_and_payment(
        self, device_index: np.ndarray
    ) -> tuple[np.ndarray, np.ndarray]:
        device_type = self.entities.device_type[device_index]
        channel = ru.conditional_draw(self.rng, device_type, ref.CHANNEL_BY_DEVICE_TYPE)
        payment = ru.conditional_draw(self.rng, channel, ref.PAYMENT_BY_CHANNEL)
        return channel, payment

    # ------------------------------------------------------------------
    # Row assembly
    # ------------------------------------------------------------------

    def build_rows(
        self,
        transaction_ids: np.ndarray,
        customer_index: np.ndarray,
        timestamp: np.ndarray,
        merchant_index: np.ndarray | None = None,
        device_index: np.ndarray | None = None,
        country: np.ndarray | None = None,
        amount_multiplier: np.ndarray | None = None,
        category: np.ndarray | None = None,
        status: np.ndarray | None = None,
    ) -> tuple[pd.DataFrame, dict[str, np.ndarray]]:
        """Assemble complete transaction rows, deriving anything not supplied.

        The optional overrides are what let the fraud scenario engine express
        "same customer, but a brand-new device in a country they have never
        visited" without duplicating the derivation logic.
        """
        entities = self.entities
        size = customer_index.size

        if category is None:
            category = self.pick_categories(customer_index)
        if merchant_index is None:
            merchant_index = self.pick_merchants(category, timestamp)
        else:
            category = entities.merchant_category[merchant_index].astype(np.int64)
        if device_index is None:
            device_index = self.pick_devices(customer_index, timestamp)
        if country is None:
            country = self.pick_countries(customer_index, merchant_index)

        amount = self.compute_amounts(
            customer_index, category, country, multiplier=amount_multiplier
        )
        amount_usd = amount / self.currency_scale[country]
        amount_ratio = amount_usd / np.maximum(self.typical_amount_usd(customer_index), 1e-6)

        merchant_risk_index = _merchant_risk_index(
            entities.merchant_category[merchant_index]
        )
        # Scenarios may dictate the outcome for some rows and defer on others
        # (card testing is defined by refusals; a takeover cash-out may well
        # succeed), so a partially-populated status array is filled in rather
        # than replaced wholesale.
        derived = self.compute_statuses(customer_index, amount_ratio, merchant_risk_index)
        if status is None:
            status = derived
        else:
            status = np.asarray(status, dtype=object).copy()
            missing = pd.isna(status)
            if missing.any():
                status[missing] = derived[missing]
        channel, payment = self.pick_channels_and_payment(device_index)

        frame = pd.DataFrame(
            {
                "transaction_id": transaction_ids,
                "customer_id": entities.customer_ids[customer_index],
                "merchant_id": entities.merchant_ids[merchant_index],
                "device_id": entities.device_ids[device_index],
                "transaction_timestamp": ru.epoch_to_datetime64(timestamp),
                "amount": amount,
                "currency": self.country_currency[country],
                "payment_method": payment,
                "country": np.asarray(ref.COUNTRY_CODES, dtype=object)[country],
                "status": status,
                "channel": channel,
                "ip_address": ru.synthetic_ips(self.rng, country),
            }
        )

        context = {
            "customer_index": customer_index,
            "merchant_index": merchant_index,
            "device_index": device_index,
            "country_index": country,
            "category_index": np.asarray(category, dtype=np.int64),
            "timestamp": timestamp,
            "amount_usd": amount_usd,
            "amount_ratio": amount_ratio,
        }
        return frame, context

    # ------------------------------------------------------------------
    # Background stream
    # ------------------------------------------------------------------

    def draw_background_assignments(self, count: int) -> tuple[np.ndarray, np.ndarray]:
        """Draw (customer, timestamp) for the whole background stream, time-sorted.

        Customers are drawn first, weighted by activity, and their timezone then
        shapes the timestamp. Doing it in this order is what allows the local
        diurnal curve and the signup constraint to hold simultaneously.
        """
        if count <= 0:
            return np.empty(0, dtype=np.int64), np.empty(0, dtype=np.int64)

        behaviour = self.entities.behaviour
        cumulative = np.cumsum(behaviour.activity_weight)
        draw = self.rng.random(count) * cumulative[-1]
        customer_index = np.searchsorted(cumulative, draw, side="right")
        customer_index = np.minimum(customer_index, len(behaviour) - 1)

        offsets = self.country_offsets[behaviour.home_country[customer_index]]
        day_cdf = ru.day_weight_cdf(self.config.time.start_epoch, self.config.time.end_epoch)
        timestamp = ru.sample_event_seconds_after(
            self.rng,
            self.config.time.start_epoch,
            self.config.time.end_epoch,
            behaviour.signup_epoch[customer_index],
            offsets,
            day_cdf=day_cdf,
        )

        order = np.argsort(timestamp, kind="stable")
        return customer_index[order], timestamp[order]


class _SubsetSampler:
    """A ``TimeEligibleSampler`` over a subset, returning original indices."""

    def __init__(self, members: np.ndarray, available_at: np.ndarray, weights: np.ndarray) -> None:
        self._members = members
        self._inner = TimeEligibleSampler(available_at, np.maximum(weights, 1e-9))

    @property
    def earliest_available(self) -> int:
        return self._inner.earliest_available

    def sample(self, rng: np.random.Generator, times: np.ndarray) -> np.ndarray:
        return self._members[self._inner.sample(rng, times)]


def _merchant_risk_index(category_index: np.ndarray) -> np.ndarray:
    """Map merchant category to the modal risk band index (0=LOW, 1=MED, 2=HIGH)."""
    table = np.array(
        [
            int(np.argmax(ref.MERCHANT_RISK_BY_CATEGORY[category]))
            for category in ref.MERCHANT_CATEGORIES
        ]
    )
    return table[np.asarray(category_index, dtype=np.int64)]


def _time_origin(config: Config, entities: EntityIndex) -> int:
    """Earliest instant any composite time key must encode."""
    candidates = [config.time.start_epoch]
    if entities.device_first_seen.size:
        candidates.append(int(entities.device_first_seen.min()))
    if len(entities.behaviour):
        candidates.append(int(entities.behaviour.signup_epoch.min()))
    return min(candidates) - ru.SECONDS_PER_DAY


def iter_background_chunks(
    factory: TransactionFactory,
    customer_index: np.ndarray,
    timestamp: np.ndarray,
    id_start: int,
    id_width: int,
    chunk_size: int,
) -> Iterator[tuple[pd.DataFrame, dict[str, np.ndarray]]]:
    """Yield time-ordered background transaction chunks."""
    total = customer_index.size
    for begin in range(0, total, chunk_size):
        end = min(begin + chunk_size, total)
        ids = ru.make_ids("T", end - begin, id_width, start=id_start + begin)
        yield factory.build_rows(
            transaction_ids=ids,
            customer_index=customer_index[begin:end],
            timestamp=timestamp[begin:end],
        )
