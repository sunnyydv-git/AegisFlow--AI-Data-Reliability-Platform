"""Device dimension.

The device count in config is a *target*, not a per-customer figure. Every
customer must own at least one device -- otherwise their transactions would have
no device to reference -- and the remainder is distributed so that most
customers hold one to three devices with a small heavy-tailed minority holding
more. HIGH_RISK customers cycle through more devices, which is what later makes
NEW_DEVICE a signal worth detecting rather than background noise.

Each customer's first device is first seen on their signup date: you cannot
create an account without a device. That guarantees every customer has one
device available from the very first moment they could transact, which is the
invariant ``OwnedResourceSampler`` depends on.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from generator import profiles as prof
from generator.config import Config
from generator.utils import random_utils as ru
from generator.utils import reference_data as ref

SCHEMA: tuple[str, ...] = (
    "device_id", "customer_id", "device_type", "operating_system",
    "browser", "first_seen", "trusted",
)

#: Nobody is modelled as holding more than this many devices.
MAX_DEVICES_PER_CUSTOMER = 8
#: A device needs this many days of history before it is considered trusted.
TRUST_MIN_AGE_DAYS = 30
#: P(trusted) for an established device, by whether it is the customer's primary.
TRUST_RATE_PRIMARY = 0.94
TRUST_RATE_SECONDARY = 0.62


def generate_devices(
    config: Config,
    customers: pd.DataFrame,
    behaviour: prof.CustomerBehaviour,
    extra_devices: tuple[np.ndarray, np.ndarray] | None = None,
) -> tuple[pd.DataFrame, dict[str, np.ndarray]]:
    """Generate the device dimension and its index arrays.

    ``extra_devices`` is an ``(owner_index, first_seen_epoch)`` pair requested by
    the fraud scenario planner. An account takeover means an attacker enrols a
    device the victim has never used, and that device has to be a real row in
    this table or the transaction referencing it would be an orphan -- a
    data-quality defect, which is emphatically not what an ATO is. These rows are
    appended after the organic devices, are never primary, and are never trusted.
    """
    rng = ru.derive_rng(config.seed, "devices")
    customer_count = len(behaviour)

    per_customer = _allocate_device_counts(
        rng, behaviour, target_total=config.dataset.devices
    )
    organic_total = int(per_customer.sum())

    # Expand to one row per device, carrying the owning customer index.
    owner_index = np.repeat(np.arange(customer_count, dtype=np.int64), per_customer)
    # Position of each device within its owner's set; 0 is the primary device.
    slot = np.arange(organic_total, dtype=np.int64) - np.repeat(
        np.concatenate(([0], np.cumsum(per_customer)[:-1])), per_customer
    )
    is_primary = slot == 0

    first_seen_epoch = _sample_first_seen(rng, behaviour, owner_index, is_primary, config)
    trusted = _assign_trust(rng, behaviour, owner_index, is_primary, first_seen_epoch, config)

    if extra_devices is not None and len(extra_devices[0]):
        extra_owner, extra_first_seen = extra_devices
        extra_owner = np.asarray(extra_owner, dtype=np.int64)
        extra_first_seen = np.asarray(extra_first_seen, dtype=np.int64)
        owner_index = np.concatenate([owner_index, extra_owner])
        first_seen_epoch = np.concatenate([first_seen_epoch, extra_first_seen])
        is_primary = np.concatenate(
            [is_primary, np.zeros(extra_owner.size, dtype=bool)]
        )
        trusted = np.concatenate([trusted, np.zeros(extra_owner.size, dtype=bool)])
        per_customer = per_customer + np.bincount(extra_owner, minlength=customer_count)

    total = owner_index.size

    device_type = ru.weighted_choices(
        rng, total, ref.DEVICE_TYPES, ref.DEVICE_TYPE_WEIGHTS
    )
    operating_system = ru.conditional_draw(rng, device_type, ref.OS_BY_DEVICE_TYPE)
    browser = ru.conditional_draw(rng, operating_system, ref.BROWSER_BY_OS)

    frame = pd.DataFrame(
        {
            "device_id": ru.make_ids("D", total, ru.id_width_for(total)),
            "customer_id": customers["customer_id"].to_numpy()[owner_index],
            "device_type": device_type,
            "operating_system": operating_system,
            "browser": browser,
            "first_seen": ru.epoch_to_datetime64(first_seen_epoch),
            "trusted": trusted,
        }
    )

    index = {
        "owner_index": owner_index,
        "first_seen_epoch": first_seen_epoch,
        "is_primary": is_primary,
        "device_type": device_type,
        "trusted": trusted,
        "per_customer": per_customer,
    }
    return frame, index


def _allocate_device_counts(
    rng: np.random.Generator, behaviour: prof.CustomerBehaviour, target_total: int
) -> np.ndarray:
    """Distribute the device target across customers, one each as a floor.

    Draws a Poisson-shaped desire per customer from their profile, then nudges
    the total toward the configured target. The nudging is done in bulk rounds
    rather than one device at a time so it stays fast at a million customers.
    """
    customer_count = len(behaviour)
    if customer_count == 0:
        return np.zeros(0, dtype=np.int64)

    lam = np.maximum(prof.profile_field("device_lambda")[behaviour.profile_index] - 1.0, 0.0)
    counts = 1 + rng.poisson(lam)
    counts = np.clip(counts, 1, MAX_DEVICES_PER_CUSTOMER).astype(np.int64)

    target_total = max(target_total, customer_count)

    for _ in range(24):
        shortfall = target_total - int(counts.sum())
        if shortfall == 0:
            break
        if shortfall > 0:
            room = counts < MAX_DEVICES_PER_CUSTOMER
            if not room.any():
                break
            # Weight additions by profile appetite so extra devices land on the
            # customers who plausibly own them.
            candidates = np.flatnonzero(room)
            weights = lam[candidates] + 0.05
            picks = rng.choice(
                candidates, size=min(shortfall, candidates.size),
                replace=False, p=weights / weights.sum(),
            )
            counts[picks] += 1
        else:
            removable = np.flatnonzero(counts > 1)
            if removable.size == 0:
                break
            picks = rng.choice(
                removable, size=min(-shortfall, removable.size), replace=False
            )
            counts[picks] -= 1

    return counts


def _sample_first_seen(
    rng: np.random.Generator,
    behaviour: prof.CustomerBehaviour,
    owner_index: np.ndarray,
    is_primary: np.ndarray,
    config: Config,
) -> np.ndarray:
    """Draw when each device was first seen.

    Primary devices appear at signup. Secondary devices appear at a random point
    afterwards, skewed early via a square-root draw so a customer's second
    device is usually well established rather than brand new -- which keeps the
    trusted flag meaningful.
    """
    signup = behaviour.signup_epoch[owner_index]
    end = config.time.end_epoch
    span = np.maximum(end - signup, 1)

    fraction = np.sqrt(rng.random(len(owner_index)))
    secondary = signup + (fraction * span).astype(np.int64)
    first_seen = np.where(is_primary, signup, secondary)
    return np.minimum(first_seen, end - 1).astype(np.int64)


def _assign_trust(
    rng: np.random.Generator,
    behaviour: prof.CustomerBehaviour,
    owner_index: np.ndarray,
    is_primary: np.ndarray,
    first_seen_epoch: np.ndarray,
    config: Config,
) -> np.ndarray:
    """Mark devices trusted based on age, primacy and owner risk appetite.

    Trust is earned, so a device first seen days before the window closes is
    never trusted regardless of who owns it. HIGH_RISK customers churn devices,
    so their established devices are also less likely to have been trusted.
    """
    age_seconds = config.time.end_epoch - first_seen_epoch
    established = age_seconds >= TRUST_MIN_AGE_DAYS * ru.SECONDS_PER_DAY

    base_rate = np.where(is_primary, TRUST_RATE_PRIMARY, TRUST_RATE_SECONDARY)
    # Scale down trust for customers whose profile churns devices.
    lam = prof.profile_field("device_lambda")[behaviour.profile_index][owner_index]
    churn_penalty = np.clip(1.0 - 0.10 * (lam - 1.6), 0.45, 1.0)

    return established & (rng.random(len(owner_index)) < base_rate * churn_penalty)
