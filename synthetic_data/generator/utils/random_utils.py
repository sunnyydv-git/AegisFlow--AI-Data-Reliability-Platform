"""Randomness, identifier and geometry helpers.

Reproducibility model
---------------------
A single global ``random.seed(42)`` is reproducible only as long as nobody
touches the code: insert one extra RNG call in the customer generator and every
downstream draw shifts, so transactions change even though transaction logic
did not. Instead every component derives its own independent generator from the
master seed plus its own name::

    rng = derive_rng(42, "transactions")

Editing the customer generator therefore leaves transaction output identical,
which makes regressions attributable and lets tests pin one dataset at a time.

The name is folded into the seed with BLAKE2b rather than the built-in ``hash``
because ``hash`` on ``str`` is salted per process (PYTHONHASHSEED), which would
make runs irreproducible across invocations -- the exact opposite of the goal.
"""

from __future__ import annotations

import hashlib
from datetime import date, datetime, timezone

import numpy as np
from faker import Faker

from generator.utils import reference_data as ref

SECONDS_PER_DAY = 86_400


# --------------------------------------------------------------------------
# Seeding
# --------------------------------------------------------------------------

def derive_seed(master_seed: int, component: str) -> int:
    """Fold a component name into the master seed, stably across processes."""
    digest = hashlib.blake2b(
        component.encode("utf-8"), digest_size=8, key=str(master_seed).encode("utf-8")
    ).digest()
    return int.from_bytes(digest, "big")


def derive_rng(master_seed: int, component: str) -> np.random.Generator:
    """Return an independent NumPy generator for one component of the pipeline."""
    return np.random.default_rng(derive_seed(master_seed, component))


def derive_faker(master_seed: int, component: str, locales: list[str] | None = None) -> Faker:
    """Return a seeded Faker instance.

    Faker keeps its seed in class-level state, so ``Faker.seed_instance`` is used
    to keep this instance independent of any other Faker in the process.
    """
    fake = Faker(locales) if locales else Faker()
    fake.seed_instance(derive_seed(master_seed, component) % (2**32))
    return fake


# --------------------------------------------------------------------------
# Weighted sampling
# --------------------------------------------------------------------------

def normalize(weights) -> np.ndarray:
    """Normalise a weight vector to sum to 1.

    Reference weights are hand-written and only approximately normalised on
    purpose: a table should stay easy to edit without recomputing every other
    row. Normalising at the point of use keeps that safe.
    """
    arr = np.asarray(weights, dtype=np.float64)
    if arr.ndim != 1 or arr.size == 0:
        raise ValueError("weights must be a non-empty 1-D vector")
    if np.any(arr < 0):
        raise ValueError("weights must be non-negative")
    total = arr.sum()
    if total <= 0:
        raise ValueError("weights must sum to a positive value")
    return arr / total


def weighted_indices(rng: np.random.Generator, size: int, weights) -> np.ndarray:
    """Draw ``size`` category indices from a weight vector."""
    probabilities = normalize(weights)
    return rng.choice(len(probabilities), size=size, p=probabilities)


def weighted_choices(rng: np.random.Generator, size: int, values, weights) -> np.ndarray:
    """Draw ``size`` values from ``values`` according to ``weights``."""
    picks = weighted_indices(rng, size, weights)
    return np.asarray(values, dtype=object)[picks]


def conditional_draw(
    rng: np.random.Generator,
    keys: np.ndarray,
    table: dict[str, tuple[tuple[str, ...], tuple[float, ...]]],
) -> np.ndarray:
    """Draw one value per row from a P(value | key) lookup table.

    Grouping rows by key keeps this vectorised: one ``rng.choice`` per distinct
    key rather than one per row, which is what makes conditional realism
    affordable at ten million rows.

    Draws are assigned back by boolean mask, so the result depends only on how
    many rows share each key -- not on the order the keys happen to appear in.
    """
    out = np.empty(len(keys), dtype=object)
    for key in sorted(table):
        mask = keys == key
        count = int(mask.sum())
        if count:
            values, weights = table[key]
            out[mask] = weighted_choices(rng, count, values, weights)
    return out


# --------------------------------------------------------------------------
# Identifiers
# --------------------------------------------------------------------------

def make_ids(prefix: str, count: int, width: int = 8, start: int = 0) -> np.ndarray:
    """Build ``count`` zero-padded identifiers such as ``C00000001``.

    Built through NumPy string ops rather than a Python f-string loop: at ten
    million rows the loop costs several seconds and holds every intermediate
    object, while this stays in one contiguous buffer.
    """
    numbers = np.arange(start, start + count, dtype=np.int64).astype("U")
    return np.char.add(prefix, np.char.zfill(numbers, width))


def id_width_for(count: int) -> int:
    """Pick an identifier width that stays fixed-length up to ``count`` rows."""
    return max(6, len(str(max(count - 1, 0))))


# --------------------------------------------------------------------------
# Synthetic IP addresses
# --------------------------------------------------------------------------

def synthetic_ips(
    rng: np.random.Generator, country_indices: np.ndarray
) -> np.ndarray:
    """Generate non-routable RFC 1918 addresses that cluster by country.

    Layout is ``10.<country>.<subnet>.<host>``: the second octet is the country
    index, so two transactions from the same country share a /16 the way real
    geo-IP allocations do, while the address can never reach a real host.
    """
    size = len(country_indices)
    second = np.asarray(country_indices, dtype=np.int64) % 256
    third = rng.integers(0, 256, size=size, dtype=np.int64)
    fourth = rng.integers(1, 255, size=size, dtype=np.int64)
    prefix = str(ref.IP_PRIVATE_PREFIX)
    return np.char.add(
        np.char.add(
            np.char.add(np.char.add(prefix + ".", second.astype("U")), "."),
            np.char.add(third.astype("U"), "."),
        ),
        fourth.astype("U"),
    )


# --------------------------------------------------------------------------
# Geography
# --------------------------------------------------------------------------

EARTH_RADIUS_KM = 6371.0


def haversine_km(lat1, lon1, lat2, lon2) -> np.ndarray:
    """Great-circle distance in km. Vectorised over NumPy arrays or scalars."""
    lat1, lon1, lat2, lon2 = (np.radians(np.asarray(v, dtype=np.float64))
                              for v in (lat1, lon1, lat2, lon2))
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = np.sin(dlat / 2.0) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin(dlon / 2.0) ** 2
    return 2.0 * EARTH_RADIUS_KM * np.arcsin(np.sqrt(np.clip(a, 0.0, 1.0)))


# --------------------------------------------------------------------------
# Time
# --------------------------------------------------------------------------

def to_epoch_seconds(value: date | datetime) -> int:
    """Convert a date or naive/aware datetime to a UTC epoch second count."""
    if isinstance(value, datetime):
        moment = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    else:
        moment = datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
    return int(moment.timestamp())


def sample_event_seconds(
    rng: np.random.Generator,
    size: int,
    start_epoch: int,
    end_epoch: int,
    utc_offsets: np.ndarray,
    growth: float = 1.35,
) -> np.ndarray:
    """Sample realistic UTC event times as epoch seconds.

    Three effects are layered so that time is a real dimension of the data
    rather than uniform noise:

    * weekday shape -- weekend retail lift, Monday trough
    * a linear volume trend across the window (``growth`` is the end/start ratio)
    * a diurnal curve applied in each customer's LOCAL time, then shifted to UTC
      by their offset, so 20:00 is busy in Tokyo and in New York at different
      absolute instants

    Timestamps are NOT sorted here; callers that need global time order sort the
    returned array. Returning it unsorted keeps this reusable for per-customer
    scenario work where local order is what matters.
    """
    if end_epoch <= start_epoch:
        raise ValueError("end must be after start")
    if size == 0:
        return np.empty(0, dtype=np.int64)

    total_days = max(1, (end_epoch - start_epoch) // SECONDS_PER_DAY)

    # Day-of-window weights: weekday seasonality times a linear trend.
    day_index = np.arange(total_days)
    weekday = (day_index + _weekday_of_epoch(start_epoch)) % 7
    weekday_weight = np.asarray(ref.WEEKDAY_WEIGHTS, dtype=np.float64)[weekday]
    trend = np.linspace(1.0, max(growth, 0.01), total_days)
    days = weighted_indices(rng, size, weekday_weight * trend)

    local_hour = weighted_indices(rng, size, ref.HOUR_WEIGHTS)
    minute = rng.integers(0, 60, size=size, dtype=np.int64)
    second = rng.integers(0, 60, size=size, dtype=np.int64)

    offset_seconds = (np.asarray(utc_offsets, dtype=np.float64) * 3600.0).astype(np.int64)
    epoch = (
        start_epoch
        + days.astype(np.int64) * SECONDS_PER_DAY
        + local_hour.astype(np.int64) * 3600
        + minute * 60
        + second
        - offset_seconds  # local wall clock -> UTC instant
    )
    # The offset shift can push a handful of events just outside the window.
    return np.clip(epoch, start_epoch, end_epoch - 1)


def _weekday_of_epoch(epoch_seconds: int) -> int:
    """Monday=0 weekday index for an epoch second count."""
    return datetime.fromtimestamp(epoch_seconds, tz=timezone.utc).weekday()


def epoch_to_datetime64(epoch_seconds: np.ndarray) -> np.ndarray:
    """Convert epoch seconds to numpy datetime64[s] for DataFrame construction."""
    return np.asarray(epoch_seconds, dtype="int64").astype("datetime64[s]")


def epoch_to_dates(epoch_seconds: np.ndarray) -> np.ndarray:
    """Convert epoch seconds to an object array of ``datetime.date``.

    Kept as real date objects rather than midnight timestamps so Parquet gets a
    DATE32 column and CSV renders ``2026-01-24`` instead of
    ``2026-01-24 00:00:00``. Only ever applied to dimension tables, where the
    per-object cost is negligible next to the fact tables.
    """
    days = np.asarray(epoch_seconds, dtype="int64").astype("datetime64[s]").astype("datetime64[D]")
    return days.astype(object)


def day_weight_cdf(
    start_epoch: int, end_epoch: int, growth: float = 1.35
) -> np.ndarray:
    """Cumulative distribution over days of the window.

    Combines weekday seasonality with a linear volume trend. Precomputed once
    per run so per-row day selection is a single ``searchsorted``.
    """
    total_days = max(1, (end_epoch - start_epoch) // SECONDS_PER_DAY)
    day_index = np.arange(total_days)
    weekday = (day_index + _weekday_of_epoch(start_epoch)) % 7
    weights = (
        np.asarray(ref.WEEKDAY_WEIGHTS, dtype=np.float64)[weekday]
        * np.linspace(1.0, max(growth, 0.01), total_days)
    )
    return np.cumsum(weights / weights.sum())


def sample_event_seconds_after(
    rng: np.random.Generator,
    start_epoch: int,
    end_epoch: int,
    earliest_epoch: np.ndarray,
    utc_offsets: np.ndarray,
    day_cdf: np.ndarray | None = None,
) -> np.ndarray:
    """Sample event times that never precede each row's own earliest instant.

    This is what makes ``signup_date <= transaction_timestamp`` hold by
    construction. The naive alternatives all fail: rejection sampling stalls for
    customers who signed up near the window end, and clamping a global draw up
    to the signup date would pile a spike of transactions onto every signup day.

    Instead the global day distribution is *truncated* per row. Drawing a
    uniform from ``[F(d0), 1]`` and inverting the CDF yields exactly the global
    weekday-and-trend distribution conditioned on "not before day d0" -- one
    uniform and one binary search per row, fully vectorised.

    The diurnal curve is then applied in the row's own local time and shifted to
    UTC by its offset, so evening peaks land at the right absolute instant for
    each country rather than all at once.
    """
    earliest_epoch = np.asarray(earliest_epoch, dtype=np.int64)
    size = earliest_epoch.size
    if size == 0:
        return np.empty(0, dtype=np.int64)
    if end_epoch <= start_epoch:
        raise ValueError("end must be after start")

    if day_cdf is None:
        day_cdf = day_weight_cdf(start_epoch, end_epoch)
    total_days = day_cdf.size

    # Earliest permitted day index within the window, clipped into range.
    floor_day = np.clip(
        (earliest_epoch - start_epoch) // SECONDS_PER_DAY, 0, total_days - 1
    ).astype(np.int64)

    lower = np.where(floor_day > 0, day_cdf[np.maximum(floor_day - 1, 0)], 0.0)
    draw = lower + rng.random(size) * (1.0 - lower)
    day = np.clip(np.searchsorted(day_cdf, draw, side="right"), floor_day, total_days - 1)

    local_hour = weighted_indices(rng, size, ref.HOUR_WEIGHTS).astype(np.int64)
    minute = rng.integers(0, 60, size=size, dtype=np.int64)
    second = rng.integers(0, 60, size=size, dtype=np.int64)
    offset_seconds = (np.asarray(utc_offsets, dtype=np.float64) * 3600.0).astype(np.int64)

    epoch = (
        start_epoch
        + day * SECONDS_PER_DAY
        + local_hour * 3600
        + minute * 60
        + second
        - offset_seconds
    )
    # The timezone shift can nudge an event just below its own floor or outside
    # the window; clamping a small minority is correct and does not distort the
    # distribution the way clamping a global draw would.
    lower_bound = np.maximum(earliest_epoch, start_epoch)
    return np.clip(epoch, lower_bound, end_epoch - 1).astype(np.int64)


def stable_uniform(master_seed: int, salt: str, ordinals: np.ndarray) -> np.ndarray:
    """Deterministic uniform draw in [0, 1) keyed to each row's own ordinal.

    Sequential RNG draws depend on how many values were requested before, so
    anything drawn per batch changes when the batch boundaries move. That makes
    ``chunk_size`` -- a pure memory knob -- silently alter the data, which is a
    trap for anyone tuning it.

    Hashing the row's global ordinal instead makes the draw a pure function of
    (seed, salt, row). Defect injection is then identical whether the run used
    one chunk or a thousand, and it is idempotent: re-deriving a row gives the
    same answer. This is the same reason distributed jobs key randomness to a
    record id rather than to a partition-local counter.

    ``salt`` names the independent stream, so a row's null-selection draw is
    uncorrelated with its duplicate-selection draw.
    """
    ordinals = np.asarray(ordinals, dtype=np.uint64)
    # SplitMix64 finalizer: a strong integer mixer, vectorised over the array.
    state = ordinals + np.uint64(derive_seed(master_seed, salt) | 1)
    state = (state ^ (state >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
    state = (state ^ (state >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
    state = state ^ (state >> np.uint64(31))
    # Top 53 bits give a uniform double without bias.
    return (state >> np.uint64(11)).astype(np.float64) * (1.0 / 9007199254740992.0)


def ordinals_from_ids(values, prefix_length: int = 1) -> np.ndarray:
    """Recover the numeric ordinal encoded in identifiers such as ``T0001234``.

    Lets a row's stable defect draw be derived from its own primary key, so the
    quality injector needs no extra bookkeeping threaded through the pipeline.
    """
    import pandas as pd  # local import keeps this module importable standalone

    return (
        pd.Series(values, dtype="string")
        .str.slice(prefix_length)
        .astype("int64")
        .to_numpy()
    )
