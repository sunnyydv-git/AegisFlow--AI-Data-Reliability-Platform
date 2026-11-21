"""Fraud signal detection.

This module is a *detector*, not a labeller. It scans every transaction in the
run and has no access to the fraud scenario ground truth -- it cannot tell an
authored takeover from an unlucky legitimate customer. Signals are emitted only
where observable behaviour deviates from what that specific customer has done
before, which is what makes the output meaningful to the downstream pipeline
and what makes measuring detector precision against ground truth a real test
rather than a tautology.

Every threshold is *relative to the customer*. A flat "amount > $2,000" rule
would flag most HIGH_VALUE customers constantly and never catch a NORMAL
customer's $900 anomaly. So amount deviation is measured against that customer's
own expanding mean, and velocity against their own typical daily count.

Why this runs on a numeric projection
-------------------------------------
Detection needs per-customer history, which fights against time-chunked
streaming. Rather than carrying mutable per-customer state through the stream, a
compact numeric view of every transaction (about 30 bytes per row -- 300 MB at
ten million) is accumulated as chunks are written, then processed in one pass
that sorts by customer and computes each signal with grouped array operations.
A Python row loop would take minutes at ten million rows; this takes seconds.

It also runs on the *clean* stream, before data-quality defects are injected.
That keeps the two concerns separable: a signal always points at a well-formed
transaction, and a broken record is a pipeline problem rather than a fraud
finding.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np
import pandas as pd

from generator.config import Config
from generator.utils import random_utils as ru
from generator.utils import reference_data as ref

SCHEMA: tuple[str, ...] = (
    "signal_id", "transaction_id", "signal_type", "signal_value",
    "severity", "detected_at",
)

#: Transactions a customer must already have before deviation means anything.
#: Without this, every customer's first purchase looks like a new device in a
#: new country at an unprecedented amount.
MIN_HISTORY = 4

#: HIGH_AMOUNT: multiples of the customer's own expanding mean.
HIGH_AMOUNT_RATIO = 6.0
HIGH_AMOUNT_SEVERITY_BREAKS = (6.0, 12.0, 25.0)

#: RAPID_TRANSACTIONS: this many transactions inside this window.
RAPID_COUNT = 5
RAPID_WINDOW_SECONDS = 15 * 60

#: VELOCITY_SPIKE: a day this many times busier than the customer's norm.
VELOCITY_RATIO = 4.0
VELOCITY_MIN_DAILY = 4
VELOCITY_SEVERITY_BREAKS = (4.0, 8.0, 16.0)

#: IMPOSSIBLE_TRAVEL: implied ground speed above this is not achievable.
#: A long-haul flight averages roughly 800-900 km/h door to door, so 1,000 km/h
#: leaves headroom for a genuine traveller and still catches teleportation.
IMPOSSIBLE_SPEED_KMH = 1000.0
IMPOSSIBLE_MIN_KM = 1000.0
IMPOSSIBLE_SEVERITY_BREAKS = (1000.0, 2500.0, 6000.0)

#: MULTIPLE_FAILED_LOGINS: failures within a window, and how long the resulting
#: burst keeps tainting subsequent transactions.
FAILED_LOGIN_COUNT = 3
FAILED_LOGIN_WINDOW_SECONDS = 20 * 60
FAILED_LOGIN_LOOKBACK_SECONDS = 2 * 3600
FAILED_LOGIN_SEVERITY_BREAKS = (3.0, 5.0, 8.0)

#: Detection latency, in seconds after the transaction.
DETECTION_LATENCY_SECONDS = (1, 45)


@dataclass
class SignalInput:
    """Compact numeric projection of the transaction and login streams.

    Only the columns detection actually needs, in the narrowest dtype that
    holds them. ``id_ordinal`` records each transaction's identifier number so
    the string IDs can be rebuilt for output without storing them.
    """

    customer: list[np.ndarray] = field(default_factory=list)
    timestamp: list[np.ndarray] = field(default_factory=list)
    country: list[np.ndarray] = field(default_factory=list)
    device: list[np.ndarray] = field(default_factory=list)
    category: list[np.ndarray] = field(default_factory=list)
    amount_usd: list[np.ndarray] = field(default_factory=list)
    id_ordinal: list[np.ndarray] = field(default_factory=list)
    merchant_risk: list[np.ndarray] = field(default_factory=list)

    login_customer: list[np.ndarray] = field(default_factory=list)
    login_timestamp: list[np.ndarray] = field(default_factory=list)
    login_failed: list[np.ndarray] = field(default_factory=list)

    def add_transactions(
        self, context: dict[str, np.ndarray], id_ordinals: np.ndarray,
        merchant_risk_index: np.ndarray,
    ) -> None:
        if not context or context["customer_index"].size == 0:
            return
        self.customer.append(context["customer_index"].astype(np.int32))
        self.timestamp.append(context["timestamp"].astype(np.int64))
        self.country.append(context["country_index"].astype(np.int8))
        self.device.append(context["device_index"].astype(np.int32))
        self.category.append(context["category_index"].astype(np.int8))
        self.amount_usd.append(context["amount_usd"].astype(np.float32))
        self.id_ordinal.append(np.asarray(id_ordinals, dtype=np.int64))
        self.merchant_risk.append(np.asarray(merchant_risk_index, dtype=np.int8))

    def add_logins(
        self, customer_index: np.ndarray, timestamp: np.ndarray, failed: np.ndarray
    ) -> None:
        if customer_index is None or len(customer_index) == 0:
            return
        self.login_customer.append(np.asarray(customer_index, dtype=np.int32))
        self.login_timestamp.append(np.asarray(timestamp, dtype=np.int64))
        self.login_failed.append(np.asarray(failed, dtype=bool))

    @property
    def transaction_count(self) -> int:
        return int(sum(part.size for part in self.customer))

    def _stack(self, parts: list[np.ndarray], dtype) -> np.ndarray:
        return np.concatenate(parts) if parts else np.empty(0, dtype=dtype)

    def materialize(self) -> dict[str, np.ndarray]:
        return {
            "customer": self._stack(self.customer, np.int32),
            "timestamp": self._stack(self.timestamp, np.int64),
            "country": self._stack(self.country, np.int8),
            "device": self._stack(self.device, np.int32),
            "category": self._stack(self.category, np.int8),
            "amount_usd": self._stack(self.amount_usd, np.float32),
            "id_ordinal": self._stack(self.id_ordinal, np.int64),
            "merchant_risk": self._stack(self.merchant_risk, np.int8),
            "login_customer": self._stack(self.login_customer, np.int32),
            "login_timestamp": self._stack(self.login_timestamp, np.int64),
            "login_failed": self._stack(self.login_failed, bool),
        }


def detect_signals(
    config: Config, signal_input: SignalInput, id_width: int, transaction_id_width: int
) -> pd.DataFrame:
    """Run every detector and return the fraud_signals dataset."""
    data = signal_input.materialize()
    total = data["customer"].size
    if total == 0:
        return _empty_signals()

    rng = ru.derive_rng(config.seed, "fraud_signals")

    # Sort by (customer, timestamp): grouped array operations replace what would
    # otherwise be a per-customer Python loop.
    order = np.lexsort((data["timestamp"], data["customer"]))
    customer = data["customer"][order]
    timestamp = data["timestamp"][order]
    country = data["country"][order].astype(np.int64)
    device = data["device"][order]
    category = data["category"][order].astype(np.int64)
    amount = data["amount_usd"][order].astype(np.float64)
    id_ordinal = data["id_ordinal"][order]
    merchant_risk = data["merchant_risk"][order].astype(np.int64)

    group = _GroupIndex(customer)
    has_history = group.position >= MIN_HISTORY

    detections: list[tuple[np.ndarray, str, np.ndarray, np.ndarray]] = []

    detections.append(_detect_new_device(device, timestamp, has_history))
    detections.append(_detect_new_country(customer, country, timestamp, has_history))
    detections.append(
        _detect_unusual_merchant(customer, category, timestamp, merchant_risk, has_history)
    )
    detections.append(_detect_high_amount(amount, group))
    detections.append(_detect_rapid_transactions(timestamp, group))
    detections.append(_detect_velocity_spike(customer, timestamp, group))
    detections.append(_detect_impossible_travel(country, timestamp, group))
    detections.append(
        _detect_failed_logins(
            customer, timestamp, data["login_customer"], data["login_timestamp"],
            data["login_failed"], config,
        )
    )

    rows_index: list[np.ndarray] = []
    rows_type: list[np.ndarray] = []
    rows_value: list[np.ndarray] = []
    rows_severity: list[np.ndarray] = []

    for hit_index, signal_type, value, severity in detections:
        if hit_index.size == 0:
            continue
        rows_index.append(hit_index)
        rows_type.append(np.full(hit_index.size, signal_type, dtype=object))
        rows_value.append(value)
        rows_severity.append(severity)

    if not rows_index:
        return _empty_signals()

    hit = np.concatenate(rows_index)
    signal_type = np.concatenate(rows_type)
    signal_value = np.concatenate(rows_value)
    severity = np.concatenate(rows_severity)

    # Order signals by the transaction they describe so the output is stable and
    # naturally clustered per transaction.
    presentation = np.lexsort((signal_type.astype(str), timestamp[hit]))
    hit = hit[presentation]
    signal_type = signal_type[presentation]
    signal_value = signal_value[presentation]
    severity = severity[presentation]

    latency = rng.integers(
        DETECTION_LATENCY_SECONDS[0], DETECTION_LATENCY_SECONDS[1] + 1, size=hit.size
    )
    transaction_ids = np.char.add(
        "T", np.char.zfill(id_ordinal[hit].astype("U"), transaction_id_width)
    )

    return pd.DataFrame(
        {
            "signal_id": ru.make_ids("S", hit.size, id_width),
            "transaction_id": transaction_ids,
            "signal_type": signal_type,
            "signal_value": np.round(signal_value.astype(np.float64), 4),
            "severity": severity,
            "detected_at": ru.epoch_to_datetime64(timestamp[hit] + latency),
        }
    )


def _empty_signals() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "signal_id": pd.Series(dtype=object),
            "transaction_id": pd.Series(dtype=object),
            "signal_type": pd.Series(dtype=object),
            "signal_value": pd.Series(dtype="float64"),
            "severity": pd.Series(dtype=object),
            "detected_at": pd.Series(dtype="datetime64[s]"),
        }
    )


# --------------------------------------------------------------------------
# Grouping helpers
# --------------------------------------------------------------------------

class _GroupIndex:
    """Run-length structure over a sorted group key.

    Provides each row's position within its customer's history and the index of
    that customer's first row, which together let expanding statistics be
    computed with global cumulative sums instead of per-group loops.
    """

    def __init__(self, keys: np.ndarray) -> None:
        size = keys.size
        is_first = np.empty(size, dtype=bool)
        is_first[0] = True
        if size > 1:
            is_first[1:] = keys[1:] != keys[:-1]
        self.is_first = is_first
        row = np.arange(size)
        self.start = np.maximum.accumulate(np.where(is_first, row, 0))
        self.position = row - self.start
        self.size = size

    def expanding_prior_mean(self, values: np.ndarray) -> np.ndarray:
        """Mean of all earlier rows in the same group; 0 where there are none."""
        total = np.cumsum(values)
        exclusive = total - values
        base = np.where(self.start > 0, total[np.maximum(self.start - 1, 0)], 0.0)
        base = np.where(self.is_first, exclusive, base)
        prior_sum = exclusive - base
        return np.divide(
            prior_sum, self.position,
            out=np.zeros_like(prior_sum, dtype=np.float64),
            where=self.position > 0,
        )

    def lag(self, values: np.ndarray, distance: int = 1, fill=0):
        """Value ``distance`` rows earlier in the same group, plus a validity mask."""
        shifted = np.full(self.size, fill, dtype=values.dtype)
        if self.size > distance:
            shifted[distance:] = values[:-distance]
        return shifted, self.position >= distance


def _first_occurrence_mask(keys: np.ndarray, timestamp: np.ndarray) -> np.ndarray:
    """Mark the chronologically first row for each distinct key."""
    if keys.size == 0:
        return np.zeros(0, dtype=bool)
    order = np.lexsort((timestamp, keys))
    sorted_keys = keys[order]
    is_first = np.empty(keys.size, dtype=bool)
    is_first[0] = True
    if keys.size > 1:
        is_first[1:] = sorted_keys[1:] != sorted_keys[:-1]
    mask = np.zeros(keys.size, dtype=bool)
    mask[order[is_first]] = True
    return mask


def _severity_from(value: np.ndarray, breaks: tuple[float, float, float]) -> np.ndarray:
    """Bucket a magnitude into LOW / MEDIUM / HIGH / CRITICAL."""
    level = (
        (value >= breaks[0]).astype(np.int64)
        + (value >= breaks[1]).astype(np.int64)
        + (value >= breaks[2]).astype(np.int64)
    )
    return np.asarray(ref.SEVERITIES, dtype=object)[level]


def _composite(group: np.ndarray, value: np.ndarray) -> np.ndarray:
    """Pack a group key and a small categorical into one int64 key."""
    return group.astype(np.int64) * 1024 + value.astype(np.int64)


# --------------------------------------------------------------------------
# Individual detectors
# --------------------------------------------------------------------------

def _detect_new_device(device, timestamp, has_history):
    """First appearance of a device on an account that already has history.

    Suppressed for a customer's opening transactions, where a "new" device is
    simply the device they signed up on.
    """
    hit = np.flatnonzero(_first_occurrence_mask(device, timestamp) & has_history)
    # Value carries no magnitude -- a device is new or it is not.
    return hit, "NEW_DEVICE", np.ones(hit.size), np.full(hit.size, "MEDIUM", dtype=object)


def _detect_new_country(customer, country, timestamp, has_history):
    """First transaction from a country this customer has never used.

    Fires for genuine travellers too, and it should: on its own a new country is
    weak evidence. Severity stays LOW so the downstream pipeline has to combine
    it with something else -- which is precisely the lesson the TRAVELER profile
    exists to teach.
    """
    keys = _composite(customer, country)
    hit = np.flatnonzero(_first_occurrence_mask(keys, timestamp) & has_history)
    return hit, "NEW_COUNTRY", np.ones(hit.size), np.full(hit.size, "LOW", dtype=object)


def _detect_unusual_merchant(customer, category, timestamp, merchant_risk, has_history):
    """First use of a merchant category, restricted to riskier categories.

    Requiring elevated merchant risk stops ordinary category exploration -- a
    customer buying flowers for the first time -- from generating noise.
    """
    keys = _composite(customer, category)
    novel = _first_occurrence_mask(keys, timestamp) & has_history & (merchant_risk >= 1)
    hit = np.flatnonzero(novel)
    severity = np.where(merchant_risk[hit] >= 2, "MEDIUM", "LOW").astype(object)
    return hit, "UNUSUAL_MERCHANT", merchant_risk[hit].astype(np.float64) + 1.0, severity


def _detect_high_amount(amount, group):
    """Amount far above the customer's own expanding average.

    Relative, not absolute: this is what lets the same detector catch a NORMAL
    customer's $900 charge and stay quiet about a HIGH_VALUE customer's $3,000
    one. ``signal_value`` is the observed multiple.
    """
    prior_mean = group.expanding_prior_mean(amount)
    eligible = (group.position >= MIN_HISTORY) & (prior_mean > 0)
    ratio = np.divide(
        amount, prior_mean, out=np.zeros_like(amount), where=prior_mean > 0
    )
    hit = np.flatnonzero(eligible & (ratio >= HIGH_AMOUNT_RATIO))
    return (
        hit, "HIGH_AMOUNT", ratio[hit],
        _severity_from(ratio[hit], HIGH_AMOUNT_SEVERITY_BREAKS),
    )


def _detect_rapid_transactions(timestamp, group):
    """RAPID_COUNT transactions inside RAPID_WINDOW_SECONDS.

    The card-testing signature. ``signal_value`` is the elapsed seconds the
    burst took, so a tighter burst reads as more suspicious.
    """
    lag, valid = group.lag(timestamp, distance=RAPID_COUNT - 1, fill=np.int64(0))
    elapsed = timestamp - lag
    hit = np.flatnonzero(valid & (elapsed <= RAPID_WINDOW_SECONDS))
    span = elapsed[hit].astype(np.float64)
    # Tighter bursts escalate: under a minute is critical, a quarter hour is low.
    severity = np.where(
        span <= 60, "CRITICAL", np.where(span <= 300, "HIGH", np.where(span <= 600, "MEDIUM", "LOW"))
    ).astype(object)
    return hit, "RAPID_TRANSACTIONS", span, severity


def _detect_velocity_spike(customer, timestamp, group):
    """A day far busier for this customer than their own typical day.

    Distinct from RAPID_TRANSACTIONS, which is about a burst of minutes. This is
    about a day's total volume, so it catches sustained abuse that never trips a
    short window. Emitted once per customer-day, on that day's last transaction.
    """
    if customer.size == 0:
        return np.empty(0, np.int64), "VELOCITY_SPIKE", np.empty(0), np.empty(0, object)

    day = timestamp // ru.SECONDS_PER_DAY
    day_key = customer.astype(np.int64) * 100_000 + day

    unique_days, inverse, counts = np.unique(day_key, return_inverse=True, return_counts=True)
    per_row_day_count = counts[inverse]

    # Each customer's mean transactions per active day.
    customer_of_day = unique_days // 100_000
    _, day_inverse, days_active = np.unique(
        customer_of_day, return_inverse=True, return_counts=True
    )
    total_per_customer = np.zeros(days_active.size, dtype=np.float64)
    np.add.at(total_per_customer, day_inverse, counts)
    mean_daily = total_per_customer / days_active

    # Map each row to its customer's mean via the day it belongs to.
    per_row_mean = mean_daily[day_inverse[inverse]]
    ratio = np.divide(
        per_row_day_count, per_row_mean,
        out=np.zeros(customer.size, dtype=np.float64), where=per_row_mean > 0,
    )

    # Last row of each customer-day: day_key is not globally sorted, so compare
    # against the next row within the same customer group.
    next_key = np.empty_like(day_key)
    next_key[:-1] = day_key[1:]
    next_key[-1] = -1
    is_day_end = (day_key != next_key) | np.append(group.is_first[1:], True)

    hit = np.flatnonzero(
        is_day_end
        & (per_row_day_count >= VELOCITY_MIN_DAILY)
        & (ratio >= VELOCITY_RATIO)
    )
    return (
        hit, "VELOCITY_SPIKE", ratio[hit],
        _severity_from(ratio[hit], VELOCITY_SEVERITY_BREAKS),
    )


def _detect_impossible_travel(country, timestamp, group):
    """Consecutive transactions implying an unachievable ground speed.

    This is the detector that must not simply count countries. It computes the
    great-circle distance between consecutive transaction locations and divides
    by elapsed time, so a traveller flying London to New York over eight hours
    passes and the same hop in twenty minutes does not. ``signal_value`` is the
    implied speed in km/h.
    """
    coords = np.array([[c.latitude, c.longitude] for c in ref.COUNTRIES])
    prev_country, valid = group.lag(country, distance=1, fill=np.int64(0))
    prev_time, _ = group.lag(timestamp, distance=1, fill=np.int64(0))

    distance = ru.haversine_km(
        coords[prev_country, 0], coords[prev_country, 1],
        coords[country, 0], coords[country, 1],
    )
    hours = np.maximum((timestamp - prev_time) / 3600.0, 1.0 / 3600.0)
    speed = distance / hours

    hit = np.flatnonzero(
        valid & (distance >= IMPOSSIBLE_MIN_KM) & (speed >= IMPOSSIBLE_SPEED_KMH)
    )
    return (
        hit, "IMPOSSIBLE_TRAVEL", speed[hit],
        _severity_from(speed[hit], IMPOSSIBLE_SEVERITY_BREAKS),
    )


def _detect_failed_logins(
    customer, timestamp, login_customer, login_timestamp, login_failed, config
):
    """Transactions that follow a burst of rejected login attempts.

    Two vectorised passes. First, each failed login counts how many failures
    that same customer had in the preceding window -- done with a composite
    (customer, time) key so one global ``searchsorted`` respects customer
    boundaries. Failures reaching the threshold become "burst" moments. Second,
    each transaction looks back for the most recent burst belonging to its own
    customer and fires if one lands inside the lookback.
    """
    empty = (np.empty(0, np.int64), "MULTIPLE_FAILED_LOGINS", np.empty(0), np.empty(0, object))
    if login_customer.size == 0 or customer.size == 0:
        return empty

    failed_mask = login_failed
    if not failed_mask.any():
        return empty

    failed_customer = login_customer[failed_mask].astype(np.int64)
    failed_time = login_timestamp[failed_mask].astype(np.int64)
    order = np.lexsort((failed_time, failed_customer))
    failed_customer = failed_customer[order]
    failed_time = failed_time[order]

    origin = int(min(failed_time.min(), timestamp.min())) - ru.SECONDS_PER_DAY
    keys = (failed_customer << 32) | (failed_time - origin)

    window_start = np.maximum(failed_time - FAILED_LOGIN_WINDOW_SECONDS - origin, 0)
    lower = np.searchsorted(keys, (failed_customer << 32) | window_start, side="left")
    failures_in_window = np.arange(keys.size) - lower + 1

    burst = failures_in_window >= FAILED_LOGIN_COUNT
    if not burst.any():
        return empty

    burst_customer = failed_customer[burst]
    burst_time = failed_time[burst]
    burst_size = failures_in_window[burst].astype(np.float64)
    burst_keys = (burst_customer << 32) | (burst_time - origin)

    # Most recent burst at or before each transaction, for the same customer.
    transaction_keys = (customer.astype(np.int64) << 32) | (timestamp - origin)
    position = np.searchsorted(burst_keys, transaction_keys, side="right") - 1
    valid = position >= 0
    # A negative position would index from the end of the array, so clamp first
    # and rely on `valid` to discard those rows.
    safe = np.maximum(position, 0)
    same_customer = valid & (burst_customer[safe] == customer)
    within = same_customer & (
        (timestamp - burst_time[safe]) <= FAILED_LOGIN_LOOKBACK_SECONDS
    ) & (timestamp >= burst_time[safe])

    hit = np.flatnonzero(within)
    if hit.size == 0:
        return empty
    value = burst_size[safe[hit]]
    return (
        hit, "MULTIPLE_FAILED_LOGINS", value,
        _severity_from(value, FAILED_LOGIN_SEVERITY_BREAKS),
    )


# --------------------------------------------------------------------------
# Evaluation against ground truth
# --------------------------------------------------------------------------

def evaluate_against_ground_truth(
    signals: pd.DataFrame, ground_truth: pd.DataFrame, total_transactions: int
) -> dict[str, float]:
    """Score the detector against the authored scenarios.

    Reported for confidence, not for tuning: the detector is deliberately
    imperfect. Perfect recall would mean the fraud is trivially separable and the
    downstream modelling exercise would be worthless, and perfect precision
    would mean no legitimate customer ever looks odd -- which is false in every
    real payments dataset.
    """
    flagged = set(signals["transaction_id"].tolist()) if len(signals) else set()
    fraudulent = set(ground_truth["transaction_id"].tolist()) if len(ground_truth) else set()

    true_positive = len(flagged & fraudulent)
    precision = true_positive / len(flagged) if flagged else 0.0
    recall = true_positive / len(fraudulent) if fraudulent else 0.0

    per_scenario: dict[str, float] = {}
    if len(ground_truth):
        for scenario, rows in ground_truth.groupby("scenario"):
            ids = set(rows["transaction_id"].tolist())
            per_scenario[scenario] = len(ids & flagged) / len(ids) if ids else 0.0

    return {
        "signals": int(len(signals)),
        "flagged_transactions": len(flagged),
        "fraud_transactions": len(fraudulent),
        "flag_rate": len(flagged) / total_transactions if total_transactions else 0.0,
        "precision": precision,
        "recall": recall,
        "recall_by_scenario": per_scenario,
    }
