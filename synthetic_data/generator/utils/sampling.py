"""Time-aware weighted sampling.

The problem
-----------
A transaction at time ``t`` may only reference a customer who had already signed
up by ``t``, and a device first seen by ``t``. Because customers sign up
*during* the generation window, that constraint is real -- not something the
data satisfies by accident.

The obvious fixes are all bad. Rejection sampling re-draws until the constraint
holds, which degenerates near the window start. Filtering the candidate pool per
row is O(rows x customers). Forcing every entity to pre-date the window throws
away the growing-customer-base signal that makes the dataset interesting.

The approach used here
----------------------
Sort candidates by their availability time and take a prefix sum of their
sampling weights. "Everyone available at time t" is then exactly the prefix
``[0:k)`` where ``k = searchsorted(available_at, t)``, and drawing from that
prefix with correct weights is a single uniform draw scaled to ``cumulative[k-1]``
followed by one more ``searchsorted``. Both are vectorised over the whole batch,
so the constraint costs O(rows log n) and is satisfied by construction rather
than by filtering afterwards.
"""

from __future__ import annotations

import numpy as np


class TimeEligibleSampler:
    """Weighted sampler restricted to candidates available at each draw time.

    Parameters
    ----------
    available_at:
        Epoch second at which each candidate becomes referenceable (customer
        signup, merchant creation).
    weights:
        Relative sampling weight per candidate. Must be positive.
    """

    def __init__(self, available_at: np.ndarray, weights: np.ndarray) -> None:
        available_at = np.asarray(available_at, dtype=np.int64)
        weights = np.asarray(weights, dtype=np.float64)
        if available_at.shape != weights.shape:
            raise ValueError("available_at and weights must have the same shape")
        if available_at.size == 0:
            raise ValueError("cannot sample from an empty candidate set")
        if np.any(weights <= 0):
            raise ValueError("weights must be strictly positive")

        # Stable sort so that equal availability times keep index order, which
        # keeps results reproducible across NumPy versions.
        self._order = np.argsort(available_at, kind="stable")
        self._available_sorted = available_at[self._order]
        self._cumulative = np.cumsum(weights[self._order])
        self._earliest = int(self._available_sorted[0])

    @property
    def earliest_available(self) -> int:
        """Epoch second at which the first candidate becomes referenceable."""
        return self._earliest

    def sample(self, rng: np.random.Generator, times: np.ndarray) -> np.ndarray:
        """Draw one candidate index per entry of ``times``.

        Every returned candidate satisfies ``available_at <= time``. Raises if
        any time precedes the earliest candidate, since no valid answer exists.
        """
        times = np.asarray(times, dtype=np.int64)
        if times.size == 0:
            return np.empty(0, dtype=np.int64)

        # Number of candidates available at each time. 'right' so a candidate
        # available exactly at t counts as available.
        eligible = np.searchsorted(self._available_sorted, times, side="right")
        if np.any(eligible == 0):
            raise ValueError(
                "no candidate is available at the requested time "
                f"(earliest availability {self._earliest}, "
                f"earliest request {int(times.min())})"
            )

        ceiling = self._cumulative[eligible - 1]
        # nextafter keeps the draw strictly below the ceiling so searchsorted
        # cannot return `eligible` itself and break the availability guarantee.
        target = rng.random(times.size) * np.nextafter(ceiling, 0.0)
        position = np.searchsorted(self._cumulative, target, side="right")
        position = np.minimum(position, eligible - 1)
        return self._order[position]


def composite_time_key(
    group: np.ndarray, moment: np.ndarray, time_origin: int
) -> np.ndarray:
    """Pack (group, time) into one sortable int64 key.

    Used to answer "which of this customer's devices existed at time t" with a
    single global ``searchsorted`` instead of a per-row slice search. Packing the
    group into the high bits and the seconds-since-origin into the low 32 makes
    the composite ordering identical to ordering by group then time.
    """
    offset = np.asarray(moment, dtype=np.int64) - time_origin
    if np.any(offset < 0) or np.any(offset >= 2**32):
        raise ValueError("time offsets must fit in 32 unsigned bits from time_origin")
    return (np.asarray(group, dtype=np.int64) << 32) | offset


class OwnedResourceSampler:
    """Pick one of an owner's resources, restricted to those existing at time t.

    Devices belong to customers, so a transaction must use a device that (a)
    belongs to the transacting customer and (b) was first seen no later than the
    transaction. Resources are sorted by (owner, first_seen) once; a composite
    key search then locates the eligible sub-range for every row in one shot.

    The owner's first resource is treated as their primary device and is chosen
    with elevated probability, because real people overwhelmingly transact from
    one habitual device -- which is precisely what makes a genuinely new device
    a meaningful fraud signal.
    """

    def __init__(
        self,
        owner: np.ndarray,
        exists_from: np.ndarray,
        owner_count: int,
        time_origin: int,
        primary_bias: float = 0.72,
    ) -> None:
        owner = np.asarray(owner, dtype=np.int64)
        exists_from = np.asarray(exists_from, dtype=np.int64)
        self._time_origin = time_origin
        self._primary_bias = primary_bias

        self._order = np.lexsort((exists_from, owner))
        self._owner_sorted = owner[self._order]
        self._keys = composite_time_key(
            self._owner_sorted, exists_from[self._order], time_origin
        )
        # Start offset of each owner's block, plus a trailing sentinel.
        self._offsets = np.searchsorted(
            self._owner_sorted, np.arange(owner_count + 1, dtype=np.int64), side="left"
        )

    def sample(
        self, rng: np.random.Generator, owners: np.ndarray, times: np.ndarray
    ) -> np.ndarray:
        """Return one resource index per row, owned by ``owners`` and existing at ``times``."""
        owners = np.asarray(owners, dtype=np.int64)
        times = np.asarray(times, dtype=np.int64)
        if owners.size == 0:
            return np.empty(0, dtype=np.int64)

        block_start = self._offsets[owners]
        eligible_end = np.searchsorted(
            self._keys, composite_time_key(owners, times, self._time_origin), side="right"
        )
        available = eligible_end - block_start
        if np.any(available < 1):
            raise ValueError(
                "an owner has no resource available at the requested time; "
                "every owner needs one resource existing from their own start time"
            )

        span = available.astype(np.float64)
        draw = rng.random(owners.size)
        offset_in_block = np.floor(draw * span).astype(np.int64)
        # Collapse to the primary (earliest) resource for most rows.
        use_primary = rng.random(owners.size) < self._primary_bias
        offset_in_block = np.where(use_primary, 0, offset_in_block)
        offset_in_block = np.minimum(offset_in_block, available - 1)

        return self._order[block_start + offset_in_block]

    def owner_resource_counts(self, owner_count: int) -> np.ndarray:
        """Number of resources per owner -- handy for validation and reporting."""
        return np.diff(self._offsets[: owner_count + 1])
