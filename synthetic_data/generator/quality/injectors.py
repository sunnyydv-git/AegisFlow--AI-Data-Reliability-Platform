"""Data-quality defect injection.

Data quality is not fraud
-------------------------
This is the distinction the whole module exists to enforce, and it is worth
being explicit because conflating the two is the most common mistake in fraud
pipelines:

* **Business fraud** -- produced by ``generator/fraud/scenarios.py``. The record
  is *valid*: real foreign keys, a well-formed timestamp, a plausible currency.
  The *behaviour* it describes is criminal. A $5,000 purchase at 03:00 from a
  new device is perfectly good data. It belongs in the warehouse, flagged for
  investigation.

* **Data-quality defects** -- produced here. The record is *broken*: a null
  customer, a negative amount, a timestamp of ``"2026-13-45"``, a merchant that
  does not exist. This says nothing about anybody's behaviour; it is a bug in
  an upstream producer. It belongs in a quarantine table, not a fraud queue.

Because they are different, they are injected at different points. Fraud
scenarios are generated with the business data and are seen by the behavioural
detector. Defects are applied *after* detection, immediately before writing, so
no fraud signal ever points at a corrupted row and the two can be measured
independently.

Every defect is counted, namespaced by dataset, and reported -- so the
downstream pipeline has an exact expected figure to reconcile its own quarantine
counts against.

Chunk invariance
----------------
Every draw here is keyed to the row's own identifier ordinal rather than taken
from a sequential RNG. A sequential draw depends on how many values were
requested before it, so moving the chunk boundaries would change which rows get
corrupted -- meaning ``chunk_size``, a pure memory knob, would silently alter
the data. Keying on the ordinal makes injection a pure function of
(seed, defect class, row): identical for one chunk or a thousand, and idempotent
on re-derivation.
"""

from __future__ import annotations

from collections import Counter

import numpy as np
import pandas as pd

from generator.config import Config
from generator.utils import random_utils as ru
from generator.utils import reference_data as ref

#: Columns nulled by the null injector, and their relative frequency.
NULLABLE_TRANSACTION_COLUMNS: tuple[tuple[str, float], ...] = (
    ("customer_id", 0.24),
    ("merchant_id", 0.24),
    ("device_id", 0.26),
    ("ip_address", 0.26),
)
NULLABLE_LOGIN_COLUMNS: tuple[tuple[str, float], ...] = (
    ("customer_id", 0.28),
    ("device_id", 0.30),
    ("ip_address", 0.42),
)

#: Foreign-key columns the orphan injector can break, with the ID prefix used
#: to build a reference that points at nothing.
ORPHAN_TARGETS: tuple[tuple[str, str, float], ...] = (
    ("customer_id", "C", 0.34),
    ("merchant_id", "M", 0.33),
    ("device_id", "D", 0.33),
)
LOGIN_ORPHAN_TARGETS: tuple[tuple[str, str, float], ...] = (
    ("customer_id", "C", 0.5),
    ("device_id", "D", 0.5),
)

INVALID_KINDS: tuple[tuple[str, float], ...] = (
    ("negative_amount", 0.28),
    ("zero_amount", 0.20),
    ("invalid_currency", 0.26),
    ("invalid_country", 0.26),
)

LATE_KINDS: tuple[tuple[str, float], ...] = (
    ("malformed_timestamp", 0.30),
    ("future_timestamp", 0.24),
    ("out_of_order", 0.46),
)

#: Timestamp strings no parser will accept.
MALFORMED_TIMESTAMPS: tuple[str, ...] = (
    "2026-13-45 00:00:00",
    "not-a-date",
    "0000-00-00 00:00:00",
    "2026-02-30 25:61:99",
    "",
    "31/02/2026",
)

#: How far a late event is back-dated, in seconds.
LATE_ARRIVAL_SECONDS = (2 * 3600, 21 * ru.SECONDS_PER_DAY)
#: How far a bad-clock event is pushed into the future, in days.
FUTURE_TIMESTAMP_DAYS = (30, 800)

#: Share of duplicates that are byte-identical re-deliveries. The remainder
#: share the identifier but differ in amount -- the harder case, which breaks
#: naive DISTINCT-based deduplication and forces the pipeline to decide which
#: copy wins.
IDENTICAL_DUPLICATE_SHARE = 0.8
#: Relative amount drift applied to a conflicting duplicate.
DUPLICATE_DRIFT = 0.4

TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"


class QualityInjector:
    """Applies configured defect rates to output chunks and counts what it did."""

    def __init__(self, config: Config, customer_count: int, merchant_count: int,
                 device_count: int) -> None:
        self.config = config
        self.settings = config.data_quality
        self.seed = config.seed
        self.counts: Counter[str] = Counter()
        # Orphan references start beyond the real key space, so a generated
        # reference is guaranteed not to resolve to a genuine entity.
        self._orphan_base = {
            "C": customer_count, "M": merchant_count, "D": device_count,
        }
        self._orphan_width = {
            "C": ru.id_width_for(customer_count),
            "M": ru.id_width_for(merchant_count),
            "D": ru.id_width_for(device_count),
        }

    @property
    def enabled(self) -> bool:
        return self.settings.enabled

    def _record(self, dataset: str, defect: str, count: int) -> None:
        """Tally a defect against the dataset it was injected into.

        Namespaced by dataset because the validator reconciles observed
        violations per table. If login nulls and transaction nulls shared one
        counter, the transaction reconciliation ceiling would be inflated by
        defects that are not even in that table, and a genuine bug could hide
        underneath it.
        """
        if count:
            self.counts[f"{dataset}.{defect}"] += count

    # ------------------------------------------------------------------
    # Ordinal-keyed draws
    # ------------------------------------------------------------------

    def _uniform(self, ordinals: np.ndarray, salt: str) -> np.ndarray:
        return ru.stable_uniform(self.seed, f"data_quality:{salt}", ordinals)

    def _select(self, ordinals: np.ndarray, rate: float, salt: str) -> np.ndarray:
        """Row positions selected for a defect class, at the configured rate."""
        if ordinals.size == 0 or rate <= 0.0:
            return np.empty(0, dtype=np.int64)
        return np.flatnonzero(self._uniform(ordinals, salt) < rate)

    def _split(
        self, ordinals: np.ndarray, rows: np.ndarray,
        kinds: tuple[tuple[str, float], ...], salt: str,
    ):
        """Partition selected rows across defect kinds by weight."""
        if rows.size == 0:
            return
        names = [name for name, _ in kinds]
        cumulative = np.cumsum(ru.normalize([weight for _, weight in kinds]))
        draw = self._uniform(ordinals[rows], f"{salt}:kind")
        assignment = np.minimum(
            np.searchsorted(cumulative, draw, side="right"), len(names) - 1
        )
        for index, name in enumerate(names):
            selected = rows[assignment == index]
            if selected.size:
                yield name, selected

    def _pick(self, ordinals: np.ndarray, rows: np.ndarray, options, salt: str) -> np.ndarray:
        """Choose one of ``options`` per row, keyed to that row's ordinal."""
        draw = self._uniform(ordinals[rows], salt)
        index = np.minimum((draw * len(options)).astype(np.int64), len(options) - 1)
        return np.asarray(options, dtype=object)[index]

    def _integers(
        self, ordinals: np.ndarray, rows: np.ndarray, low: int, high: int, salt: str
    ) -> np.ndarray:
        draw = self._uniform(ordinals[rows], salt)
        return low + (draw * (high - low)).astype(np.int64)

    def _orphan_ids(self, prefix: str, ordinals: np.ndarray, rows: np.ndarray) -> np.ndarray:
        """Build references beyond the real key space, one per row ordinal.

        Derived from the ordinal rather than a running counter so the same row
        always gets the same dangling reference regardless of chunking.
        """
        numbers = self._orphan_base[prefix] + ordinals[rows].astype(np.int64) + 1
        return ru.make_ids(prefix, 0, self._orphan_width[prefix]) if rows.size == 0 else (
            np.char.add(
                prefix,
                np.char.zfill(numbers.astype("U"), self._orphan_width[prefix]),
            )
        )

    @staticmethod
    def _ordinals(frame: pd.DataFrame, id_column: str,
                  ordinals: np.ndarray | None) -> np.ndarray:
        if ordinals is not None:
            return np.asarray(ordinals, dtype=np.int64)
        return ru.ordinals_from_ids(frame[id_column].to_numpy())

    # ------------------------------------------------------------------

    def inject_transactions(
        self, frame: pd.DataFrame, ordinals: np.ndarray | None = None
    ) -> pd.DataFrame:
        """Apply every configured defect class to a transaction chunk."""
        if not self.enabled or len(frame) == 0:
            return frame

        dataset = "transactions"
        row_ordinals = self._ordinals(frame, "transaction_id", ordinals)
        frame = frame.copy()
        frame = self._inject_nulls(frame, dataset, row_ordinals, NULLABLE_TRANSACTION_COLUMNS)
        frame = self._inject_orphans(frame, dataset, row_ordinals, ORPHAN_TARGETS)
        frame = self._inject_invalid(frame, dataset, row_ordinals)
        frame = self._inject_timestamps(
            frame, dataset, row_ordinals, "transaction_timestamp"
        )
        return self._inject_duplicates(frame, dataset, row_ordinals, "transaction_id")

    def inject_logins(
        self, frame: pd.DataFrame, ordinals: np.ndarray | None = None
    ) -> pd.DataFrame:
        """Apply the defect classes that make sense for login events.

        Logins carry no amount or currency, so the invalid-value injector is
        limited to the country column here.
        """
        if not self.enabled or len(frame) == 0:
            return frame

        dataset = "login_events"
        row_ordinals = self._ordinals(frame, "event_id", ordinals)
        frame = frame.copy()
        frame = self._inject_nulls(frame, dataset, row_ordinals, NULLABLE_LOGIN_COLUMNS)
        frame = self._inject_orphans(frame, dataset, row_ordinals, LOGIN_ORPHAN_TARGETS)
        frame = self._inject_login_invalid(frame, dataset, row_ordinals)
        frame = self._inject_timestamps(frame, dataset, row_ordinals, "event_timestamp")
        return self._inject_duplicates(frame, dataset, row_ordinals, "event_id")

    # ------------------------------------------------------------------

    def _inject_nulls(
        self, frame: pd.DataFrame, dataset: str, ordinals: np.ndarray,
        columns: tuple[tuple[str, float], ...],
    ) -> pd.DataFrame:
        rows = self._select(ordinals, self.settings.null_rate, "null")
        for column, selected in self._split(ordinals, rows, columns, "null"):
            if column not in frame.columns:
                continue
            frame.iloc[selected, frame.columns.get_loc(column)] = None
            self._record(dataset, f"null_{column}", selected.size)
        return frame

    def _inject_orphans(
        self, frame: pd.DataFrame, dataset: str, ordinals: np.ndarray,
        targets: tuple[tuple[str, str, float], ...],
    ) -> pd.DataFrame:
        rows = self._select(ordinals, self.settings.orphan_rate, "orphan")
        kinds = tuple((column, weight) for column, _, weight in targets)
        prefixes = {column: prefix for column, prefix, _ in targets}
        for column, selected in self._split(ordinals, rows, kinds, "orphan"):
            frame.iloc[selected, frame.columns.get_loc(column)] = self._orphan_ids(
                prefixes[column], ordinals, selected
            )
            self._record(dataset, f"orphan_{column}", selected.size)
        return frame

    def _inject_invalid(
        self, frame: pd.DataFrame, dataset: str, ordinals: np.ndarray
    ) -> pd.DataFrame:
        rows = self._select(ordinals, self.settings.invalid_rate, "invalid")
        amount_column = frame.columns.get_loc("amount")
        for kind, selected in self._split(ordinals, rows, INVALID_KINDS, "invalid"):
            if kind == "negative_amount":
                frame.iloc[selected, amount_column] = -np.abs(
                    frame["amount"].to_numpy()[selected]
                )
            elif kind == "zero_amount":
                frame.iloc[selected, amount_column] = 0.0
            elif kind == "invalid_currency":
                frame.iloc[selected, frame.columns.get_loc("currency")] = self._pick(
                    ordinals, selected, ref.BOGUS_CURRENCIES, "bogus_currency"
                )
            elif kind == "invalid_country":
                frame.iloc[selected, frame.columns.get_loc("country")] = self._pick(
                    ordinals, selected, ref.BOGUS_COUNTRIES, "bogus_country"
                )
            self._record(dataset, kind, selected.size)
        return frame

    def _inject_login_invalid(
        self, frame: pd.DataFrame, dataset: str, ordinals: np.ndarray
    ) -> pd.DataFrame:
        rows = self._select(ordinals, self.settings.invalid_rate, "invalid")
        if rows.size:
            frame.iloc[rows, frame.columns.get_loc("country")] = self._pick(
                ordinals, rows, ref.BOGUS_COUNTRIES, "bogus_country"
            )
            self._record(dataset, "invalid_country", rows.size)
        return frame

    def _inject_timestamps(
        self, frame: pd.DataFrame, dataset: str, ordinals: np.ndarray, column: str
    ) -> pd.DataFrame:
        """Corrupt or re-date timestamps.

        ``out_of_order`` back-dates an event without changing anything else,
        which is what a genuine late arrival looks like: the record is entirely
        valid, it simply turned up after the window it belongs to had already
        been processed. Because partitioning is derived from this column, those
        rows land in an earlier partition -- exercising exactly the late-data
        handling the downstream pipeline will need.
        """
        rows = self._select(ordinals, self.settings.late_event_rate, "late")
        if rows.size == 0:
            return frame

        position = frame.columns.get_loc(column)
        values = frame[column].to_numpy(dtype=object, copy=True)
        parsed = pd.to_datetime(frame[column], errors="coerce", format="mixed")

        for kind, selected in self._split(ordinals, rows, LATE_KINDS, "late"):
            if kind == "malformed_timestamp":
                values[selected] = self._pick(
                    ordinals, selected, MALFORMED_TIMESTAMPS, "malformed"
                )
            elif kind == "future_timestamp":
                days = self._integers(
                    ordinals, selected, *FUTURE_TIMESTAMP_DAYS, "future_days"
                )
                shifted = parsed.iloc[selected] + pd.to_timedelta(days, unit="D")
                values[selected] = shifted.dt.strftime(TIMESTAMP_FORMAT).to_numpy()
            elif kind == "out_of_order":
                seconds = self._integers(
                    ordinals, selected, *LATE_ARRIVAL_SECONDS, "late_seconds"
                )
                shifted = parsed.iloc[selected] - pd.to_timedelta(seconds, unit="s")
                values[selected] = shifted.dt.strftime(TIMESTAMP_FORMAT).to_numpy()
            self._record(dataset, kind, selected.size)

        frame.isetitem(position, values)
        return frame

    def _inject_duplicates(
        self, frame: pd.DataFrame, dataset: str, ordinals: np.ndarray, id_column: str
    ) -> pd.DataFrame:
        """Re-emit some rows, modelling at-least-once delivery."""
        rows = self._select(ordinals, self.settings.duplicate_rate, "duplicate")
        if rows.size == 0:
            return frame

        copies = frame.iloc[rows].copy()
        drift = self._uniform(ordinals[rows], "duplicate_kind") >= IDENTICAL_DUPLICATE_SHARE

        if "amount" in copies.columns and drift.any():
            factor = 1.0 + (
                self._uniform(ordinals[rows], "duplicate_drift") * 2.0 - 1.0
            ) * DUPLICATE_DRIFT
            amounts = copies["amount"].to_numpy(dtype=float, copy=True)
            amounts[drift] = np.round(amounts[drift] * factor[drift], 2)
            copies["amount"] = amounts
            self._record(dataset, "duplicate_conflicting", int(drift.sum()))
            self._record(dataset, "duplicate_identical", int((~drift).sum()))
        else:
            self._record(dataset, "duplicate_identical", len(copies))

        self._record(dataset, f"duplicate_{id_column}", len(copies))
        # Appended at the end of the chunk rather than beside the original: a
        # re-delivery arrives later than the first copy, and the pipeline should
        # not be able to rely on duplicates being adjacent.
        return pd.concat([frame, copies], ignore_index=True)

    # ------------------------------------------------------------------

    def summary(self) -> dict[str, int]:
        """Injected defect counts, for the run report and pipeline reconciliation."""
        return dict(sorted(self.counts.items()))

    @property
    def total_defects(self) -> int:
        """Rows carrying a defect, excluding the duplicate composition breakdown."""
        return sum(
            count for key, count in self.counts.items()
            if not key.endswith(("duplicate_identical", "duplicate_conflicting"))
        )
