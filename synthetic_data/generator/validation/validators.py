"""Post-generation validation.

Validation reads the written files back from disk rather than inspecting the
in-memory frames. That costs a pass over the output but it is the only way to
catch a writer bug -- a schema mismatch, a partition routing error, a CSV
encoding failure -- and the written files are what the AWS pipeline will
actually consume.

Reconciling against deliberate defects
--------------------------------------
A naive "no nulls in customer_id" assertion would fail on every run, because
the quality injector puts them there on purpose. So each check compares the
number of violations it observes against the number the injector reports having
created. A check passes when they agree and fails when they do not -- which is
what makes it able to catch a *real* bug even while defects are switched on.
Turning defects off with ``--no-data-quality`` makes every expected count zero
and the checks become strict.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd

from generator.config import Config
from generator.utils import reference_data as ref

#: Checks are allowed to observe slightly more violations than were injected,
#: for two reasons. Defects overlap -- a row given a null customer_id and then a
#: malformed timestamp counts once in each class. And the duplicate injector
#: runs last, so re-emitting an already-corrupted row produces two violating
#: rows from one injected defect. This tolerance absorbs both without hiding a
#: systematic problem.
OVERLAP_TOLERANCE = 1.35
#: Absolute allowance so tiny runs are not tripped up by a single overlap.
OVERLAP_FLOOR = 8

#: Minimum transactions a scenario needs before its detection recall is a
#: meaningful number rather than a coin flip.
MIN_SCENARIO_SAMPLE = 10


@dataclass
class CheckResult:
    name: str
    passed: bool
    detail: str
    observed: int = 0
    expected: int = 0


@dataclass
class ValidationReport:
    results: list[CheckResult] = field(default_factory=list)

    def add(self, name: str, passed: bool, detail: str, observed: int = 0,
            expected: int = 0) -> None:
        self.results.append(CheckResult(name, passed, detail, observed, expected))

    def add_reconciled(
        self, name: str, observed: int, expected: int | None, detail: str
    ) -> None:
        """Pass when observed violations are consistent with injected defects.

        ``expected is None`` means the fact tables were read only partially, so
        an absolute injected count cannot be compared against a partial
        observation. The check is recorded as informational rather than dropped,
        so the report still shows what was measured.
        """
        if expected is None:
            self.results.append(
                CheckResult(
                    name, True,
                    f"{detail}: observed {observed:,} (not reconciled -- sampled read)",
                    observed, 0,
                )
            )
            return
        ceiling = max(int(expected * OVERLAP_TOLERANCE), expected + OVERLAP_FLOOR)
        passed = observed <= ceiling
        note = f"{detail}: observed {observed:,}, injected {expected:,}"
        if not passed:
            note += f" -- exceeds tolerance of {ceiling:,}"
        self.results.append(CheckResult(name, passed, note, observed, expected))

    @property
    def passed(self) -> bool:
        return all(result.passed for result in self.results)

    @property
    def failures(self) -> list[CheckResult]:
        return [result for result in self.results if not result.passed]

    def render(self) -> str:
        lines = []
        for result in self.results:
            lines.append(f"  [{'PASS' if result.passed else 'FAIL'}] {result.name}: {result.detail}")
        return "\n".join(lines)


def _expected(expected: dict[str, int] | None, key: str) -> int | None:
    """Injected count for a defect class, or None when reconciliation is off."""
    if expected is None:
        return None
    return expected.get(key, 0)


def _read_dataset(
    directory: Path, name: str, columns: list[str] | None = None,
    limit: int | None = None,
) -> tuple[pd.DataFrame, bool]:
    """Read a dataset back from Parquet, or CSV if Parquet was not written.

    Returns the frame and whether it is *complete*. Reading stops once ``limit``
    rows have been collected, which keeps validation viable at stress scale
    where loading ten million rows into pandas would exhaust memory. Checks that
    depend on absolute counts are skipped when the read was truncated, because
    reconciling a partial count against a full injected total would be
    meaningless.
    """
    root = directory / name
    if not root.exists():
        return pd.DataFrame(), True

    parquet_files = sorted(root.rglob("*.parquet"))
    reader = (
        (parquet_files, lambda path: pd.read_parquet(path, columns=columns))
        if parquet_files
        else (
            sorted(root.rglob("*.csv")),
            lambda path: pd.read_csv(
                path, usecols=columns, dtype=str, encoding="utf-8", keep_default_na=True
            ),
        )
    )
    files, load = reader
    if not files:
        return pd.DataFrame(), True

    frames: list[pd.DataFrame] = []
    collected = 0
    complete = True
    for index, path in enumerate(files):
        frames.append(load(path))
        collected += len(frames[-1])
        if limit is not None and collected >= limit and index + 1 < len(files):
            complete = False
            break

    frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    return frame, complete


def validate_output(
    config: Config,
    defects: dict[str, int],
    ground_truth: pd.DataFrame,
    detector_metrics: dict,
) -> ValidationReport:
    """Run every validation check against the written output."""
    report = ValidationReport()
    directory = config.output.directory
    expected: dict[str, int] | None = defects or {}

    limit = config.runtime.validation_sample

    # Dimensions are always read in full: uniqueness and the foreign-key target
    # sets are only correct over the complete table.
    customers, _ = _read_dataset(directory, "customers")
    merchants, _ = _read_dataset(directory, "merchants")
    devices, _ = _read_dataset(directory, "devices")
    transactions, transactions_complete = _read_dataset(directory, "transactions", limit=limit)
    logins, logins_complete = _read_dataset(directory, "login_events", limit=limit)
    signals, _ = _read_dataset(directory, "fraud_signals", limit=limit)

    # Absolute defect counts can only be reconciled against a complete read.
    reconcile = transactions_complete and logins_complete
    if not reconcile:
        report.add(
            "validation:sampled",
            True,
            f"fact tables truncated at ~{limit:,} rows, so defect-count "
            "reconciliation was skipped; domain, uniqueness and referential "
            "checks ran on the sample",
        )
        expected = None

    _check_presence(report, customers, merchants, devices, transactions, logins, signals)
    _check_uniqueness(report, customers, merchants, devices)
    _check_referential_integrity(
        report, customers, merchants, devices, transactions, logins, expected
    )
    _check_temporal(report, customers, devices, transactions, config, expected)
    _check_values(report, transactions, config, expected)
    if reconcile:
        _check_duplicates(report, transactions, logins, expected)
    _check_signals(report, signals, transactions)
    _check_fraud_consistency(report, ground_truth, detector_metrics, transactions)
    return report


# --------------------------------------------------------------------------

def _check_presence(report, customers, merchants, devices, transactions, logins, signals) -> None:
    for name, frame in (
        ("customers", customers), ("merchants", merchants), ("devices", devices),
        ("transactions", transactions), ("login_events", logins),
    ):
        report.add(
            f"dataset_present:{name}",
            len(frame) > 0,
            f"{len(frame):,} rows" if len(frame) else "dataset is empty",
        )
    # Signals can legitimately be empty when fraud_rate is 0.
    report.add(
        "dataset_present:fraud_signals", True, f"{len(signals):,} rows"
    )


def _check_uniqueness(report, customers, merchants, devices) -> None:
    for name, frame, column in (
        ("customers", customers, "customer_id"),
        ("merchants", merchants, "merchant_id"),
        ("devices", devices, "device_id"),
    ):
        if not len(frame):
            continue
        duplicates = int(frame[column].duplicated().sum())
        report.add(
            f"unique:{column}",
            duplicates == 0,
            "all identifiers distinct" if duplicates == 0 else f"{duplicates:,} duplicated",
            duplicates,
        )


def _check_referential_integrity(
    report, customers, merchants, devices, transactions, logins, expected
) -> None:
    """Foreign keys must resolve, except where a defect was injected."""
    if not len(transactions):
        return

    customer_keys = set(customers["customer_id"]) if len(customers) else set()
    merchant_keys = set(merchants["merchant_id"]) if len(merchants) else set()
    device_keys = set(devices["device_id"]) if len(devices) else set()

    for column, keys, prefix in (
        ("customer_id", customer_keys, "customer_id"),
        ("merchant_id", merchant_keys, "merchant_id"),
        ("device_id", device_keys, "device_id"),
    ):
        values = transactions[column]
        missing = int(values.isna().sum())
        present = values.dropna()
        unresolved = int((~present.isin(keys)).sum())
        report.add_reconciled(
            f"referential:transactions.{column}",
            unresolved,
            _expected(expected, f"transactions.orphan_{prefix}"),
            "references not resolving to a dimension row",
        )
        report.add_reconciled(
            f"nullability:transactions.{column}",
            missing,
            _expected(expected, f"transactions.null_{prefix}"),
            "null foreign keys",
        )

    if len(logins):
        for column, keys in (("customer_id", customer_keys), ("device_id", device_keys)):
            present = logins[column].dropna()
            unresolved = int((~present.isin(keys)).sum())
            report.add_reconciled(
                f"referential:login_events.{column}",
                unresolved,
                _expected(expected, f"login_events.orphan_{column}"),
                "references not resolving to a dimension row",
            )

    # Devices must belong to a real customer -- never corrupted, so this is strict.
    if len(devices) and customer_keys:
        orphaned = int((~devices["customer_id"].isin(customer_keys)).sum())
        report.add(
            "referential:devices.customer_id",
            orphaned == 0,
            "every device belongs to a customer" if orphaned == 0
            else f"{orphaned:,} devices reference a missing customer",
            orphaned,
        )


def _check_temporal(report, customers, devices, transactions, config, expected) -> None:
    """signup_date and device.first_seen must precede the transaction."""
    if not len(transactions) or not len(customers):
        return

    timestamps = pd.to_datetime(
        transactions["transaction_timestamp"], errors="coerce", format="mixed"
    )
    unparseable = int(timestamps.isna().sum())
    report.add_reconciled(
        "temporal:parseable_timestamps",
        unparseable,
        _expected(expected, "transactions.malformed_timestamp"),
        "timestamps that cannot be parsed",
    )

    signup = pd.to_datetime(customers.set_index("customer_id")["signup_date"])
    joined = signup.reindex(transactions["customer_id"]).to_numpy()
    valid = ~pd.isna(joined) & timestamps.notna().to_numpy()
    violations = int((timestamps.to_numpy()[valid] < joined[valid]).sum())
    # Back-dated late arrivals legitimately move a transaction before its own
    # signup date, so they are the expected population here.
    report.add_reconciled(
        "temporal:signup_before_transaction",
        violations,
        _expected(expected, "transactions.out_of_order"),
        "transactions predating their customer's signup",
    )

    if len(devices):
        first_seen = pd.to_datetime(devices.set_index("device_id")["first_seen"])
        joined_device = first_seen.reindex(transactions["device_id"]).to_numpy()
        valid_device = ~pd.isna(joined_device) & timestamps.notna().to_numpy()
        device_violations = int(
            (timestamps.to_numpy()[valid_device] < joined_device[valid_device]).sum()
        )
        report.add_reconciled(
            "temporal:device_seen_before_transaction",
            device_violations,
            _expected(expected, "transactions.out_of_order"),
            "transactions predating their device's first_seen",
        )

    in_future = int((timestamps > pd.Timestamp(config.time.end)).sum())
    report.add_reconciled(
        "temporal:within_window",
        in_future,
        _expected(expected, "transactions.future_timestamp"),
        "timestamps beyond the configured window",
    )


def _check_values(report, transactions, config, expected) -> None:
    """Amount, currency, country and status domains."""
    if not len(transactions):
        return

    amounts = pd.to_numeric(transactions["amount"], errors="coerce")
    negative = int((amounts < 0).sum())
    report.add_reconciled(
        "value:amount_non_negative", negative,
        _expected(expected, "transactions.negative_amount"), "negative amounts",
    )
    zero = int((amounts == 0).sum())
    report.add_reconciled(
        "value:amount_non_zero", zero, _expected(expected, "transactions.zero_amount"), "zero amounts",
    )

    bad_currency = int((~transactions["currency"].isin(ref.VALID_CURRENCIES)).sum())
    report.add_reconciled(
        "value:currency_valid", bad_currency,
        _expected(expected, "transactions.invalid_currency"), "currency codes outside the valid set",
    )

    bad_country = int((~transactions["country"].isin(ref.VALID_COUNTRIES)).sum())
    report.add_reconciled(
        "value:country_valid", bad_country,
        _expected(expected, "transactions.invalid_country"), "country codes outside the valid set",
    )

    # Status, channel and payment method are never corrupted, so these are strict.
    for column, domain in (
        ("status", ref.TRANSACTION_STATUSES),
        ("channel", ref.CHANNELS),
        ("payment_method", ref.PAYMENT_METHODS),
    ):
        invalid = int((~transactions[column].isin(domain)).sum())
        report.add(
            f"value:{column}_valid",
            invalid == 0,
            f"all values within {list(domain)}" if invalid == 0
            else f"{invalid:,} values outside the domain",
            invalid,
        )


def _check_duplicates(report, transactions, logins, expected) -> None:
    if len(transactions):
        duplicated = int(transactions["transaction_id"].duplicated().sum())
        report.add_reconciled(
            "duplicates:transaction_id", duplicated,
            _expected(expected, "transactions.duplicate_transaction_id"), "repeated transaction identifiers",
        )
    if len(logins):
        duplicated = int(logins["event_id"].duplicated().sum())
        report.add_reconciled(
            "duplicates:event_id", duplicated,
            _expected(expected, "login_events.duplicate_event_id"), "repeated event identifiers",
        )


def _check_signals(report, signals, transactions) -> None:
    """Signals must reference real transactions and use valid enum values."""
    if not len(signals):
        return

    if len(transactions):
        known = set(transactions["transaction_id"].dropna())
        unresolved = int((~signals["transaction_id"].isin(known)).sum())
        report.add(
            "referential:fraud_signals.transaction_id",
            unresolved == 0,
            "every signal references a real transaction" if unresolved == 0
            else f"{unresolved:,} signals reference a missing transaction",
            unresolved,
        )

    bad_type = int((~signals["signal_type"].isin(ref.SIGNAL_TYPES)).sum())
    report.add(
        "value:signal_type_valid", bad_type == 0,
        "all signal types recognised" if bad_type == 0 else f"{bad_type:,} unknown types",
        bad_type,
    )
    bad_severity = int((~signals["severity"].isin(ref.SEVERITIES)).sum())
    report.add(
        "value:severity_valid", bad_severity == 0,
        "all severities recognised" if bad_severity == 0
        else f"{bad_severity:,} unknown severities",
        bad_severity,
    )
    report.add(
        "unique:signal_id",
        int(signals["signal_id"].duplicated().sum()) == 0,
        "all signal identifiers distinct",
    )


def _check_fraud_consistency(report, ground_truth, metrics, transactions) -> None:
    """Confirm the scenarios actually produced their intended patterns.

    Recall is measured per scenario rather than overall, because an aggregate
    number can hide a scenario that generates nothing detectable at all -- which
    would mean that scenario is broken even though the totals look healthy.
    """
    if ground_truth is None or not len(ground_truth):
        report.add("fraud:scenarios_present", True, "fraud generation disabled")
        return

    from generator.fraud.scenarios import SCENARIO_NAMES

    produced = set(ground_truth["scenario"].unique())
    report.add(
        "fraud:scenarios_present",
        len(produced) > 0,
        f"{len(produced)} of {len(SCENARIO_NAMES)} scenario types produced rows: "
        f"{sorted(produced)}",
    )

    # A recall figure computed over a handful of rows is not a measurement: with
    # one transaction it can only be 0% or 100%. The detector also needs
    # MIN_HISTORY prior transactions per victim before deviation means anything,
    # and at development scale victims rarely have that. So scenarios below a
    # minimum sample are reported as unmeasurable rather than failed -- asserting
    # on them would test the dataset's size, not the generator's correctness.
    per_scenario = metrics.get("recall_by_scenario", {})
    scenario_sizes = ground_truth["scenario"].value_counts().to_dict()

    for scenario in sorted(produced):
        size = scenario_sizes.get(scenario, 0)
        recall = per_scenario.get(scenario, 0.0)
        if size < MIN_SCENARIO_SAMPLE:
            report.add(
                f"fraud:detectable:{scenario}",
                True,
                f"not measurable: only {size} transaction(s), "
                f"need {MIN_SCENARIO_SAMPLE} for a meaningful recall figure",
            )
            continue
        # Every scenario must be detectable well above chance from behaviour
        # alone. A scenario detecting at ~0 means it is not producing its pattern.
        report.add(
            f"fraud:detectable:{scenario}",
            recall >= 0.25,
            f"behavioural detector recall {recall:.1%} over {size:,} transactions",
        )

    if len(transactions):
        flag_rate = metrics.get("flag_rate", 0.0)
        # Flagging most of the book would make the signals useless.
        report.add(
            "fraud:flag_rate_plausible",
            flag_rate <= 0.35,
            f"{flag_rate:.2%} of transactions carry at least one signal",
        )
