"""PySpark standardization, validation, quarantine, and metrics for Silver."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from functools import reduce
from operator import or_
from typing import Mapping

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

from processing.silver import contracts as c

_METADATA_FIELDS = ["source_dataset", "source_uri", "source_row_id", "batch_id", "ingested_at"]


@dataclass(frozen=True)
class QualityResult:
    """Accepted Silver rows, rejected raw rows, and lazy quality statistics."""

    dataset: str
    silver: DataFrame
    quarantine: DataFrame
    _labeled: DataFrame
    _rule_codes: tuple[str, ...]

    def metrics(self) -> dict[str, object]:
        """Compute one batch-level summary action from the labeled source rows."""
        reasons = F.col("_rejection_reasons")
        expressions = [
            F.count(F.lit(1)).alias("input_rows"),
            F.sum(F.when(F.size(reasons) == 0, 1).otherwise(0)).alias("accepted_rows"),
            F.sum(F.when(F.size(reasons) > 0, 1).otherwise(0)).alias("quarantined_rows"),
        ]
        for code in self._rule_codes:
            expressions.append(
                F.sum(F.when(F.array_contains(reasons, code), 1).otherwise(0)).alias(code)
            )
        values = self._labeled.agg(*expressions).first().asDict()
        rule_counts = {code: int(values.pop(code) or 0) for code in self._rule_codes}
        return {
            "dataset": self.dataset,
            "input_rows": int(values["input_rows"] or 0),
            "accepted_rows": int(values["accepted_rows"] or 0),
            "quarantined_rows": int(values["quarantined_rows"] or 0),
            "rule_counts": rule_counts,
        }


def transform_batch(
    datasets: Mapping[str, DataFrame],
    batch_id: str,
    *,
    ingested_at: datetime | None = None,
    source_uris: Mapping[str, str] | None = None,
    event_start: str | None = None,
    event_end: str | None = None,
) -> dict[str, QualityResult]:
    """Transform all six generator datasets, preserving rejected source rows.

    `event_start` is inclusive and `event_end` exclusive. When omitted, only
    parseability and value/range rules independent of a configured time window
    are applied. Fact timestamps without offsets are interpreted as UTC; this
    is the documented synthetic-generator convention.
    """
    missing = set(c.SOURCE_FIELDS) - set(datasets)
    extra = set(datasets) - set(c.SOURCE_FIELDS)
    if extra:
        raise ValueError(f"batch has unsupported datasets: {sorted(extra)}")
    if not datasets:
        raise ValueError("at least one dataset DataFrame is required to create typed empty inputs")
    if not batch_id or batch_id.strip() != batch_id:
        raise ValueError("batch_id must be non-empty and have no surrounding whitespace")
    try:
        start_date = date.fromisoformat(event_start) if event_start is not None else None
        end_date = date.fromisoformat(event_end) if event_end is not None else None
    except ValueError as exc:
        raise ValueError("event window bounds must use ISO dates (YYYY-MM-DD)") from exc
    if start_date is not None and end_date is not None and end_date <= start_date:
        raise ValueError("event_end must be later than event_start")
    first = next(iter(datasets.values()))
    spark = first.sparkSession
    datasets = {
        **datasets,
        **{
            name: spark.createDataFrame([], c.SOURCE_SPARK_SCHEMAS[name])
            for name in missing
        },
    }
    # Naive timestamps emitted by the generator are UTC by contract.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    timestamp = ingested_at or datetime.now(timezone.utc)
    if timestamp.tzinfo is None:
        raise ValueError("ingested_at must be timezone-aware")
    timestamp = timestamp.astimezone(timezone.utc).replace(tzinfo=None)
    uris = source_uris or {}

    customers = _customers(datasets["customers"], batch_id, timestamp, uris.get("customers"))
    merchants = _merchants(datasets["merchants"], batch_id, timestamp, uris.get("merchants"))
    devices = _devices(
        datasets["devices"], batch_id, timestamp, uris.get("devices"), customers.silver
    )
    transactions = _transactions(
        datasets["transactions"], batch_id, timestamp, uris.get("transactions"),
        customers.silver, merchants.silver, devices.silver, event_start, event_end,
    )
    logins = _login_events(
        datasets["login_events"], batch_id, timestamp, uris.get("login_events"),
        customers.silver, devices.silver, event_start, event_end,
    )
    signals = _fraud_signals(
        datasets["fraud_signals"], batch_id, timestamp, uris.get("fraud_signals"),
        transactions.silver,
    )
    return {
        "customers": customers,
        "merchants": merchants,
        "devices": devices,
        "transactions": transactions,
        "login_events": logins,
        "fraud_signals": signals,
    }


def _validate_schema(dataset: str, frame: DataFrame) -> None:
    expected = set(c.SOURCE_FIELDS[dataset])
    actual = set(frame.columns)
    missing, extra = expected - actual, actual - expected
    reserved = actual & c.RESERVED_COLUMNS
    if missing or extra or reserved:
        raise ValueError(
            f"{dataset} source schema mismatch; missing={sorted(missing)}, "
            f"extra={sorted(extra)}, reserved={sorted(reserved)}"
        )


def _lineage(
    dataset: str, frame: DataFrame, batch_id: str, ingested_at: datetime,
    source_uri: str | None,
) -> DataFrame:
    _validate_schema(dataset, frame)
    fields = c.SOURCE_FIELDS[dataset]
    payload = F.to_json(
        F.struct(*[F.col(name).alias(name) for name in fields]),
        options={"ignoreNullFields": "false"},
    )
    frame = frame.withColumn("_source_payload", payload)
    frame = frame.withColumn("_source_hash", F.sha2(F.col("_source_payload"), 256))
    if source_uri is None:
        file_name = F.input_file_name()
        frame = frame.withColumn(
            "source_uri",
            F.when(F.length(file_name) > 0, file_name).otherwise(F.lit(f"memory://{dataset}")),
        )
    else:
        frame = frame.withColumn("source_uri", F.lit(source_uri))
    duplicate_payload = Window.partitionBy("source_uri", "_source_hash").orderBy(
        F.col("_source_payload").asc()
    )
    frame = frame.withColumn("_identical_rank", F.row_number().over(duplicate_payload))
    stable_locator = F.concat_ws(
        "\u001f",
        F.col("source_uri"),
        F.col("_source_hash"),
        F.col("_identical_rank").cast("string"),
    )
    return (
        frame.withColumn("source_dataset", F.lit(dataset))
        .withColumn("source_row_id", F.sha2(stable_locator, 256))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("ingested_at", F.lit(ingested_at).cast(TimestampType()))
    )


def _missing(name: str) -> Column:
    value = F.col(name).cast("string")
    return F.col(name).isNull() | (F.length(F.trim(value)) == 0)


def _add_rule(frame: DataFrame, code: str, condition: Column) -> DataFrame:
    """Store one Boolean rule result; assemble the reasons array once at the end."""
    return frame.withColumn(f"_rule_{code}", F.coalesce(condition, F.lit(False)))


def _add_domain(frame: DataFrame, field: str, allowed: frozenset[str], code: str) -> DataFrame:
    value = F.col(field).cast("string")
    return _add_rule(frame, code, _missing(field) | ~value.isin(*sorted(allowed)))


def _deduplicate(frame: DataFrame, key: str, event_field: str | None = None) -> DataFrame:
    # Null keys are unique for this ranking step; required-field rules quarantine them separately.
    partition_key = F.when(
        _missing(key), F.concat(F.lit("null:"), F.col("source_row_id"))
    ).otherwise(F.concat(F.lit("key:"), F.col(key).cast("string")))
    ordering = []
    if event_field:
        event_time = F.col("_normalized_event_timestamp")
        ordering.extend([event_time.isNull().asc(), event_time.asc_nulls_last()])
    ordering.extend([F.col("source_uri").asc(), F.col("source_row_id").asc()])
    window = Window.partitionBy(partition_key).orderBy(*ordering)
    full_window = window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    frame = frame.withColumn("_duplicate_rank", F.row_number().over(window))
    frame = frame.withColumn(
        "_duplicate_winner", F.first("source_row_id", ignorenulls=True).over(full_window)
    )
    frame = _add_rule(frame, "DUPLICATE_KEY", F.col("_duplicate_rank") > 1)
    return frame.withColumn(
        "_duplicate_winner_row_id",
        F.when(F.col("_duplicate_rank") > 1, F.col("_duplicate_winner")),
    ).drop("_duplicate_rank", "_duplicate_winner")


def _reference_rule(
    frame: DataFrame,
    source_field: str,
    reference: DataFrame,
    ref_field: str,
    code: str,
) -> DataFrame:
    lookup = F.broadcast(reference.select(F.col(ref_field).alias("_resolved_reference")))
    joined = frame.join(lookup, F.col(source_field) == F.col("_resolved_reference"), "left")
    condition = (~_missing(source_field)) & F.col("_resolved_reference").isNull()
    return _add_rule(joined, code, condition).drop("_resolved_reference")


def _temporal_rule(
    frame: DataFrame,
    source_field: str,
    reference: DataFrame,
    ref_field: str,
    time_field: str,
    code: str,
) -> DataFrame:
    lookup = F.broadcast(reference.select(
        F.col(ref_field).alias("_temporal_reference_id"),
        F.col(time_field).alias("_reference_time"),
    ))
    joined = frame.join(lookup, F.col(source_field) == F.col("_temporal_reference_id"), "left")
    event_time = F.col("_normalized_event_timestamp")
    reference_time = F.col("_reference_time")
    condition = event_time.isNotNull() & reference_time.isNotNull() & (event_time < reference_time)
    return _add_rule(joined, code, condition).drop("_temporal_reference_id", "_reference_time")


def _parse_timestamp(frame: DataFrame, field: str, target: str) -> DataFrame:
    parsed = F.try_to_timestamp(F.col(field).cast("string"), F.lit("yyyy-MM-dd HH:mm:ss"))
    return frame.withColumn(target, F.to_utc_timestamp(parsed, "UTC"))


def _parse_date(frame: DataFrame, field: str, target: str) -> DataFrame:
    parsed = F.try_to_timestamp(F.col(field).cast("string"), F.lit("yyyy-MM-dd"))
    return frame.withColumn(target, F.to_date(parsed))


def _window_rules(
    frame: DataFrame,
    start: str | None,
    end: str | None,
    code_prefix: str,
) -> DataFrame:
    if start is not None:
        lower = F.to_utc_timestamp(F.try_to_timestamp(F.lit(start), F.lit("yyyy-MM-dd")), "UTC")
        frame = _add_rule(
            frame,
            f"{code_prefix}_BEFORE_WINDOW",
            F.col("_normalized_event_timestamp").isNotNull()
            & (F.col("_normalized_event_timestamp") < lower),
        )
    if end is not None:
        upper = F.to_utc_timestamp(F.try_to_timestamp(F.lit(end), F.lit("yyyy-MM-dd")), "UTC")
        frame = _add_rule(
            frame,
            f"{code_prefix}_AT_OR_AFTER_WINDOW_END",
            F.col("_normalized_event_timestamp").isNotNull()
            & (F.col("_normalized_event_timestamp") >= upper),
        )
    return frame


def _finish(
    dataset: str,
    frame: DataFrame,
    rules: list[str],
    replacements: Mapping[str, Column] | None = None,
) -> QualityResult:
    replacements = replacements or {}
    reason_items = []
    for code in dict.fromkeys(rules):
        rule_column = f"_rule_{code}"
        condition = (
            F.coalesce(F.col(rule_column), F.lit(False))
            if rule_column in frame.columns
            else F.lit(False)
        )
        reason_items.append(F.when(condition, F.lit(code)))
    frame = frame.withColumn(
        "_rejection_reasons",
        F.filter(F.array(*reason_items), lambda reason: reason.isNotNull()),
    )
    silver_columns = [
        (replacements[name] if name in replacements else F.col(name)).alias(name)
        for name in c.SOURCE_FIELDS[dataset]
    ] + [F.col(name) for name in _METADATA_FIELDS]
    silver = (
        frame.filter(F.size("_rejection_reasons") == 0)
        .select(*silver_columns)
    )
    quarantine = (
        frame.filter(F.size("_rejection_reasons") > 0)
        .withColumn("rejection_reasons", F.sort_array("_rejection_reasons"))
        .select(
            *[F.col(name) for name in c.SOURCE_FIELDS[dataset]],
            *[F.col(name) for name in _METADATA_FIELDS],
            F.col("rejection_reasons"),
            F.col("_duplicate_winner_row_id").alias("duplicate_winner_row_id"),
        )
    )
    return QualityResult(dataset, silver, quarantine, frame, tuple(dict.fromkeys(rules)))


def _customers(raw: DataFrame, batch: str, ingested: datetime, uri: str | None) -> QualityResult:
    frame = _lineage("customers", raw, batch, ingested, uri)
    frame = _parse_date(frame, "signup_date", "_normalized_signup_date")
    rules: list[tuple[str, DataFrame]] = [
        ("REQUIRED_CUSTOMER_ID", _missing("customer_id")),
        ("REQUIRED_CUSTOMER_FIRST_NAME", _missing("first_name")),
        ("REQUIRED_CUSTOMER_LAST_NAME", _missing("last_name")),
        ("INVALID_SIGNUP_DATE", F.col("_normalized_signup_date").isNull()),
    ]
    frame = _add_domain(frame, "country", c.COUNTRIES, "INVALID_CUSTOMER_COUNTRY")
    frame = _add_domain(frame, "account_type", c.ACCOUNT_TYPES, "INVALID_ACCOUNT_TYPE")
    frame = _add_domain(frame, "risk_tier", c.CUSTOMER_RISK_TIERS, "INVALID_CUSTOMER_RISK_TIER")
    frame = _add_domain(frame, "age_group", c.AGE_GROUPS, "INVALID_AGE_GROUP")
    codes = [code for code, _ in rules] + [
        "INVALID_CUSTOMER_COUNTRY", "INVALID_ACCOUNT_TYPE", "INVALID_CUSTOMER_RISK_TIER", "INVALID_AGE_GROUP"
    ]
    for code, condition in rules:
        frame = _add_rule(frame, code, condition)
    frame = _deduplicate(frame, "customer_id")
    codes.append("DUPLICATE_KEY")
    return _finish(
        "customers", frame, codes,
        {"signup_date": F.col("_normalized_signup_date")},
    )


def _merchants(raw: DataFrame, batch: str, ingested: datetime, uri: str | None) -> QualityResult:
    frame = _lineage("merchants", raw, batch, ingested, uri)
    frame = _parse_date(frame, "created_date", "_normalized_created_date")
    rules = [
        ("REQUIRED_MERCHANT_ID", _missing("merchant_id")),
        ("REQUIRED_MERCHANT_NAME", _missing("merchant_name")),
        ("INVALID_CREATED_DATE", F.col("_normalized_created_date").isNull()),
    ]
    frame = _add_domain(frame, "country", c.COUNTRIES, "INVALID_MERCHANT_COUNTRY")
    frame = _add_domain(frame, "category", c.MERCHANT_CATEGORIES, "INVALID_MERCHANT_CATEGORY")
    frame = _add_domain(frame, "merchant_risk", c.MERCHANT_RISK_TIERS, "INVALID_MERCHANT_RISK")
    codes = [code for code, _ in rules] + [
        "INVALID_MERCHANT_COUNTRY", "INVALID_MERCHANT_CATEGORY", "INVALID_MERCHANT_RISK"
    ]
    for code, condition in rules:
        frame = _add_rule(frame, code, condition)
    frame = _deduplicate(frame, "merchant_id")
    codes.append("DUPLICATE_KEY")
    return _finish(
        "merchants", frame, codes,
        {"created_date": F.col("_normalized_created_date")},
    )


def _devices(
    raw: DataFrame,
    batch: str,
    ingested: datetime,
    uri: str | None,
    customers: DataFrame,
) -> QualityResult:
    frame = _lineage("devices", raw, batch, ingested, uri)
    frame = _parse_timestamp(frame, "first_seen", "_normalized_first_seen")
    rules = [
        ("REQUIRED_DEVICE_ID", _missing("device_id")),
        ("REQUIRED_DEVICE_CUSTOMER_ID", _missing("customer_id")),
        ("INVALID_FIRST_SEEN", F.col("_normalized_first_seen").isNull()),
        ("INVALID_TRUSTED_FLAG", F.expr("try_cast(trusted as boolean)").isNull()),
    ]
    frame = _add_domain(frame, "device_type", c.DEVICE_TYPES, "INVALID_DEVICE_TYPE")
    frame = _add_domain(frame, "operating_system", c.OPERATING_SYSTEMS, "INVALID_OPERATING_SYSTEM")
    valid_os_pair = reduce(
        or_,
        [
            (F.col("device_type") == device_type)
            & F.col("operating_system").isin(*sorted(operating_systems))
            for device_type, operating_systems in c.OS_BY_DEVICE.items()
        ],
        F.lit(False),
    )
    frame = _add_rule(frame, "INVALID_OS_FOR_DEVICE_TYPE", ~valid_os_pair)
    frame = _add_domain(
        frame, "browser", frozenset().union(*c.BROWSERS_BY_OS.values()), "INVALID_BROWSER"
    )
    valid_browser_pair = reduce(
        or_,
        [
            (F.col("operating_system") == os_name)
            & F.col("browser").isin(*sorted(browsers))
            for os_name, browsers in c.BROWSERS_BY_OS.items()
        ],
        F.lit(False),
    )
    frame = _add_rule(frame, "INVALID_BROWSER_FOR_OS", ~valid_browser_pair)
    codes = [code for code, _ in rules] + [
        "INVALID_DEVICE_TYPE",
        "INVALID_OPERATING_SYSTEM",
        "INVALID_OS_FOR_DEVICE_TYPE",
        "INVALID_BROWSER",
        "INVALID_BROWSER_FOR_OS",
    ]
    for code, condition in rules:
        frame = _add_rule(frame, code, condition)
    frame = _deduplicate(frame, "device_id")
    frame = _reference_rule(frame, "customer_id", customers, "customer_id", "UNKNOWN_CUSTOMER_ID")
    codes.extend(["DUPLICATE_KEY", "UNKNOWN_CUSTOMER_ID"])
    return _finish(
        "devices", frame, codes,
        {
            "first_seen": F.col("_normalized_first_seen"),
            "trusted": F.expr("try_cast(trusted as boolean)"),
        },
    )


def _transactions(
    raw: DataFrame, batch: str, ingested: datetime, uri: str | None,
    customers: DataFrame, merchants: DataFrame, devices: DataFrame,
    start: str | None, end: str | None,
) -> QualityResult:
    frame = _lineage("transactions", raw, batch, ingested, uri)
    frame = _parse_timestamp(frame, "transaction_timestamp", "_normalized_event_timestamp")
    frame = frame.withColumn(
        "_normalized_amount", F.expr("try_cast(cast(amount as string) as decimal(18,2))")
    )
    required = [
        ("REQUIRED_TRANSACTION_ID", "transaction_id"),
        ("REQUIRED_CUSTOMER_ID", "customer_id"),
        ("REQUIRED_MERCHANT_ID", "merchant_id"),
        ("REQUIRED_DEVICE_ID", "device_id"),
    ]
    codes = [code for code, _ in required] + [
        "INVALID_TRANSACTION_TIMESTAMP", "INVALID_AMOUNT", "INVALID_CURRENCY",
        "INVALID_PAYMENT_METHOD", "INVALID_TRANSACTION_COUNTRY", "INVALID_TRANSACTION_STATUS",
        "INVALID_TRANSACTION_CHANNEL", "DUPLICATE_KEY", "UNKNOWN_CUSTOMER_ID",
        "UNKNOWN_MERCHANT_ID", "UNKNOWN_DEVICE_ID", "TRANSACTION_BEFORE_CUSTOMER_SIGNUP",
        "TRANSACTION_BEFORE_DEVICE_FIRST_SEEN", "TRANSACTION_TIMESTAMP_BEFORE_WINDOW",
        "TRANSACTION_TIMESTAMP_AT_OR_AFTER_WINDOW_END",
    ]
    for code, field in required:
        frame = _add_rule(frame, code, _missing(field))
    frame = _add_rule(
        frame,
        "INVALID_TRANSACTION_TIMESTAMP",
        F.col("_normalized_event_timestamp").isNull(),
    )
    frame = _window_rules(frame, start, end, "TRANSACTION_TIMESTAMP")
    amount = F.col("_normalized_amount")
    frame = _add_rule(frame, "INVALID_AMOUNT", amount.isNull() | (amount <= F.lit(0)))
    for field, allowed, code in [
        ("currency", c.CURRENCIES, "INVALID_CURRENCY"),
        ("payment_method", c.PAYMENT_METHODS, "INVALID_PAYMENT_METHOD"),
        ("country", c.COUNTRIES, "INVALID_TRANSACTION_COUNTRY"),
        ("status", c.TRANSACTION_STATUSES, "INVALID_TRANSACTION_STATUS"),
        ("channel", c.CHANNELS, "INVALID_TRANSACTION_CHANNEL"),
    ]:
        frame = _add_domain(frame, field, allowed, code)
    frame = _deduplicate(frame, "transaction_id", "transaction_timestamp")
    frame = _reference_rule(frame, "customer_id", customers, "customer_id", "UNKNOWN_CUSTOMER_ID")
    frame = _reference_rule(frame, "merchant_id", merchants, "merchant_id", "UNKNOWN_MERCHANT_ID")
    frame = _reference_rule(frame, "device_id", devices, "device_id", "UNKNOWN_DEVICE_ID")
    frame = _temporal_rule(
        frame, "customer_id", customers, "customer_id", "signup_date",
        "TRANSACTION_BEFORE_CUSTOMER_SIGNUP",
    )
    frame = _temporal_rule(
        frame, "device_id", devices, "device_id", "first_seen",
        "TRANSACTION_BEFORE_DEVICE_FIRST_SEEN",
    )
    replacements = {
        "transaction_timestamp": F.col("_normalized_event_timestamp"),
        "amount": F.col("_normalized_amount"),
    }
    return _finish("transactions", frame, codes, replacements)


def _login_events(
    raw: DataFrame, batch: str, ingested: datetime, uri: str | None,
    customers: DataFrame, devices: DataFrame, start: str | None, end: str | None,
) -> QualityResult:
    frame = _lineage("login_events", raw, batch, ingested, uri)
    frame = _parse_timestamp(frame, "event_timestamp", "_normalized_event_timestamp")
    required = [
        ("REQUIRED_EVENT_ID", "event_id"),
        ("REQUIRED_CUSTOMER_ID", "customer_id"),
        ("REQUIRED_DEVICE_ID", "device_id"),
    ]
    for code, field in required:
        frame = _add_rule(frame, code, _missing(field))
    frame = _add_rule(
        frame,
        "INVALID_LOGIN_TIMESTAMP",
        F.col("_normalized_event_timestamp").isNull(),
    )
    frame = _window_rules(frame, start, end, "LOGIN_TIMESTAMP")
    frame = _add_domain(frame, "country", c.COUNTRIES, "INVALID_LOGIN_COUNTRY")
    frame = _add_domain(frame, "login_status", c.LOGIN_STATUSES, "INVALID_LOGIN_STATUS")
    frame = _add_domain(
        frame, "authentication_method", c.AUTH_METHODS, "INVALID_AUTHENTICATION_METHOD"
    )
    frame = _deduplicate(frame, "event_id", "event_timestamp")
    frame = _reference_rule(frame, "customer_id", customers, "customer_id", "UNKNOWN_CUSTOMER_ID")
    frame = _reference_rule(frame, "device_id", devices, "device_id", "UNKNOWN_DEVICE_ID")
    frame = _temporal_rule(
        frame, "device_id", devices, "device_id", "first_seen", "LOGIN_BEFORE_DEVICE_FIRST_SEEN"
    )
    codes = [code for code, _ in required] + [
        "INVALID_LOGIN_TIMESTAMP",
        "LOGIN_TIMESTAMP_BEFORE_WINDOW",
        "LOGIN_TIMESTAMP_AT_OR_AFTER_WINDOW_END",
        "INVALID_LOGIN_COUNTRY", "INVALID_LOGIN_STATUS", "INVALID_AUTHENTICATION_METHOD",
        "DUPLICATE_KEY",
        "UNKNOWN_CUSTOMER_ID",
        "UNKNOWN_DEVICE_ID",
        "LOGIN_BEFORE_DEVICE_FIRST_SEEN",
    ]
    return _finish(
        "login_events", frame, codes,
        {"event_timestamp": F.col("_normalized_event_timestamp")},
    )


def _fraud_signals(
    raw: DataFrame, batch: str, ingested: datetime, uri: str | None, transactions: DataFrame,
) -> QualityResult:
    frame = _lineage("fraud_signals", raw, batch, ingested, uri)
    frame = _parse_timestamp(frame, "detected_at", "_normalized_detected_at")
    signal_value = F.col("signal_value").cast("double")
    rules = [
        ("REQUIRED_SIGNAL_ID", _missing("signal_id")),
        ("REQUIRED_SIGNAL_TRANSACTION_ID", _missing("transaction_id")),
        ("INVALID_SIGNAL_TIMESTAMP", F.col("_normalized_detected_at").isNull()),
        (
            "INVALID_SIGNAL_VALUE",
            signal_value.isNull() | F.isnan(signal_value) | (F.abs(signal_value) == F.lit(float("inf"))),
        ),
    ]
    for code, condition in rules:
        frame = _add_rule(frame, code, condition)
    frame = _add_domain(frame, "signal_type", c.SIGNAL_TYPES, "INVALID_SIGNAL_TYPE")
    frame = _add_domain(frame, "severity", c.SEVERITIES, "INVALID_SIGNAL_SEVERITY")
    frame = _deduplicate(frame, "signal_id")
    frame = _reference_rule(frame, "transaction_id", transactions, "transaction_id", "UNKNOWN_TRANSACTION_ID")
    codes = [code for code, _ in rules] + [
        "INVALID_SIGNAL_TYPE", "INVALID_SIGNAL_SEVERITY", "DUPLICATE_KEY", "UNKNOWN_TRANSACTION_ID"
    ]
    return _finish(
        "fraud_signals", frame, codes,
        {
            "detected_at": F.col("_normalized_detected_at"),
            "signal_value": F.col("signal_value").cast("double"),
        },
    )
