"""Source fields, Spark schemas, and domains from the generator contract."""

from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

SOURCE_FIELDS: dict[str, tuple[str, ...]] = {
    "customers": (
        "customer_id", "first_name", "last_name", "country", "signup_date",
        "account_type", "risk_tier", "age_group",
    ),
    "merchants": (
        "merchant_id", "merchant_name", "country", "category", "merchant_risk",
        "created_date",
    ),
    "devices": (
        "device_id", "customer_id", "device_type", "operating_system", "browser",
        "first_seen", "trusted",
    ),
    "transactions": (
        "transaction_id", "customer_id", "merchant_id", "device_id",
        "transaction_timestamp", "amount", "currency", "payment_method", "country",
        "status", "channel", "ip_address",
    ),
    "login_events": (
        "event_id", "customer_id", "device_id", "event_timestamp", "country",
        "ip_address", "login_status", "authentication_method",
    ),
    "fraud_signals": (
        "signal_id", "transaction_id", "signal_type", "signal_value", "severity",
        "detected_at",
    ),
}

SOURCE_SPARK_SCHEMAS = {
    "customers": StructType([
        StructField(name, DateType() if name == "signup_date" else StringType(), True)
        for name in SOURCE_FIELDS["customers"]
    ]),
    "merchants": StructType([
        StructField(name, DateType() if name == "created_date" else StringType(), True)
        for name in SOURCE_FIELDS["merchants"]
    ]),
    "devices": StructType([
        StructField(
            name,
            TimestampType() if name == "first_seen" else BooleanType() if name == "trusted" else StringType(),
            True,
        )
        for name in SOURCE_FIELDS["devices"]
    ]),
    "transactions": StructType([
        StructField(name, DoubleType() if name == "amount" else StringType(), True)
        for name in SOURCE_FIELDS["transactions"]
    ]),
    "login_events": StructType([
        StructField(name, StringType(), True) for name in SOURCE_FIELDS["login_events"]
    ]),
    "fraud_signals": StructType([
        StructField(
            name,
            DoubleType() if name == "signal_value" else TimestampType() if name == "detected_at" else StringType(),
            True,
        )
        for name in SOURCE_FIELDS["fraud_signals"]
    ]),
}

COUNTRIES = frozenset(
    "US GB DE FR CA JP BR AU ES IT MX NL PL KR TR SE ZA AE SG ID PH IE NZ DK FI CZ PT CH".split()
)
CURRENCIES = frozenset(
    "USD GBP EUR CAD JPY BRL AUD MXN PLN KRW TRY SEK ZAR AED SGD IDR PHP NZD DKK CZK CHF".split()
)
ACCOUNT_TYPES = frozenset("BASIC STANDARD PREMIUM BUSINESS".split())
CUSTOMER_RISK_TIERS = frozenset("LOW MEDIUM HIGH".split())
AGE_GROUPS = frozenset("18-24 25-34 35-44 45-54 55-64 65+".split())
MERCHANT_CATEGORIES = frozenset(
    "GROCERY ELECTRONICS FASHION RESTAURANT TRAVEL ENTERTAINMENT SUBSCRIPTION HEALTH DIGITAL_SERVICES GAMING".split()
)
MERCHANT_RISK_TIERS = CUSTOMER_RISK_TIERS
DEVICE_TYPES = frozenset("MOBILE DESKTOP TABLET".split())
OPERATING_SYSTEMS = frozenset("iOS Android Windows macOS Linux".split())
TRANSACTION_STATUSES = frozenset("SUCCESS FAILED DECLINED".split())
LOGIN_STATUSES = frozenset("SUCCESS FAILED".split())
PAYMENT_METHODS = frozenset("CARD WALLET BANK_TRANSFER".split())
CHANNELS = frozenset("MOBILE WEB POS".split())
AUTH_METHODS = frozenset("PASSWORD MFA BIOMETRIC PASSKEY".split())
SIGNAL_TYPES = frozenset(
    "NEW_DEVICE NEW_COUNTRY HIGH_AMOUNT RAPID_TRANSACTIONS VELOCITY_SPIKE IMPOSSIBLE_TRAVEL MULTIPLE_FAILED_LOGINS UNUSUAL_MERCHANT".split()
)
SEVERITIES = frozenset("LOW MEDIUM HIGH CRITICAL".split())

OS_BY_DEVICE = {
    "MOBILE": frozenset({"iOS", "Android"}),
    "TABLET": frozenset({"iOS", "Android"}),
    "DESKTOP": frozenset({"Windows", "macOS", "Linux"}),
}
BROWSERS_BY_OS = {
    "iOS": frozenset({"Safari", "Chrome", "Firefox"}),
    "Android": frozenset({"Chrome", "Samsung Internet", "Firefox", "Opera"}),
    "Windows": frozenset({"Chrome", "Edge", "Firefox", "Opera"}),
    "macOS": frozenset({"Safari", "Chrome", "Firefox", "Edge"}),
    "Linux": frozenset({"Firefox", "Chrome", "Chromium"}),
}

RESERVED_COLUMNS = frozenset(
    {
        "source_dataset", "source_uri", "source_row_id", "batch_id", "ingested_at",
        "rejection_reasons", "duplicate_winner_row_id",
    }
)
