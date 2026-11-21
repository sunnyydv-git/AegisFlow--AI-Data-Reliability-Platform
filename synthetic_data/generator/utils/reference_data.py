"""Static reference data shared by every generator.

The geography table is the backbone of the whole dataset: currency, timezone,
Faker name locale and lat/lon all hang off the country code. Deriving them from
one table is what makes a transaction's country/currency/IP/local-hour mutually
consistent instead of four unrelated random draws.

No real personal data and no real cardholder data appear anywhere. IP addresses
are drawn from RFC 5737 documentation ranges so they can never route to a real
host or belong to an identifiable user.
"""

from __future__ import annotations

from typing import NamedTuple


class Country(NamedTuple):
    code: str          # ISO 3166-1 alpha-2
    name: str
    currency: str      # ISO 4217
    latitude: float    # representative commercial centre
    longitude: float
    utc_offset: float  # standard-time offset in hours
    locale: str        # Faker locale used for names of residents
    weight: float      # share of the customer base


# Deliberately excludes the en_IN / hi_IN locales per project constraints.
# South Africa and Singapore use the en_GB pool because Faker has no en_ZA
# or en_SG provider.
COUNTRIES: tuple[Country, ...] = (
    Country("US", "United States",  "USD",  40.7128,  -74.0060, -5.0, "en_US", 0.180),
    Country("GB", "United Kingdom", "GBP",  51.5074,   -0.1278,  0.0, "en_GB", 0.090),
    Country("DE", "Germany",        "EUR",  52.5200,   13.4050,  1.0, "de_DE", 0.080),
    Country("FR", "France",         "EUR",  48.8566,    2.3522,  1.0, "fr_FR", 0.065),
    Country("CA", "Canada",         "CAD",  43.6532,  -79.3832, -5.0, "en_CA", 0.050),
    Country("JP", "Japan",          "JPY",  35.6762,  139.6503,  9.0, "ja_JP", 0.050),
    Country("BR", "Brazil",         "BRL", -23.5505,  -46.6333, -3.0, "pt_BR", 0.050),
    Country("AU", "Australia",      "AUD", -33.8688,  151.2093, 10.0, "en_AU", 0.040),
    Country("ES", "Spain",          "EUR",  40.4168,   -3.7038,  1.0, "es_ES", 0.040),
    Country("IT", "Italy",          "EUR",  41.9028,   12.4964,  1.0, "it_IT", 0.038),
    Country("MX", "Mexico",         "MXN",  19.4326,  -99.1332, -6.0, "es_MX", 0.037),
    Country("NL", "Netherlands",    "EUR",  52.3676,    4.9041,  1.0, "nl_NL", 0.030),
    Country("PL", "Poland",         "PLN",  52.2297,   21.0122,  1.0, "pl_PL", 0.028),
    Country("KR", "South Korea",    "KRW",  37.5665,  126.9780,  9.0, "ko_KR", 0.030),
    Country("TR", "Turkey",         "TRY",  41.0082,   28.9784,  3.0, "tr_TR", 0.025),
    Country("SE", "Sweden",         "SEK",  59.3293,   18.0686,  1.0, "sv_SE", 0.022),
    Country("ZA", "South Africa",   "ZAR", -26.2041,   28.0473,  2.0, "en_GB", 0.020),
    Country("AE", "UAE",            "AED",  25.2048,   55.2708,  4.0, "ar_AE", 0.020),
    Country("SG", "Singapore",      "SGD",   1.3521,  103.8198,  8.0, "en_GB", 0.020),
    Country("ID", "Indonesia",      "IDR",  -6.2088,  106.8456,  7.0, "id_ID", 0.020),
    Country("PH", "Philippines",    "PHP",  14.5995,  120.9842,  8.0, "en_PH", 0.018),
    Country("IE", "Ireland",        "EUR",  53.3498,   -6.2603,  0.0, "en_IE", 0.015),
    Country("NZ", "New Zealand",    "NZD", -36.8485,  174.7633, 12.0, "en_NZ", 0.012),
    Country("DK", "Denmark",        "DKK",  55.6761,   12.5683,  1.0, "da_DK", 0.010),
    Country("FI", "Finland",        "EUR",  60.1699,   24.9384,  2.0, "fi_FI", 0.010),
    Country("CZ", "Czechia",        "CZK",  50.0755,   14.4378,  1.0, "cs_CZ", 0.010),
    Country("PT", "Portugal",       "EUR",  38.7223,   -9.1393,  0.0, "pt_PT", 0.010),
    Country("CH", "Switzerland",    "CHF",  47.3769,    8.5417,  1.0, "de_CH", 0.010),
)

COUNTRY_CODES: tuple[str, ...] = tuple(c.code for c in COUNTRIES)
COUNTRY_BY_CODE: dict[str, Country] = {c.code: c for c in COUNTRIES}
VALID_COUNTRIES: frozenset[str] = frozenset(COUNTRY_CODES)
VALID_CURRENCIES: frozenset[str] = frozenset(c.currency for c in COUNTRIES)

# Typical single-purchase magnitude relative to a USD baseline. Lets JPY / KRW /
# IDR amounts land in the thousands-to-millions range they really occupy instead
# of every currency sharing one USD-shaped distribution.
CURRENCY_SCALE: dict[str, float] = {
    "USD": 1.0, "EUR": 0.92, "GBP": 0.79, "CAD": 1.36, "AUD": 1.52,
    "CHF": 0.88, "SEK": 10.5, "DKK": 6.9, "PLN": 4.0, "CZK": 23.0,
    "TRY": 32.0, "ZAR": 18.5, "AED": 3.67, "SGD": 1.35, "NZD": 1.64,
    "BRL": 5.1, "MXN": 17.0, "JPY": 150.0, "KRW": 1330.0,
    "IDR": 15600.0, "PHP": 56.0,
}

# Currencies with no minor unit -- amounts must be whole numbers.
ZERO_DECIMAL_CURRENCIES: frozenset[str] = frozenset({"JPY", "KRW", "IDR"})

ACCOUNT_TYPES: tuple[str, ...] = ("BASIC", "STANDARD", "PREMIUM", "BUSINESS")
ACCOUNT_TYPE_WEIGHTS: tuple[float, ...] = (0.42, 0.35, 0.16, 0.07)

RISK_TIERS: tuple[str, ...] = ("LOW", "MEDIUM", "HIGH")
AGE_GROUPS: tuple[str, ...] = ("18-24", "25-34", "35-44", "45-54", "55-64", "65+")
AGE_GROUP_WEIGHTS: tuple[float, ...] = (0.14, 0.29, 0.24, 0.16, 0.11, 0.06)

MERCHANT_CATEGORIES: tuple[str, ...] = (
    "GROCERY", "ELECTRONICS", "FASHION", "RESTAURANT", "TRAVEL",
    "ENTERTAINMENT", "SUBSCRIPTION", "HEALTH", "DIGITAL_SERVICES", "GAMING",
)

# Share of the merchant population per category.
MERCHANT_CATEGORY_WEIGHTS: tuple[float, ...] = (
    0.16, 0.08, 0.14, 0.18, 0.06, 0.07, 0.09, 0.07, 0.09, 0.06,
)

# P(LOW), P(MEDIUM), P(HIGH) merchant_risk per category. Card-not-present and
# digital-goods categories carry structurally more chargeback risk than grocery,
# which is what makes merchant_risk correlate with category rather than being an
# independent coin flip.
MERCHANT_RISK_BY_CATEGORY: dict[str, tuple[float, float, float]] = {
    "GROCERY":          (0.88, 0.11, 0.01),
    "RESTAURANT":       (0.84, 0.14, 0.02),
    "HEALTH":           (0.82, 0.15, 0.03),
    "FASHION":          (0.68, 0.27, 0.05),
    "SUBSCRIPTION":     (0.62, 0.30, 0.08),
    "ENTERTAINMENT":    (0.60, 0.31, 0.09),
    "ELECTRONICS":      (0.44, 0.40, 0.16),
    "TRAVEL":           (0.40, 0.42, 0.18),
    "DIGITAL_SERVICES": (0.34, 0.44, 0.22),
    "GAMING":           (0.28, 0.44, 0.28),
}

# Categories a settled low-risk customer rarely touches -- used by the
# merchant-anomaly scenario and by the UNUSUAL_MERCHANT detector.
HIGH_RISK_CATEGORIES: tuple[str, ...] = (
    "GAMING", "DIGITAL_SERVICES", "ELECTRONICS", "TRAVEL",
)

# Typical basket size in USD per category: (median, lognormal sigma).
CATEGORY_AMOUNT_PROFILE: dict[str, tuple[float, float]] = {
    "GROCERY":          (48.0, 0.62),
    "RESTAURANT":       (36.0, 0.70),
    "FASHION":          (72.0, 0.85),
    "HEALTH":           (55.0, 0.90),
    "SUBSCRIPTION":     (12.0, 0.45),
    "ENTERTAINMENT":    (28.0, 0.75),
    "GAMING":           (18.0, 0.95),
    "DIGITAL_SERVICES": (24.0, 0.88),
    "ELECTRONICS":      (240.0, 1.00),
    "TRAVEL":           (420.0, 1.05),
}

# (prefix pool, suffix pool) per category, combined into invented brand names.
MERCHANT_NAME_PARTS: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    "GROCERY": (
        ("Fresh", "Green", "Daily", "Corner", "Harvest", "Urban", "Prime", "Meadow"),
        ("Grocer", "Mart", "Foods", "Market", "Provisions", "Pantry", "Basket"),
    ),
    "ELECTRONICS": (
        ("Volt", "Circuit", "Pixel", "Nova", "Byte", "Quantum", "Apex", "Lumen"),
        ("Electronics", "Tech", "Devices", "Systems", "Gadgets", "Hardware"),
    ),
    "FASHION": (
        ("Atelier", "Velvet", "North", "Maison", "Urban", "Linen", "Ember", "Clover"),
        ("Apparel", "Threads", "Style", "Couture", "Outfitters", "Wardrobe"),
    ),
    "RESTAURANT": (
        ("Copper", "Olive", "Rustic", "Blue", "Lantern", "Harbour", "Stone", "Saffron"),
        ("Kitchen", "Bistro", "Grill", "Table", "Diner", "Cantina", "Brasserie"),
    ),
    "TRAVEL": (
        ("Skyline", "Voyage", "Compass", "Wander", "Horizon", "Meridian", "Atlas"),
        ("Travel", "Tours", "Airways", "Journeys", "Bookings", "Getaways"),
    ),
    "ENTERTAINMENT": (
        ("Grand", "Vista", "Echo", "Neon", "Starlight", "Encore", "Pulse"),
        ("Cinema", "Live", "Arena", "Events", "Theatre", "Tickets"),
    ),
    "SUBSCRIPTION": (
        ("Clarity", "Loop", "Monthly", "Stream", "Cadence", "Orbit", "Signal"),
        ("Plus", "Prime", "Subscriptions", "Media", "Box", "Club"),
    ),
    "HEALTH": (
        ("Vital", "Willow", "Clear", "Meridian", "Cedar", "Aurora", "Balance"),
        ("Pharmacy", "Health", "Clinic", "Wellness", "Care", "Labs"),
    ),
    "DIGITAL_SERVICES": (
        ("Cloud", "Stack", "Nimbus", "Vertex", "Forge", "Relay", "Beacon"),
        ("Digital", "Labs", "Works", "Hosting", "Cloud", "Solutions"),
    ),
    "GAMING": (
        ("Pixel", "Rogue", "Titan", "Arcade", "Hyper", "Shadow", "Nexus"),
        ("Games", "Studios", "Interactive", "Play", "Arena", "Realm"),
    ),
}

MERCHANT_SUFFIXES: tuple[str, ...] = (
    "Ltd", "Inc", "GmbH", "SARL", "BV", "AB", "Co", "Group", "SA", "Pty",
)

DEVICE_TYPES: tuple[str, ...] = ("MOBILE", "DESKTOP", "TABLET")
DEVICE_TYPE_WEIGHTS: tuple[float, ...] = (0.64, 0.27, 0.09)

# P(os) given device_type -- a tablet never runs Linux, a phone never runs Windows.
OS_BY_DEVICE_TYPE: dict[str, tuple[tuple[str, ...], tuple[float, ...]]] = {
    "MOBILE":  (("iOS", "Android"), (0.42, 0.58)),
    "DESKTOP": (("Windows", "macOS", "Linux"), (0.68, 0.26, 0.06)),
    "TABLET":  (("iOS", "Android"), (0.62, 0.38)),
}

# P(browser) given operating_system -- Safari only ever appears on Apple platforms.
BROWSER_BY_OS: dict[str, tuple[tuple[str, ...], tuple[float, ...]]] = {
    "iOS":     (("Safari", "Chrome", "Firefox"), (0.74, 0.22, 0.04)),
    "Android": (("Chrome", "Samsung Internet", "Firefox", "Opera"), (0.68, 0.20, 0.07, 0.05)),
    "Windows": (("Chrome", "Edge", "Firefox", "Opera"), (0.63, 0.24, 0.09, 0.04)),
    "macOS":   (("Safari", "Chrome", "Firefox", "Edge"), (0.50, 0.38, 0.08, 0.04)),
    "Linux":   (("Firefox", "Chrome", "Chromium"), (0.44, 0.42, 0.14)),
}

OPERATING_SYSTEMS: tuple[str, ...] = ("iOS", "Android", "Windows", "macOS", "Linux")

PAYMENT_METHODS: tuple[str, ...] = ("CARD", "WALLET", "BANK_TRANSFER")
CHANNELS: tuple[str, ...] = ("MOBILE", "WEB", "POS")
TRANSACTION_STATUSES: tuple[str, ...] = ("SUCCESS", "FAILED", "DECLINED")
LOGIN_STATUSES: tuple[str, ...] = ("SUCCESS", "FAILED")
AUTH_METHODS: tuple[str, ...] = ("PASSWORD", "MFA", "BIOMETRIC", "PASSKEY")

# P(channel) given device_type. POS traffic is card-present, so it is dominated
# by phone taps and desktop-attached terminals rather than tablets.
CHANNEL_BY_DEVICE_TYPE: dict[str, tuple[tuple[str, ...], tuple[float, ...]]] = {
    "MOBILE":  (("MOBILE", "WEB", "POS"), (0.78, 0.12, 0.10)),
    "DESKTOP": (("MOBILE", "WEB", "POS"), (0.02, 0.94, 0.04)),
    "TABLET":  (("MOBILE", "WEB", "POS"), (0.30, 0.69, 0.01)),
}

# P(payment_method) given channel.
PAYMENT_BY_CHANNEL: dict[str, tuple[tuple[str, ...], tuple[float, ...]]] = {
    "MOBILE": (("CARD", "WALLET", "BANK_TRANSFER"), (0.46, 0.49, 0.05)),
    "WEB":    (("CARD", "WALLET", "BANK_TRANSFER"), (0.66, 0.22, 0.12)),
    "POS":    (("CARD", "WALLET", "BANK_TRANSFER"), (0.78, 0.21, 0.01)),
}

# P(auth_method) given device_type -- biometrics need a sensor, passkeys skew mobile.
AUTH_BY_DEVICE_TYPE: dict[str, tuple[tuple[str, ...], tuple[float, ...]]] = {
    "MOBILE":  (("PASSWORD", "MFA", "BIOMETRIC", "PASSKEY"), (0.30, 0.22, 0.36, 0.12)),
    "DESKTOP": (("PASSWORD", "MFA", "BIOMETRIC", "PASSKEY"), (0.62, 0.30, 0.02, 0.06)),
    "TABLET":  (("PASSWORD", "MFA", "BIOMETRIC", "PASSKEY"), (0.40, 0.24, 0.28, 0.08)),
}

SIGNAL_TYPES: tuple[str, ...] = (
    "NEW_DEVICE", "NEW_COUNTRY", "HIGH_AMOUNT", "RAPID_TRANSACTIONS",
    "VELOCITY_SPIKE", "IMPOSSIBLE_TRAVEL", "MULTIPLE_FAILED_LOGINS",
    "UNUSUAL_MERCHANT",
)
SEVERITIES: tuple[str, ...] = ("LOW", "MEDIUM", "HIGH", "CRITICAL")

# Diurnal shape of payment activity in the customer's LOCAL time, hours 0..23:
# lunch and evening peaks, near-dead 03:00-05:00.
HOUR_WEIGHTS: tuple[float, ...] = (
    0.012, 0.007, 0.005, 0.004, 0.004, 0.007, 0.016, 0.030,
    0.045, 0.052, 0.055, 0.061, 0.072, 0.066, 0.058, 0.055,
    0.058, 0.066, 0.078, 0.082, 0.070, 0.052, 0.032, 0.019,
)

# Monday..Sunday. Weekend retail lift, Monday trough.
WEEKDAY_WEIGHTS: tuple[float, ...] = (
    0.132, 0.136, 0.140, 0.146, 0.163, 0.157, 0.126,
)

# Generated IPs live in RFC 1918 private space 10.0.0.0/8: guaranteed
# non-routable on the public internet, so an address can never belong to a real
# host or an identifiable user. RFC 5737 documentation blocks would be the more
# literal choice but supply only 768 addresses in total -- far too few. The
# second octet encodes the country index, so addresses cluster by geography the
# way real geo-IP allocations do, which the IMPOSSIBLE_TRAVEL detector relies on.
IP_PRIVATE_PREFIX: int = 10

# Currency codes that are syntactically plausible but not in our valid set --
# used only by the data-quality injector for the "invalid currency" defect.
BOGUS_CURRENCIES: tuple[str, ...] = ("XXX", "ZZZ", "US", "usd", "EURO", "")

# Country values that are malformed or unknown -- data-quality injector only.
BOGUS_COUNTRIES: tuple[str, ...] = ("XX", "ZZ", "USA", "us", "N/A", "")
