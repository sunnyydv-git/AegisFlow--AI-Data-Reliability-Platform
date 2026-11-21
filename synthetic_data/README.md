# AegisFlow — Synthetic Data Generator

Synthetic data generation for **AegisPay**, a fictional global digital-payments
platform. This repository produces six related datasets that behave like real
production payments data: customers with persistent habits, merchants with
category-appropriate risk, devices tied to people, transactions derived from all
three, login sessions, and fraud signals earned from observed behaviour.

> **The synthetic generator is the upstream data source for the future AegisFlow
> AWS data platform.**

No AWS infrastructure exists in this repository. No S3 buckets, Glue jobs,
Kinesis streams, Redshift clusters or dashboards are created. This is the
generator only. [How it will connect to AWS](#how-this-connects-to-aws)
describes the intended downstream shape.

---

## Contents

1. [Why synthetic data](#why-synthetic-data)
2. [Quick start](#quick-start)
3. [Dataset architecture](#dataset-architecture)
4. [Schemas](#schemas)
5. [Relationships and invariants](#relationships-and-invariants)
6. [Behavioural profiles](#behavioural-profiles)
7. [Fraud scenarios](#fraud-scenarios)
8. [Fraud signal detection](#fraud-signal-detection)
9. [Data-quality injection](#data-quality-injection)
10. [Fraud vs. data quality](#fraud-vs-data-quality)
11. [Configuration](#configuration)
12. [CLI usage](#cli-usage)
13. [Output structure](#output-structure)
14. [Reproducibility](#reproducibility)
15. [Scaling strategy](#scaling-strategy)
16. [Validation](#validation)
17. [Testing](#testing)
18. [How this connects to AWS](#how-this-connects-to-aws)
19. [Design decisions](#design-decisions)

---

## Why synthetic data

Real payments data cannot be used to build a public portfolio pipeline. It
carries personal data, cardholder data under PCI DSS, and commercial
sensitivity. Anonymisation is not a fix: it destroys exactly the behavioural
relationships that a fraud pipeline exists to find.

Synthetic data is not merely a legal substitute here — for this purpose it is
better:

- **Ground truth is known.** Which transactions are fraudulent is a fact the
  generator recorded, so detection performance can be measured rather than
  guessed at.
- **Defect rates are exact.** The generator reports precisely how many nulls,
  orphans and malformed timestamps it injected, so the pipeline's quarantine
  counts can be reconciled against a known number.
- **Scale is a parameter.** The same generator produces 20 rows for eyeballing
  and 10 million for a Spark shuffle test.
- **Nothing is sensitive.** Names come from Faker locale pools, IPs are
  RFC 1918 private addresses that cannot route anywhere, and no card numbers
  exist at all.

Every value is clearly synthetic and safe.

---

## Quick start

From the repository root, enter `synthetic_data/` before running the generator.
Dataset paths in the shipped configurations point to the repository-level
`data/` directory.

```bash
cd synthetic_data
pip install -r requirements.txt

# 20 transactions, CSV and Parquet, small enough to read by eye
python -m generator.main --config generator/config/dev.yaml

# the default 10,000-transaction dataset
python -m generator.main --config generator/config/config.yaml

# run the test suite
python -m pytest tests/ -q
```

Output lands in `../data` (or `../data/dev` for the development config).

---

## Dataset architecture

```text
                    ┌──────────────┐
                    │  customers   │  behavioural profile, home country,
                    └──────┬───────┘  signup cohort, risk tier
                           │ 1
                           │
                           │ N
                    ┌──────▼───────┐
                    │   devices    │  type/OS/browser, first_seen, trusted
                    └──────┬───────┘
                           │
        ┌──────────────────┼──────────────────┐
        │ N                │ N                │ N
┌───────▼───────┐   ┌──────▼───────┐   ┌──────▼────────┐
│ login_events  │   │ transactions │◄──┤   merchants   │
└───────────────┘   └──────┬───────┘ N └───────────────┘
                           │ 1
                           │ N
                    ┌──────▼────────┐
                    │ fraud_signals │  behaviourally derived, not labelled
                    └───────────────┘
```

The direction of derivation matters more than the cardinality. A transaction is
not a row of independent random values — every column follows from the ones
before it:

```text
customer (weighted by their activity level)
   └─> timestamp    (never before signup; shaped by their local timezone)
        └─> country     (home / roam / merchant, per their profile)
             ├─> currency    (determined by country)
             └─> ip_address  (10.<country>.x.y, clusters by geography)
        └─> device      (owned by them, already existing at that moment)
             └─> channel     (MOBILE from a phone, WEB from a desktop)
                  └─> payment_method  (POS skews CARD, mobile skews WALLET)
        └─> category    (drawn from their habitual categories)
             └─> merchant     (of that category, already created, size-weighted)
                  └─> amount   (category basket × profile level × personal scale)
                       └─> status  (profile decline rate × amount × merchant risk)
```

This is the whole point. A $4,000 grocery purchase on a brand-new device in a
country the customer has never visited is *detectable* precisely because each of
those fields normally follows from the others.

---

## Schemas

### `customers`

| Column | Type | Notes |
|---|---|---|
| `customer_id` | string | `C000000`, unique |
| `first_name` | string | Faker locale pool matching the country |
| `last_name` | string | |
| `country` | string | ISO 3166-1 alpha-2, one of 28 |
| `signup_date` | date32 | ~72% pre-date the window |
| `account_type` | string | `BASIC` `STANDARD` `PREMIUM` `BUSINESS` |
| `risk_tier` | string | `LOW` `MEDIUM` `HIGH` |
| `age_group` | string | `18-24` … `65+` |

### `merchants`

| Column | Type | Notes |
|---|---|---|
| `merchant_id` | string | `M000000`, unique |
| `merchant_name` | string | Category-appropriate; repeats get `#2` branch numbers |
| `country` | string | ISO alpha-2 |
| `category` | string | 10 categories (see below) |
| `merchant_risk` | string | `LOW` `MEDIUM` `HIGH`, correlated with category |
| `created_date` | date32 | ~90% pre-date the window |

Categories: `GROCERY` `ELECTRONICS` `FASHION` `RESTAURANT` `TRAVEL`
`ENTERTAINMENT` `SUBSCRIPTION` `HEALTH` `DIGITAL_SERVICES` `GAMING`

### `devices`

| Column | Type | Notes |
|---|---|---|
| `device_id` | string | `D000000`, unique |
| `customer_id` | string | → `customers` |
| `device_type` | string | `MOBILE` `DESKTOP` `TABLET` |
| `operating_system` | string | `iOS` `Android` `Windows` `macOS` `Linux` |
| `browser` | string | Constrained by OS |
| `first_seen` | timestamp | Primary device = the customer's signup instant |
| `trusted` | bool | Requires ≥30 days of history |

### `transactions`

| Column | Type | Notes |
|---|---|---|
| `transaction_id` | string | `T0000000`, unique except injected duplicates |
| `customer_id` | string | → `customers` |
| `merchant_id` | string | → `merchants` |
| `device_id` | string | → `devices` |
| `transaction_timestamp` | **string** | ISO text — see note below |
| `amount` | double | In `currency`, not USD |
| `currency` | string | ISO 4217, determined by country |
| `payment_method` | string | `CARD` `WALLET` `BANK_TRANSFER` |
| `country` | string | ISO alpha-2 |
| `status` | string | `SUCCESS` `FAILED` `DECLINED` |
| `channel` | string | `MOBILE` `WEB` `POS` |
| `ip_address` | string | RFC 1918 private, non-routable |

> **Why `transaction_timestamp` is a string.** The data-quality injector
> deliberately emits values like `2026-13-45 00:00:00` and `not-a-date`. A typed
> `TIMESTAMP` column physically cannot hold those. Since carrying malformed
> values into the raw layer is the entire purpose of the injector, the raw fact
> tables keep the column as text; parsing and quarantining is the downstream
> pipeline's job. Dimension dates (`signup_date`, `created_date`, `first_seen`)
> are never corrupted, so they are properly typed as `DATE32` / `TIMESTAMP`.

### `login_events`

| Column | Type | Notes |
|---|---|---|
| `event_id` | string | `L0000000` |
| `customer_id` | string | → `customers` |
| `device_id` | string | → `devices` |
| `event_timestamp` | string | ISO text, same reasoning as above |
| `country` | string | ISO alpha-2 |
| `ip_address` | string | RFC 1918 private |
| `login_status` | string | `SUCCESS` `FAILED` |
| `authentication_method` | string | `PASSWORD` `MFA` `BIOMETRIC` `PASSKEY` |

Three kinds are produced: **session logins** anchored minutes before a
transaction and sharing its customer/device/country; **free-floating logins**
with no transaction following; and **failed bursts** of 3–8 rejected attempts
within minutes, most ending in a recovery.

### `fraud_signals`

| Column | Type | Notes |
|---|---|---|
| `signal_id` | string | `S0000000`, unique |
| `transaction_id` | string | → `transactions` (always resolves) |
| `signal_type` | string | 8 types, below |
| `signal_value` | double | The measured magnitude — units vary by type |
| `severity` | string | `LOW` `MEDIUM` `HIGH` `CRITICAL` |
| `detected_at` | timestamp | 1–45s after the transaction |

`signal_value` is a number rather than a string so Athena can filter and
aggregate on it. Its unit depends on `signal_type`:

| `signal_type` | `signal_value` means |
|---|---|
| `HIGH_AMOUNT` | multiple of the customer's own running average |
| `IMPOSSIBLE_TRAVEL` | implied ground speed, km/h |
| `RAPID_TRANSACTIONS` | seconds the burst spanned |
| `VELOCITY_SPIKE` | multiple of the customer's typical daily count |
| `MULTIPLE_FAILED_LOGINS` | failed attempts in the window |
| `UNUSUAL_MERCHANT` | merchant risk band (1 = LOW … 3 = HIGH) |
| `NEW_DEVICE`, `NEW_COUNTRY` | always `1.0` — boolean facts, no magnitude |

---

## Relationships and invariants

These hold for every undamaged row, at every scale, and are asserted by both
the validator and the test suite:

- `transaction.customer_id` ∈ `customers`
- `transaction.merchant_id` ∈ `merchants`
- `transaction.device_id` ∈ `devices`
- `device.customer_id` ∈ `customers` — never corrupted, so unconditional
- `customer_id`, `merchant_id`, `device_id`, `signal_id` are unique
- `customer.signup_date <= transaction.transaction_timestamp`
- `device.first_seen <= transaction.transaction_timestamp`
- `merchant.created_date <= transaction.transaction_timestamp`
- the transacting device belongs to the transacting customer
- `amount > 0`, and `currency` is the one its `country` uses
- every customer owns ≥1 device; ~96% own 1–3
- `fraud_signal.transaction_id` always resolves

The temporal constraints are satisfied **by construction**, not by filtering
afterwards. Customers sign up *during* the generation window, so the constraint
is real. Two samplers enforce it:

- `TimeEligibleSampler` sorts candidates by availability time and takes a prefix
  sum of their weights. "Everyone available at time *t*" is then exactly a
  prefix of that array, so a correctly-weighted draw from it costs one uniform
  and two binary searches — vectorised over the whole batch.
- `OwnedResourceSampler` packs `(owner, first_seen)` into a single sortable
  `int64` key, so "which of this customer's devices existed at time *t*"
  resolves with one global `searchsorted` instead of a per-row slice search.

Both are O(rows · log n). Rejection sampling would stall for customers who
signed up near the window's end, and per-row filtering would be O(rows ·
customers).

---

## Behavioural profiles

Without profiles every customer is statistically identical, and the only way to
make a transaction look anomalous is to stamp a label on it. With them, each
customer carries a persistent baseline and anomaly becomes genuinely *relative*.

| Profile | Share | Typical amount | Velocity | Countries | Character |
|---|---|---|---|---|---|
| `NORMAL` | 62% | $10–150 | 1.0× | 1 | Consistent country and device |
| `HIGH_VALUE` | 10% | $300–5,000 | 0.7× | 2 | Large but legitimate; mostly PREMIUM/BUSINESS |
| `FREQUENT` | 15% | ~$25 median | 3.2× | 1 | Many small purchases |
| `TRAVELER` | 8% | ~1.6× normal | 1.2× | 4 | Legitimately transacts abroad |
| `HIGH_RISK` | 5% | Widest spread | 1.5× | 3 | More new devices, failed logins, spikes |

Measured at 10,000 transactions:

| Profile | Median amount | 95th pct | At home | Distinct countries | Decline rate |
|---|---|---|---|---|---|
| `NORMAL` | $41 | $514 | 99.5% | 1.04 | 5.9% |
| `HIGH_VALUE` | $276 | $3,006 | 95.9% | 1.22 | 3.9% |
| `FREQUENT` | $25 | $252 | 98.8% | 1.30 | 7.0% |
| `TRAVELER` | $71 | $1,127 | 64.8% | 3.47 | 9.5% |
| `HIGH_RISK` | $55 | $1,016 | 83.4% | 2.51 | 25.7% |

Two profiles exist specifically to keep the downstream problem honest:

- **`TRAVELER`** transacts from a mean of 3.47 countries at only 65% home rate.
  A naive "multiple countries = fraud" rule will therefore generate a flood of
  false positives. Geography has to be judged against *time and distance*.
- **`HIGH_RISK`** produces genuinely suspicious behaviour without being
  fraudulent by definition, so the pipeline cannot shortcut by keying off the
  profile or `risk_tier`. `risk_tier` correlates with profile (NORMAL 1% HIGH,
  HIGH_RISK 52% HIGH) but deliberately imperfectly.

---

## Fraud scenarios

Fraud is **authored**, not labelled. Nothing stamps a flag on a random row —
each scenario writes a sequence that genuinely exhibits the pattern it is named
after. The rows are otherwise ordinary and valid.

### A — Card testing

Many tiny probes minutes apart, mostly refused. An attacker validating stolen
credentials wants to know whether a card is live, not to buy anything.

```text
T0900006  2026-01-28 23:00:15   €1.61   SUCCESS
T0900007  2026-01-28 23:01:57   €0.70   DECLINED
T0900008  2026-01-28 23:04:15   €0.92   DECLINED
T0900009  2026-01-28 23:06:48   €0.86   DECLINED
T0900010  2026-01-28 23:09:37   €0.19   DECLINED
T0900011  2026-01-28 23:10:44   €2.54   DECLINED
T0900012  2026-01-28 23:11:32   €1.50   SUCCESS
```

5–9 transactions, 25–190s apart, ~78% declined, in card-not-present categories.

### B — Account takeover

The whole *sequence* is the evidence. Every element is individually innocuous —
people buy new phones, travel, and mistype passwords.

```text
L0000012  D000218  02-19 01:12:40  BR  SUCCESS  MFA       ← trusted device, home
L0000069  D001512  02-20 01:34:23  ID  FAILED   PASSWORD  ← new device, new country
L0000070  D001512  02-20 01:34:47  ID  FAILED   PASSWORD
L0000071  D001512  02-20 01:35:24  ID  FAILED   PASSWORD
L0000139  D001512  02-20 01:35:57  ID  SUCCESS  MFA       ← breach
T0900058  D001512  02-20 01:37:31  ID  9,371,217 IDR      ← cash-out
```

The attacker's device `D001512` is a **real row** in the `devices` table, first
seen 60 seconds before the first failed attempt and never trusted. A transaction
pointing at a non-existent device would be a *data-quality defect*, which is
emphatically not what a takeover is. This is why scenarios are planned before
the device dimension is built.

### C — Impossible travel

Consecutive transactions from locations too far apart for the time elapsed.

```text
T0900000  2026-01-24 19:01:46  US  $2,550.56   SUCCESS
T0900001  2026-01-24 19:40:15  DE  €10,456.52  DECLINED
   → 6,385 km in 0.64 h = 9,955 km/h implied
```

Generated for *any* profile, `TRAVELER` included. The detector must therefore
compute implied velocity rather than count distinct countries.

### D — Spending spike

3–4 purchases at 22–60× **that customer's own** typical amount. The same
scenario yields a $2,900 charge for a `NORMAL` customer and a much larger one
for `HIGH_VALUE`, so a flat threshold cannot solve it.

### E — Merchant anomaly

A purchase in a risky category the customer has never used, at only 3–11×
normal amounts. This is the scenario a purely amount-based rule misses entirely.

```text
victim's habitual categories: GROCERY, ENTERTAINMENT, ELECTRONICS, GAMING
anomalous transaction:        DIGITAL_SERVICES  £227.71
```

Victims are chosen weighted by profile susceptibility — `HIGH_RISK` customers
are over-represented but never the only victims, so fraud cannot be predicted
from the profile alone.

---

## Fraud signal detection

`generator/generators/fraud_signals.py` is a **detector**, not a labeller. It
scans every transaction and has no access to the scenario ground truth — it
cannot tell an authored takeover from an unlucky legitimate customer. Signals
are earned from observable deviation from what that specific customer has done
before.

| Signal | Fires when | Severity |
|---|---|---|
| `NEW_DEVICE` | First use of a device on an account with history | MEDIUM |
| `NEW_COUNTRY` | First transaction from a country | **LOW always** |
| `UNUSUAL_MERCHANT` | First use of a category, restricted to riskier ones | LOW/MEDIUM |
| `HIGH_AMOUNT` | ≥6× the customer's expanding mean | scales to CRITICAL |
| `RAPID_TRANSACTIONS` | 5 transactions within 15 min | tighter = higher |
| `VELOCITY_SPIKE` | A day ≥4× that customer's typical daily count | scales |
| `IMPOSSIBLE_TRAVEL` | ≥1,000 km at ≥1,000 km/h implied | HIGH/CRITICAL |
| `MULTIPLE_FAILED_LOGINS` | Transaction within 2h of ≥3 failures in 20 min | scales |

Every threshold is **relative to the customer**. A flat "amount > $2,000" rule
would flag most `HIGH_VALUE` customers constantly and never catch a `NORMAL`
customer's $900 anomaly.

`NEW_COUNTRY` is capped at LOW severity on purpose: on its own a new country is
weak evidence, so anything keying off it alone drowns in `TRAVELER` false
positives. A `MIN_HISTORY` of 4 prior transactions suppresses all of these for
a customer's opening activity, where a "new" device is simply the one they
signed up on.

### Measured performance (1,000,000 transactions)

```text
signals emitted            92,945
transactions flagged       81,615   (8.16% of all)
precision                    7.0%
recall                      56.4%

recall by scenario:
  ACCOUNT_TAKEOVER    88.9%     CARD_TESTING       55.0%
  IMPOSSIBLE_TRAVEL   62.1%     MERCHANT_ANOMALY   59.7%
  SPENDING_SPIKE      38.7%
```

Signal mix and the severity pyramid at 10,000 transactions:

```text
UNUSUAL_MERCHANT   282     LOW        483  (53%)
HIGH_AMOUNT        270     MEDIUM     293  (32%)
NEW_COUNTRY        198     HIGH        83  ( 9%)
NEW_DEVICE         123     CRITICAL    56  ( 6%)
IMPOSSIBLE_TRAVEL   22
RAPID_TRANSACTIONS  16
MULTIPLE_FAILED…     9
VELOCITY_SPIKE       4
```

**The detector is deliberately imperfect.** Precision of 7% at 56% recall is
the intended design, not a defect to tune away:

- If precision were ~100%, a single rule would solve fraud detection and the
  downstream modelling exercise would be worthless.
- If recall were ~100%, the fraud would be trivially separable.
- Real rules engines emit far more low-severity signals than confirmed fraud;
  triage is the actual work.

Because the detector never sees ground truth, comparing the two gives a *real*
precision/recall measurement rather than a tautology. Ground truth is retained
in-process for validation and the run report. It is intentionally **not** written
as a seventh dataset — the specification defines six — but it is a one-line
change in `generator/main.py` if a labelled training set is wanted later.

---

## Data-quality injection

The generator deliberately produces a configurable share of broken data so the
downstream pipeline has real problems to solve.

| Rate | Default | Produces |
|---|---|---|
| `null_rate` | 0.003 | `NULL` in `customer_id`, `merchant_id`, `device_id`, `ip_address` |
| `orphan_rate` | 0.001 | Foreign keys pointing at entities that do not exist |
| `invalid_rate` | 0.001 | Negative amount, zero amount, invalid currency, invalid country |
| `late_event_rate` | 0.002 | Malformed timestamp, future timestamp, out-of-order arrival |
| `duplicate_rate` | 0.002 | Re-emitted rows sharing an identifier |

Notes on the harder cases:

- **Duplicates** are 80% byte-identical re-deliveries; the other 20% share the
  identifier but differ in `amount`. That second kind breaks naive
  `DISTINCT`-based deduplication and forces the pipeline to decide which copy
  wins. Copies are appended at the end of the chunk, not beside the original,
  so duplicates cannot be assumed adjacent.
- **Out-of-order** rows are back-dated without any other change — a genuine
  late arrival is entirely valid data that simply turned up after its window
  was processed. Since partitioning derives from the timestamp, these land in an
  *earlier* partition, exercising real late-data handling.
- **Malformed timestamps** route to
  `year=__HIVE_DEFAULT_PARTITION__/month=__HIVE_DEFAULT_PARTITION__` rather
  than being dropped. Silently discarding them would defeat the purpose.
- **Orphan keys** start beyond the real key space, so a dangling reference can
  never accidentally resolve to a genuine entity.

Every defect is counted and reported, namespaced by dataset
(`transactions.null_customer_id`, `login_events.orphan_device_id`, …). The
namespacing matters: the validator reconciles violations *per table*, so a
shared counter would let login defects inflate the transaction budget and hide
a real bug.

Injection is keyed to each row's identifier ordinal rather than drawn from a
sequential RNG, which makes it chunk-invariant and idempotent — the same row
always receives the same defect regardless of batch boundaries.

---

## Fraud vs. data quality

These are **not the same thing**, and the generator keeps them rigorously
separate.

| | Business fraud | Data-quality defect |
|---|---|---|
| The record is | **Valid** — real keys, parseable timestamp, plausible currency | **Broken** — null key, negative amount, `2026-13-45` |
| The problem is | The *behaviour* it describes | The *record itself* |
| Example | $5,000 at 03:00 from a new device abroad | A transaction with no `customer_id` |
| Belongs in | The warehouse, flagged for investigation | A quarantine table |
| Produced by | `generator/fraud/scenarios.py` | `generator/quality/injectors.py` |
| Seen by the detector | **Yes** | **No** — injected after detection |

A $5,000 transaction can be perfectly valid data *and* potentially fraudulent.
A transaction with a missing customer ID is neither fraudulent nor
non-fraudulent; it is unusable until fixed.

Because defects are applied after signal detection, **no fraud signal ever
points at a corrupted row**, and the two concerns can be measured
independently.

---

## Configuration

`generator/config/config.yaml`:

```yaml
dataset:
  customers: 1000
  merchants: 200
  devices: 1500        # target total; must be >= customers
  transactions: 10000
  login_events: 20000

fraud:
  fraud_rate: 0.01
  scenario_weights:
    CARD_TESTING: 0.30
    ACCOUNT_TAKEOVER: 0.20
    IMPOSSIBLE_TRAVEL: 0.15
    SPENDING_SPIKE: 0.20
    MERCHANT_ANOMALY: 0.15

data_quality:
  enabled: true
  duplicate_rate: 0.002
  null_rate: 0.003
  invalid_rate: 0.001
  orphan_rate: 0.001
  late_event_rate: 0.002

time:
  start: "2026-01-01"
  end: "2026-09-01"

output:
  format: "parquet"        # parquet | csv | both
  directory: "../data"
  partitioned: true

runtime:
  chunk_size: 500000       # rows generated and written per batch
  validate: true
  validation_sample: 1000000
  progress: true

seed: 42
```

Two shipped configs: `config.yaml` (the 10,000-row default) and `dev.yaml` (the
20-row inspection config, with defect rates raised to 5% because at 20 rows a
0.3% rate would inject nothing and the injector would appear to work when it
does not).

Config is parsed into frozen dataclasses that **reject unknown keys**. A typo
like `dupplicate_rate` fails immediately with a clear message rather than
silently disabling duplicate injection.

Row counts are *targets*. The fraud engine emits whole bursts and the duplicate
injector adds rows, so final counts land slightly above `dataset.transactions`.
The run report prints exact figures.

---

## CLI usage

```bash
python -m generator.main --config generator/config/config.yaml
```

| Flag | Effect |
|---|---|
| `--config PATH` | Config file (default `generator/config/config.yaml`) |
| `--seed N` | Override the master seed |
| `--transactions N` | Override transaction count |
| `--customers N` / `--merchants N` / `--devices N` / `--login-events N` | Override individually |
| `--scale N` | Set transactions to N and scale **everything else proportionally** |
| `--fraud-rate F` | Override fraud rate |
| `--format {parquet,csv,both}` | Output format |
| `--output-dir PATH` | Output directory |
| `--chunk-size N` | Rows per batch (memory knob) |
| `--start` / `--end` | Window bounds, `YYYY-MM-DD` |
| `--no-data-quality` | Generate pristine data |
| `--no-validate` | Skip post-generation validation |
| `--no-partition` | Flat files instead of `year=`/`month=` |
| `--quiet` | Suppress progress output |

### Examples

```bash
# 20-row inspection run, CSV + Parquet
python -m generator.main --config generator/config/dev.yaml

# 1,000 transactions
python -m generator.main --transactions 1000

# 100,000 with every dataset scaled to match
python -m generator.main --scale 100000

# 1,000,000, Parquet only
python -m generator.main --scale 1000000 --format parquet

# 10,000,000 stress run — see the scaling note about --no-validate
python -m generator.main --scale 10000000 --format parquet --no-validate

# pristine data, no injected defects
python -m generator.main --no-data-quality

# reproducibility check
python -m generator.main --seed 42 --output-dir ../data/a
python -m generator.main --seed 42 --output-dir ../data/b   # identical
```

**Prefer `--scale` over `--transactions` for large runs.** `--transactions
1000000` against the default 1,000 customers would give each customer a
thousand payments, destroying the shape every behavioural profile depends on
and leaving the detector with nonsensical baselines. `--scale` preserves the
configured ratios.

Exit codes: `0` success, `1` validation failed, `2` configuration error.

---

## Output structure

```text
data/
├── customers/
│   └── customers.parquet
├── merchants/
│   └── merchants.parquet
├── devices/
│   └── devices.parquet
├── transactions/
│   ├── year=2026/
│   │   ├── month=01/part-00000.parquet
│   │   ├── month=02/part-00000.parquet
│   │   └── ...
│   └── year=__HIVE_DEFAULT_PARTITION__/
│       └── month=__HIVE_DEFAULT_PARTITION__/part-00000.parquet
├── login_events/
│   └── year=2026/month=01/part-00000.parquet
│       ...
└── fraud_signals/
    └── fraud_signals.parquet
```

Dimensions are single files; facts are Hive-partitioned by event year and
month. This is the layout a Glue crawler expects, and it lets Athena prune whole
months by predicate instead of scanning the table.

`year` and `month` are **not** written into the files. They live in the path and
Glue re-attaches them as virtual columns. Duplicating them inside the data would
waste space and create a second copy that can disagree with the path once a
late-arriving event is re-dated.

Parquet is written through PyArrow with an **explicit schema** per dataset, so
column types stay identical across every chunk. Without one, a chunk in which
every `amount` happened to be whole would infer an integer column and fail to
merge with the rest. Compression is Snappy — the right default for
Athena/Spark, which favour split-friendly decompression speed over ratio.

CSV is written with forced UTF-8. Names come from Japanese, Korean and Arabic
locale pools, and the Windows default codepage (cp1252) cannot encode them.

---

## Reproducibility

```bash
python -m generator.main --seed 42    # same data, every time
```

A single global `random.seed(42)` is reproducible only until someone edits the
code: insert one extra RNG call in the customer generator and every downstream
draw shifts, so transactions change even though transaction logic did not.

Instead **every component derives its own generator** from the master seed plus
its own name:

```python
rng = derive_rng(42, "transactions")
```

Editing the customer generator therefore leaves transaction output identical,
which makes regressions attributable and lets tests pin one dataset at a time.
The name is folded in with BLAKE2b, not the built-in `hash()`, because `hash()`
on strings is salted per process (`PYTHONHASHSEED`) — which would make runs
irreproducible across invocations, the exact opposite of the goal.

### What `chunk_size` does and does not affect

`chunk_size` is part of the configuration, so the contract is "same config, same
seed, same data". Within that:

- **Chunk-invariant:** row count, the `transaction_id` set, each row's
  `customer_id` and `transaction_timestamp`, and all transaction defect
  placement. The (customer, timestamp) assignments are drawn once for the whole
  run before any chunking, and defect injection is keyed to the row ordinal.
- **Not chunk-invariant:** derived columns (`amount`, `merchant_id`,
  `device_id`, `country`, `status`, `channel`, `ip_address`) and login volume by
  a row or two. These come from sequential RNG draws inside each batch, so the
  order in which the generator consumes its stream depends on batch size.

Making the derived columns invariant too would mean ordinal-keying every draw in
the transaction factory, including replacing the lognormal with a Box-Muller
construction from paired uniforms. That is not worth the complexity for a
property outside the requirements — but if you need bit-identical output, keep
`chunk_size` fixed.

---

## Scaling strategy

| Scale | Command | Time | Output |
|---|---|---|---|
| Development, 20 | `--config generator/config/dev.yaml` | 1.0 s | ~40 KB |
| Small, 1,000 | `--transactions 1000` | 4.1 s | ~1 MB |
| Medium, 100,000 | `--scale 100000` | 13.8 s | ~15 MB |
| Large, 1,000,000 | `--scale 1000000 --format parquet` | 88.8 s | ~110 MB |
| Stress, 10,000,000 | `--scale 10000000 --format parquet --no-validate` | 802.7 s | 1.1 GB |

All measured on the development machine (Windows 11, Python 3.13). Nothing is
hard-coded — the same code path serves every scale.

Three techniques make this work:

1. **Vectorised NumPy for facts, Faker for dimensions.** Faker produces
   genuinely diverse locale-appropriate names but runs at ~20–50k calls/sec —
   fine for 1,000 customers, fatal for 10M transactions. Dimensions use Faker
   (via recombined per-locale name pools, ~0.1% of the call count); facts are
   pure array math, where realism comes from distributions and references rather
   than per-row text.

2. **Globally time-sorted chunked generation.** All timestamps are drawn up
   front (8 bytes each — 80 MB at 10M), sorted once, then split into chunks. The
   chunks are therefore globally time-ordered, which is what the behavioural
   detector needs, and each is written to its partition and freed. Peak memory
   tracks `chunk_size`, not total scale.

3. **A compact numeric projection for detection.** Detection needs
   per-customer history, which fights against time-chunked streaming. Rather
   than carrying mutable per-customer state, ~30 bytes per row (300 MB at 10M)
   is accumulated as chunks are written, then processed in one pass that sorts
   by customer and computes each signal with grouped array operations. A Python
   row loop would take minutes at 10M rows; this takes seconds.

### The 10M note on `--no-validate`

Validation reads the written files back — the only way to catch a writer bug,
and the files are what AWS will consume. At 10M transactions plus 20M logins,
loading that into pandas exhausts memory. `runtime.validation_sample` (default
1,000,000) caps how much is read and downgrades the count-reconciliation checks
to informational, but for the stress run `--no-validate` is cleaner. Validate at
1M, where all 42 checks pass, and treat the 10M run as a throughput test.

---

## Validation

Run automatically unless `--no-validate`. It reads the output back from disk and
checks:

- **Referential integrity** — every `transaction.customer_id`,
  `merchant_id`, `device_id` resolves; `device.customer_id` resolves; every
  `fraud_signal.transaction_id` resolves
- **Uniqueness** — dimension primary keys and `signal_id`
- **Temporal validity** — `signup_date <= transaction_timestamp`,
  `device.first_seen <= transaction_timestamp`, timestamps parseable and inside
  the window
- **Value validity** — `amount >= 0`, currency/country/status/channel/
  payment_method inside their domains
- **Fraud consistency** — every scenario produced rows, and each is detectable
  from behaviour alone at ≥25% recall; overall flag rate stays plausible

### Reconciling against deliberate defects

A naive "no nulls in `customer_id`" assertion would fail on every run, because
the injector puts them there on purpose. So each check compares observed
violations against the number the injector **reports having created**. A check
passes when they agree and fails when they do not — which is what lets it catch
a *real* bug while defects are switched on. `--no-data-quality` makes every
expectation zero and the checks become strict.

The tolerance allows slightly more violations than injected, for two reasons:
defects overlap (a row given a null key *and* a malformed timestamp counts in
both classes), and the duplicate injector runs last, so re-emitting an
already-corrupted row yields two violating rows from one injected defect.

Per-scenario recall is asserted rather than an aggregate, because an aggregate
can hide a scenario producing nothing detectable at all. Scenarios with fewer
than 10 transactions are reported as *unmeasurable* rather than failed — with
one transaction, recall can only be 0% or 100%.

---

## Testing

```bash
python -m pytest tests/ -q          # 100 tests, ~17 s
python -m pytest tests/ -q -k fraud
```

| File | Covers |
|---|---|
| `test_config.py` | Loading, unknown-key rejection, range validation, CLI overrides, `--scale` ratios |
| `test_sampling.py` | Temporal-constraint guarantees of both samplers, including at 1M candidates |
| `test_reproducibility.py` | Same seed → identical frames; component seed independence; pinned seed derivation |
| `test_relationships.py` | Referential integrity, temporal ordering, device/OS plausibility, currency↔country, non-routable IPs, no Indian locales |
| `test_fraud.py` | All five scenarios present and detectable; detector deliberately imperfect; travellers not flagged on geography alone; severity monotonicity |
| `test_data_quality.py` | Every defect class produced at rate and observable on disk; clean run pristine; fraud survives defects being off |
| `test_output.py` | Hive layout, partition/row agreement, schema stability, CSV↔Parquet agreement, UTF-8, chunk invariance, rerun idempotence |

Full generation runs are session-scoped fixtures, so the expensive part happens
once and every end-to-end assertion shares it.

---

## How this connects to AWS

**No AWS infrastructure exists in this repository.** Nothing below is built.
This is the intended downstream shape, and the generator's output has been
structured to fit it:

```text
Synthetic Data Generator  ← THIS REPOSITORY
        │
        ├── Batch (Parquet, Hive-partitioned)
        │        └─> S3 raw zone            aws s3 sync ../data s3://…/raw/
        └── Streaming events (future)
                 └─> Kinesis
        ▼
AWS Glue / PySpark   — dedupe, quarantine defects, conform types
        ▼
Data Quality + Transformation
        ▼
Silver / curated zone (S3)
        ▼
Glue Data Catalog  — crawler picks up year=/month= partitions directly
        ▼
Athena
        ▼
Gold / analytics zone
        ▼
Fraud & Risk Intelligence
```

What is already in place for that transition:

- **Partition layout** is Hive-standard, so a Glue crawler discovers `year` and
  `month` with no configuration.
- **Explicit Parquet schemas** mean every part file merges into one table.
- **Snappy compression** is split-friendly for Spark.
- **String fact timestamps** give the Glue job a genuine parsing-and-quarantine
  step instead of a pre-solved one.
- **Reported defect counts** give the pipeline exact expected quarantine totals
  to reconcile against.
- **Known fraud ground truth** makes it possible to measure a model rather than
  guess.
- **Chunked writing** means the generator can produce more data than fits in
  memory, which is the realistic upload case.

Uploading is a plain `aws s3 sync` of `../data` — the local tree is already the
S3 prefix layout. Streaming will reuse the same `TransactionFactory`, emitting
rows to Kinesis instead of batching them to Parquet.

---

## Design decisions

Choices where a reasonable alternative existed, and why this one was taken.

**Faker for dimensions, NumPy for facts.** One generation style would be
simpler to read but would either cap scale or make names bland. Split by table
size: realism per row matters for 1,000 customers, realism in aggregate matters
for 10M transactions.

**Per-component derived seeds over one global seed.** Costs a helper function;
buys attributable regressions and dataset-level test isolation.

**Two-phase fraud construction.** Scenarios are planned before devices are
built, so an account takeover can request a real attacker device row. The
alternative — reusing an existing device — would make ATO indistinguishable
from ordinary activity; pointing at a non-existent device would make it a
data-quality defect instead of a takeover.

**Detector separate from scenario engine.** More code than labelling rows
directly, but it is the only way to get an honest precision/recall number and
the only way the fraud stays genuinely *behavioural*.

**Defects injected after detection.** Guarantees signals never reference
corrupted rows, and keeps the two concerns independently measurable.

**Ordinal-keyed defect injection.** A sequential RNG would make `chunk_size` —
a memory knob — silently change which rows are corrupted. Keying on the row
ordinal makes injection a pure function of (seed, defect class, row).

**Fact timestamps as strings, dimension dates typed.** Only the columns that
actually get corrupted give up their type. Everything else stays properly typed
for Athena.

**Prefix-sum time-eligible sampling.** Rejection sampling degenerates near the
window start; per-row filtering is O(rows × customers). The prefix-sum approach
satisfies the constraint by construction at O(rows · log n).

**Single-level partitioning.** The original specification sketched
`transactions/transactions/year=…`. A single `transactions/year=…` level is what
Glue and Athena expect; the extra nesting would need explicit configuration for
no benefit.

**Six datasets, ground truth kept internal.** The specification defines six
outputs, so fraud labels are not written as a seventh. They are available
in-process for validation, and emitting them is a one-line change if a labelled
training set is wanted later.

### Constraints observed

No real personal information. No real payment card numbers — none at all. No
real or routable IP addresses (RFC 1918 private space only). No Indian name
locales (`en_IN` / `hi_IN` are excluded from the country table, and a test
enforces it). No hard-coded record counts. No AWS resources. No Redshift, no
Grafana. Dependencies limited to pandas, NumPy, PyArrow, PyYAML, Faker and
pytest.
