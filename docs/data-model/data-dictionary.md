# Source Data Dictionary

**Status:** Source contract extracted from `synthetic_data/generator/output/writers.py`; Silver contract is implemented locally in `processing/silver/`. Initial Gold view SQL is in `sql/gold/`. No AWS catalog or views have been deployed.

Partition values `year` and `month` are encoded in paths for transactions and login events, not in the Parquet files. All field names and physical types below reflect the explicit Arrow writer schemas.

| Dataset | Field | Physical type | Meaning / notes |
|---|---|---|---|
| customers | `customer_id` | string | Customer identifier; primary key. |
| customers | `first_name` | string | Synthetic first name. |
| customers | `last_name` | string | Synthetic last name. |
| customers | `country` | string | Customer home country code. |
| customers | `signup_date` | date32 | Signup date. |
| customers | `account_type` | string | Generated account category. |
| customers | `risk_tier` | string | Generated customer risk tier; not a fraud label. |
| customers | `age_group` | string | Synthetic age band. |
| merchants | `merchant_id` | string | Merchant identifier; primary key. |
| merchants | `merchant_name` | string | Synthetic merchant display name. |
| merchants | `country` | string | Merchant country code. |
| merchants | `category` | string | Merchant category. |
| merchants | `merchant_risk` | string | Generated merchant risk category. |
| merchants | `created_date` | date32 | Merchant creation date. |
| devices | `device_id` | string | Device identifier; primary key. |
| devices | `customer_id` | string | Owning customer; foreign key to customers. |
| devices | `device_type` | string | Device class. |
| devices | `operating_system` | string | Device operating system. |
| devices | `browser` | string | Browser family. |
| devices | `first_seen` | timestamp[s] | First observed device timestamp. |
| devices | `trusted` | bool | Generated trusted-device indicator. |
| transactions | `transaction_id` | string | Transaction identifier; intended key, deliberately duplicated by defect injection. |
| transactions | `customer_id` | string | Customer reference. |
| transactions | `merchant_id` | string | Merchant reference. |
| transactions | `device_id` | string | Device reference. |
| transactions | `transaction_timestamp` | string | Event time text; deliberately string to preserve malformed timestamp defects. |
| transactions | `amount` | float64 | Synthetic transaction amount; convert to decimal under a defined Silver policy before monetary aggregation. |
| transactions | `currency` | string | Currency code. |
| transactions | `payment_method` | string | Payment method category. |
| transactions | `country` | string | Transaction country code; may be deliberately invalid. |
| transactions | `status` | string | Transaction status. |
| transactions | `channel` | string | Transaction channel. |
| transactions | `ip_address` | string | Generated private-network IP address. |
| login_events | `event_id` | string | Login event identifier; intentionally duplicated by defect injection. |
| login_events | `customer_id` | string | Customer reference. |
| login_events | `device_id` | string | Device reference. |
| login_events | `event_timestamp` | string | Event time text, including possible malformed/late examples. |
| login_events | `country` | string | Login country code. |
| login_events | `ip_address` | string | Generated private-network IP address. |
| login_events | `login_status` | string | Login outcome. |
| login_events | `authentication_method` | string | Authentication method. |
| fraud_signals | `signal_id` | string | Signal identifier; primary key. |
| fraud_signals | `transaction_id` | string | Referenced transaction identifier. |
| fraud_signals | `signal_type` | string | Behavioral signal type. |
| fraud_signals | `signal_value` | float64 | Numeric signal strength/value. |
| fraud_signals | `severity` | string | Signal severity category. |
| fraud_signals | `detected_at` | timestamp[s] | Signal detection timestamp. |

## Entity relationships

```mermaid
erDiagram
  CUSTOMERS ||--o{ DEVICES : owns
  CUSTOMERS ||--o{ TRANSACTIONS : makes
  MERCHANTS ||--o{ TRANSACTIONS : receives
  DEVICES ||--o{ TRANSACTIONS : used_for
  CUSTOMERS ||--o{ LOGIN_EVENTS : authenticates
  DEVICES ||--o{ LOGIN_EVENTS : used_for
  TRANSACTIONS ||--o{ FRAUD_SIGNALS : evaluated_as
```

These are generator relationships, not a claim that every source row is clean. Orphan and null foreign keys are deliberately injected in fact tables and must be represented in the quality/quarantine contract.

## Existing generation and quality semantics

- Target counts come from YAML config; fraud bursts and duplicate injection can increase final fact counts.
- `transactions` and `login_events` use event year/month Hive paths. Malformed timestamps can route to Hive default partition paths.
- `fraud_signals` are detector outputs. Scenario ground-truth labels are held in memory and are not a generated seventh file.
- The validator compares selected violations against injector-reported defect counts; this is generator self-validation, not the future platform's independent quality framework.
