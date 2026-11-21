# Source-to-Silver Contract Decisions

**Status:** Implemented locally in `processing/silver/transform.py`; rules are unit-tested with local PySpark. AWS Glue execution and S3 Silver publication remain pending. Source field names and defects are confirmed from the generator.

## Shared processing envelope

Keep Bronze files unchanged. Add processing metadata in Silver/quarantine outputs:

| Field | Contract |
|---|---|
| `source_dataset` | One of the six source dataset names. |
| `source_uri` | Local relative path or S3 URI for the original file/object. |
| `batch_id` | Caller-supplied stable ID; never generated silently by a retry. |
| `ingested_at` | UTC timestamp assigned at first accepted ingestion and retained on replay. |
| `source_row_id` | SHA-256 locator derived from source URI, canonical source payload, and rank among byte-identical rows. Identical duplicate instances get stable distinct locator values as a set; their physical ordering is immaterial because their payloads match. |
| `rejection_reasons` | Quarantine-only array of stable rule codes, sorted consistently; one rejected output row per source row regardless of number of failures. |

`source_uri + source_row_id` identifies lineage. `batch_id` groups a reprocessable unit but does not replace row identity. When a Spark DataFrame is read from multiple files, lineage uses Spark's `input_file_name()` to keep the file component. Callers should only pass a fixed `source_uris[dataset]` value for a single-file dataset. For exact duplicate rows, there is no semantic distinction between the physical instances; locator ranks distinguish them without relying on partition-dependent Spark row numbers.

## Canonical type and parsing rules

- Keep source identifiers and categorical codes as strings; do not infer numeric IDs.
- Parse `transaction_timestamp` and `event_timestamp` from source strings to UTC timestamps. Require an explicit timezone policy: current generator emits naive timestamps; interpret those as UTC for this synthetic project and mark the assumption in metadata. Parse failures and dates outside the accepted event window are rejected with distinct codes. Do not invent timestamps or route malformed times to a default date.
- Keep dimension dates as dates and device/signal timestamps as timestamps.
- Convert `transactions.amount` from its source float64 value to `decimal(18,2)` using decimal-safe conversion from the source's shortest decimal representation, with explicit HALF_UP rounding to cents. Generator source rounds valid monetary values to currency precision; duplicate defects can drift amounts and are also rounded to cents. Preserve the original Bronze float. Reject non-finite, negative, and zero values: the injector deliberately creates both negative and zero amounts as invalid examples.
- Preserve `currency` as the original valid ISO-like code. Do not convert to a base currency: no exchange-rate source exists. Gold monetary totals must group by currency.
- Normalize field names only where source names are not already canonical; do not rename the existing snake_case fields.

## Record acceptance and rule precedence

Validate all applicable rules and collect every failure reason; output a single quarantine row containing the original values and ordered reason codes. Do not stop at the first failed check. Structural read failures (unreadable object or incompatible physical schema) fail the batch and are not represented as fabricated row-level rejects.

### Dimensions

| Dataset | Required validations |
|---|---|
| customers | Non-null/non-empty unique `customer_id`; valid domain values for categorical columns; parseable `signup_date`. |
| merchants | Non-null/non-empty unique `merchant_id`; valid category/risk domains; parseable `created_date`. |
| devices | Non-null/non-empty unique `device_id`; non-null `customer_id` referencing an accepted customer; valid device/OS/browser combinations; parseable `first_seen`; non-null boolean `trusted`. |

### Facts and signal table

| Dataset | Required validations |
|---|---|
| transactions | Non-null `transaction_id`, `customer_id`, `merchant_id`, `device_id`; valid timestamp, amount, currency, payment method, country, status and channel; customer, merchant and device references resolve to accepted dimensions. |
| login_events | Non-null `event_id`, customer/device IDs; valid timestamp, country, login status and authentication method; customer/device references resolve. |
| fraud_signals | Non-null unique `signal_id`; non-null `transaction_id` resolving to an accepted transaction; known signal type/severity; finite signal value; parseable `detected_at`. |

Business fraud is not a rejection reason. A valid transaction associated with a fraud signal remains Silver data. If a referenced parent row is rejected, dependent child rows fail referential integrity and are quarantined with a dataset-specific missing-reference code.

## Duplicates and idempotency

- In-batch duplicate keys are evaluated after schema/type checks and before referential checks. For `transaction_id` and `event_id`, select a canonical row deterministically by: (1) valid event timestamp before invalid, (2) earliest event timestamp, (3) lexicographically smallest stable `source_uri + source_row_id`. Quarantine all remaining rows with `DUPLICATE_KEY` and include the winning source row ID in diagnostic metadata.
- This rule intentionally does not reconcile conflicting duplicate payloads. Preserve all losers in quarantine; never silently sum or merge duplicate amounts.
- Dimension keys and `signal_id` are also unique. Use the same deterministic tie-break and quarantine losers.
- Same-batch replay must replace or transactionally publish the deterministic batch output, not append it. For a first local implementation, publish under a batch-specific output path and write a completion manifest last. Readers consume only batches with a valid completion manifest.
- Cross-batch key conflicts are unresolved without a persistent state/table policy. Initial Silver reads should be scoped to a batch; do not claim global exactly-once or global uniqueness.

## Quality metrics

Emit per dataset and batch: input rows, structurally readable rows, accepted rows, quarantined rows, duplicate losers, parse failures, null/required failures, range/domain failures, referential failures, and output counts. Row metrics reconcile as `readable_input = accepted + quarantined`; multiple reason counts may sum to more than quarantined rows. A batch with source row loss or metric imbalance fails publication.

## Source-to-target mapping

| Source | Bronze | Silver output | Initial Gold candidates |
|---|---|---|---|
| customers | Immutable original columns and files | Typed customer dimension plus lineage | Customer risk/activity summary |
| merchants | Immutable original columns and files | Typed merchant dimension plus lineage | Merchant volume/risk summary |
| devices | Immutable original columns and files | Validated device dimension plus lineage | Device usage/risk indicators |
| transactions | Immutable source strings and partition paths | UTC event timestamp, decimal amount, resolved references, lineage | Daily transaction totals by currency; velocity metrics |
| login_events | Immutable source strings and partition paths | UTC event timestamp, validated auth fields, lineage | Failed-login and login behavior metrics |
| fraud_signals | Immutable typed signal records | Validated signal table with lineage | Signal counts/severity trends |

Initial Gold view definitions are implemented as Athena SQL under `sql/gold/`; no source field beyond the documented generator schema is assumed.
