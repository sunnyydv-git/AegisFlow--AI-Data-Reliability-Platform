# Phase 0 — Repository Audit

**Status:** Audit complete; design baseline proposed. **AWS deployment:** none.
**Inspection date:** 2026-11-21 (workspace context).

## Executive summary

The repository is an uncommitted `master` branch with no configured remote. The synthetic generator is a substantial, documented local application, not a placeholder: it generates six related datasets, deterministic data-quality defects and behavior-based fraud signals, writes CSV/Parquet, and validates generated output. The platform around it is still design-only. No batch/S3 ingestion, Spark processing, quarantine pipeline, Gold datasets, streaming adapter, orchestration, AWS infrastructure, SQL analytics, CI workflow, or repository-root tests are implemented.

The generator source was preserved. Its own test suite has 100 tests. Invoking pytest from the repository root collects no tests because `pyproject.toml` points only at the empty root `tests/` directory. Invoking the generator suite from the root finds 99 passing tests and one failure: the shipped-config test uses paths relative to `synthetic_data/`. The documented invocation (`cd synthetic_data` then pytest) is the intended working directory and is being verified separately.

## Repository inventory

| Area | Observed contents and status |
|---|---|
| `synthetic_data/generator/` | Implemented configuration, profiles, six entity generators, fraud scenarios/signals, data-quality injectors, writers, validators and CLI orchestration. |
| `synthetic_data/tests/` | Seven test modules plus fixtures; generator suite is substantial. |
| `synthetic_data/README.md` | Detailed generator documentation: schemas, relationships, CLI, output layout, quality defects, validation, scaling and proposed AWS transition. |
| `data/dev/` | Existing small CSV and Parquet development outputs; generated data is ignored by `.gitignore`. `data/sample/` has only `.gitkeep`. |
| `ingestion/`, `processing/`, `data_quality/`, `orchestration/`, `infrastructure/`, `monitoring/`, `sql/` | Introductory README placeholders; no working platform code observed. |
| `docs/` | Architecture, data-model and decisions README placeholders. |
| `scripts/` | Directory exists but contains no tracked/source file. |
| root `tests/` | Directory exists but contains no test files. |
| root configuration | `pyproject.toml` contains project metadata and root-only pytest path; `.gitignore` excludes generated data, secrets, virtual environments, caches and build outputs. No lint/format/CI configuration observed. |

## Generator behavior confirmed from source

Generation order is customers and merchants, fraud scenario planning, devices, scenario transactions, ordinary transactions, login events, fraud-signal detection, then data-quality injection and output validation. Fraud labels are internal ground truth and are not emitted as a seventh dataset. Business fraud is represented by structurally valid behavior and signals; injected record defects are a separate concern applied afterward.

Configuration ships a small development profile (8 customers, 6 merchants, 12 devices, 20 target transactions, 30 login events) and a default profile (1,000 customers, 200 merchants, 1,500 devices, 10,000 target transactions, 20,000 login events). Targets can be exceeded by fraud bursts and duplicate injection. Default output is Snappy Parquet; transactions and login events are Hive-partitioned by year/month. Fact event timestamps are strings to retain malformed defect examples; dimensions and detected-signal timestamps use typed date/timestamp fields. The generator's own documentation describes output as local, not AWS-deployed.

## Dataset schemas and relationships

Schemas below are taken from `generator/output/writers.py`, not inferred from names or samples. Partition columns `year` and `month` are virtual path columns and are not file fields.

| Dataset | Fields (in file order) | Key relationships |
|---|---|---|
| customers | `customer_id`, `first_name`, `last_name`, `country`, `signup_date`, `account_type`, `risk_tier`, `age_group` | `customer_id` primary key; one customer has many devices, transactions and login events. |
| merchants | `merchant_id`, `merchant_name`, `country`, `category`, `merchant_risk`, `created_date` | `merchant_id` primary key; one merchant has many transactions. |
| devices | `device_id`, `customer_id`, `device_type`, `operating_system`, `browser`, `first_seen`, `trusted` | `device_id` primary key; `customer_id` references customers. |
| transactions | `transaction_id`, `customer_id`, `merchant_id`, `device_id`, `transaction_timestamp`, `amount`, `currency`, `payment_method`, `country`, `status`, `channel`, `ip_address` | `transaction_id` intended key; three foreign keys to customer, merchant and device. Duplicate defect intentionally violates uniqueness. |
| login_events | `event_id`, `customer_id`, `device_id`, `event_timestamp`, `country`, `ip_address`, `login_status`, `authentication_method` | `event_id` intended key; customer and device references. |
| fraud_signals | `signal_id`, `transaction_id`, `signal_type`, `signal_value`, `severity`, `detected_at` | `signal_id` primary key; `transaction_id` references transactions. |

Both facts and dimensions contain identifiers as strings. Transactions' `amount` is float64 in the current file contract. This is suitable for a synthetic demonstration, but a money-safe decimal representation is an explicit Silver contract decision to settle before implementing financial aggregates. Do not silently change the source generator contract.

## Defect and fraud model

Configured transaction defects include duplicate IDs, null identifiers, invalid amounts/currency/country, orphan foreign keys, and late/malformed/future timestamps. Login defects include duplicate event IDs, null/orphan identifiers and timestamp defects. The injector reports namespaced counts; output validators reconcile expected and observed defects. Defects are deterministic from seed and row ordinal according to generator documentation. Fraud scenarios include card testing, account takeover, impossible travel, spending spike and merchant anomaly. Signals include new device/country, high amount, rapid transactions, velocity spike, impossible travel, multiple failed logins and unusual merchant.

## Dependencies and local setup

`synthetic_data/requirements.txt` declares pandas, NumPy, PyArrow, PyYAML, Faker and pytest. The root project metadata declares Python >=3.10 and has no runtime dependencies. A `.venv` exists locally but is ignored. Avoid adopting a second dependency manager until root packaging and CI scope are decided.

## Git and generated files

`git status` reports no commits on branch `master`; all project files are untracked. There is no remote. The git command also reported inability to read the user's global ignore file; this did not prevent repository status inspection. No commit or push was made. Generated development CSV/Parquet outputs exist locally and are excluded by ignore rules. Before a first commit, inspect ignore behavior and ensure only curated tiny samples are added.

## Verification record

| Command/context | Result |
|---|---|
| `.venv\Scripts\python.exe -m pytest -q` from repository root | Exit 1, `no tests ran`; root `testpaths` excludes nested generator tests. |
| `.venv\Scripts\python.exe -m pytest synthetic_data\tests -q` from repository root | At time of audit: 99 passed, 1 failed in 60.57s. Failure: `test_shipped_configs_are_valid` resolves `generator/config/...` relative to current working directory, so it fails from repository root. |
| `..\.venv\Scripts\python.exe -m pytest tests -q` from `synthetic_data/` | Exit 0, **100 passed in 55.26s**. This is the working documented invocation. |

No AWS commands or resources were used. No generator implementation was changed.

### Foundation follow-up (2026-11-21)

The repository-root test configuration was updated to target `synthetic_data/tests` and add `synthetic_data` to pytest's import path. The shipped-config test now resolves its YAML paths relative to the test file, so it works independently of the caller's working directory. Verification from the repository root: `.venv\Scripts\python.exe -m pytest -q` — **100 passed in 44.37s**. The earlier root discovery failure is resolved; the original Phase 0 run record above remains as historical evidence.

Source-to-Silver decisions were recorded in `docs/data-model/source-to-silver-contracts.md`. They are proposed contracts and have not yet been implemented or validated against a Spark engine.

## Findings and recommended next actions

1. Make test invocation unambiguous at repository root in a later foundation milestone, while preserving a working documented standalone generator invocation.
2. Add exact contracts and local source-to-target rules before building pipeline code; explicitly distinguish fraud truth from quality rejection.
3. Treat S3 object layout and reprocessing semantics as append-only batch boundaries; duplicates must be handled explicitly, never assumed away.
4. Validate required Glue/Iceberg/Athena behavior against a low-cost, disposable AWS proof before selecting Iceberg for implemented tables. Until then, keep the table format a documented decision and use local Parquet tests.
5. Keep the initial AWS path minimal: one S3 bucket, on-demand Glue, Athena workgroup with explicit result location, short CloudWatch retention and an initial $20 monthly review threshold. A budget alert is notification, not a hard spending cap.

## Proposed minimal repository evolution

Keep the current directories. Add modules only as each milestone is implemented: batch ingestion in `ingestion/batch/`, shared transformation code under `processing/`, reusable rules and quarantine under `data_quality/`, orchestration definitions under `orchestration/`, AWS templates/policies under `infrastructure/`, and executable SQL under `sql/`. Add root-level tests incrementally. No wholesale folder recreation is needed.
