# AegisFlow

AegisFlow is a production-oriented data engineering project for a global payments fraud and risk intelligence platform.

## Current state

Synthetic data generation is already implemented in [`synthetic_data/`](synthetic_data/). It was integrated from the existing sibling copy while preserving that original copy and all of its generated data. The generator source, test suite, and declared dependencies are included; generated datasets remain outside version control.

To install its dependencies and run the small development configuration or tests, follow the quick-start commands in [`synthetic_data/README.md`](synthetic_data/README.md) from the repository root.

The Phase 0 inspection and evidence-based design baseline are in [`docs/phase-0-repository-audit.md`](docs/phase-0-repository-audit.md), [`docs/architecture/design-baseline.md`](docs/architecture/design-baseline.md), and [`docs/data-model/data-dictionary.md`](docs/data-model/data-dictionary.md). Platform components described there are proposed; no AWS services are deployed.

The latest local test results, platform limitations, and remaining hosted-CI/AWS evidence gates are tracked in [`docs/runbooks/final-verification-report.md`](docs/runbooks/final-verification-report.md).

The protected AWS deployment approach, including GitHub OIDC trust and human-reviewed CloudFormation change sets, is documented in [`docs/runbooks/github-oidc-deployment.md`](docs/runbooks/github-oidc-deployment.md). No AWS deployment job or credentials are configured.

The root pytest configuration targets the generator and platform tests. Run it from the repository root with `python -m pytest -q`. Silver typing, validation, deterministic deduplication, and lineage rules are implemented locally in [`processing/silver/`](processing/silver/) and documented in [`docs/data-model/source-to-silver-contracts.md`](docs/data-model/source-to-silver-contracts.md).

Local Parquet batch staging and an optional S3 uploader are implemented in [`ingestion/batch/`](ingestion/batch/). Their tests use temporary files and a fake S3 client. AWS upload has not been run or deployed; see [`ingestion/README.md`](ingestion/README.md) for commands and the human-operated AWS handoff.

PySpark Silver transformations, a Glue driver, attempt-scoped Silver/quarantine S3 publication, and a local end-to-end batch runner are implemented in [`processing/`](processing/). Glue execution and output verification remain pending; see [`processing/README.md`](processing/README.md).

Initial Athena Gold view definitions for daily transactions, merchant activity, login security, and fraud signal trends are in [`sql/gold/`](sql/gold/). They assume Silver tables are registered in `aegisflow_silver`; no Athena database, tables, or views have been deployed.

A Standard Step Functions definition and CloudFormation template for bounded Glue orchestration, execution logs, and failure/timeout alarms are in [`orchestration/`](orchestration/) and [`infrastructure/orchestration-monitoring.yaml`](infrastructure/orchestration-monitoring.yaml). The workflow supports both Parquet Bronze batches and optional Lambda stream markers, using the Bronze manifest for dimension snapshots. It requires deployed AWS resources; this repository has not deployed or run it. See [`monitoring/README.md`](monitoring/README.md) for signal coverage and response steps. A bounded Parquet-to-Kinesis producer, Lambda-to-S3 stream landing handler, and optional one-shard consumer stack are implemented in [`ingestion/streaming/`](ingestion/streaming/) and [`infrastructure/streaming-consumer.yaml`](infrastructure/streaming-consumer.yaml). No stream or Lambda resources have been deployed; see [`docs/runbooks/aws-console-handoff.md`](docs/runbooks/aws-console-handoff.md).

Push-to-main, pull-request, and manual CI checks are configured in [`.github/workflows/ci.yml`](.github/workflows/ci.yml). The workflow checks Python lint/format, installed dependencies, known dependency vulnerabilities, Python/AWS-definition syntax, and the repository test suite. Pushes trigger hosted runs, but their status could not be retrieved from this environment; check [GitHub Actions](https://github.com/sunnyydv-git/AegisFlow--AI-Data-Reliability-Platform/actions). The workflow has no AWS deployment step.

## Intended future architecture

```text
Synthetic Data
      ↓
Batch / Streaming
      ↓
S3
      ↓
Glue / PySpark
      ↓
Data Quality
      ↓
Silver
      ↓
Glue Data Catalog
      ↓
Athena
      ↓
Gold
      ↓
Risk Analytics
      ↓
ML/AI
```

This diagram is conceptual: local processing code and AWS deployment templates exist, but no AWS resources have been deployed and the end-to-end AWS data flow has not been verified.

## Repository areas

- `synthetic_data/`: existing synthetic data generator, configuration, tests, documentation, and dependencies.
- `data/`: generated datasets; only tiny samples belong in Git under `data/sample/`.
- `ingestion/`: manifest-backed local/S3 batch staging and bounded Kinesis producer/consumer.
- `processing/`: six Silver transformations, Glue publisher, stream adapter, local E2E runner, and Athena Gold SQL in `sql/`.
- `orchestration/`, `infrastructure/`, and `monitoring/`: Step Functions and CloudFormation artifacts, operational signals, and AWS handoffs; deployment is pending.
- `data_quality/`: reserved folder; reusable quality rules currently live with `processing/silver/`.
- `docs/`: repository audit, architecture baseline, data dictionary/contracts, and local/AWS runbooks.
- `scripts/`: developer and operational utilities.
- `tests/`: repository-level tests.
