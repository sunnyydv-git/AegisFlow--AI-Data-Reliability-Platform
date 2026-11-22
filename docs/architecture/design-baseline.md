# AegisFlow Design Baseline

**Status:** Architecture and AWS behavior remain unverified. Local batch ingestion, PySpark Silver transformations, Glue publication driver, orchestration artifacts, and initial Athena Gold view SQL are implemented; AWS execution and publication are pending.

## Charter and requirements summary

AegisFlow is a cost-conscious data engineering portfolio for fictional payment processor AegisPay. It will ingest synthetic batch and event data, retain raw records, validate and quarantine malformed records, standardize trusted data, derive risk analytics, and expose SQL analysis. It is not an authorization engine or trained fraud model.

### Scope

- Six existing generator datasets and their actual schemas.
- Local-first batch ingestion and transformations, then S3/Glue/Athena execution.
- A bounded Kinesis demonstration only after the batch path is stable.
- Quality reporting, orchestration, monitoring, security guidance, CI and cleanup instructions.

### Exclusions and assumptions

- AWS region: `ap-south-1`; AWS operations belong to the human developer.
- No Redshift, Grafana, Terraform, Kafka cluster, or continuously running compute.
- No real card data or PII; synthetic generator remains authoritative for upstream schemas.
- Start with Parquet for raw files. Iceberg remains a candidate for curated tables pending compatibility and cost validation in the target Glue/Athena environment.
- Keep a single primary orchestrator: Step Functions for cross-service workflows; avoid a parallel Glue Workflow unless a concrete use case makes it simpler.

### Functional requirements

1. Accept a bounded local or S3 batch and record batch identity, source and arrival time.
2. Preserve the source payload in Bronze and retain malformed source values.
3. Validate schemas/types, required values, keys, ranges, timestamps and references.
4. Produce accepted Silver records and rejected records with stable reason codes and source/batch lineage.
5. Deduplicate deterministically with a documented key and tie-break rule.
6. Build Gold aggregates from Silver, with SQL definitions and known limitations.
7. Support replay of a batch without duplicate curated output.
8. Report row counts, rejection reasons, processing status and duration.

### Non-functional requirements and success criteria

- Local tests run without AWS credentials; core logic is separable from AWS adapters.
- Reprocessing the same batch is safe and observable.
- All six source schemas, keys and relationships are documented from generator code.
- No secrets or generated bulk data enter Git.
- AWS resources are on-demand, region-scoped, least-privilege and removable.
- Before claiming AWS capability, execute and capture evidence for batch, quarantine, Silver/Gold, Athena query, bounded stream, workflow failure/retry and cleanup.

## Logical system context

```mermaid
flowchart LR
  Gen[Existing synthetic generator] --> Batch[Batch files: CSV / Parquet]
  Gen --> Event[Future bounded event producer]
  Batch --> S3B[(S3 Bronze / raw)]
  Event --> Kin[Kinesis Data Streams]
  Kin --> S3B
  S3B --> Glue[AWS Glue + PySpark]
  Glue --> S3S[(S3 Silver)]
  Glue --> Q[(S3 quarantine)]
  S3S --> Gold[(S3 Gold)]
  Gold --> Athena[Amazon Athena]
  Athena --> Analyst[Risk analytics]
  SFN[Step Functions] --> Glue
  EB[EventBridge] --> SFN
  CW[CloudWatch] -. logs / metrics / alarms .-> Glue
```

## Batch workflow proposal

```mermaid
sequenceDiagram
  participant Dev as Developer / generator
  participant S3 as S3 Bronze
  participant SF as Step Functions
  participant G as Glue PySpark
  participant Q as Quarantine
  participant S as Silver / Gold
  participant A as Athena
  Dev->>S3: Upload immutable batch under source and batch_id
  Dev->>SF: Start execution with batch_id (or scheduled trigger)
  SF->>G: Validate and transform bounded input
  G->>Q: Write rejected rows + reason codes + lineage
  G->>S: Write accepted Silver, then Gold outputs
  G-->>SF: Counts, locations, quality status
  SF-->>Dev: Success or categorized failure
  A->>S: Query catalogued curated tables
```

## Streaming workflow proposal and current implementation

```mermaid
flowchart LR
  Producer[Bounded Parquet event producer] --> K[Kinesis Data Streams]
  K --> Consumer[Lambda event-source mapping]
  Consumer --> Validate[Validate event envelope and stable event ID]
  Validate -->|valid| Raw[(S3 event JSON Lines)]
  Validate -->|invalid| Bad[(S3 quarantine JSON Lines)]
  Raw --> Silver[Read accepted events into source-shaped Spark frames]
  Dimensions[(Accepted dimension snapshots)] --> Silver
  Silver --> Quality[Existing Silver quality and quarantine rules]
  Consumer -. checkpoint after successful handler .-> K
  Consumer -. errors, throttles and iterator age .-> CW[CloudWatch]
```

`ingestion.streaming` implements the bounded producer, stable event envelope,
and Lambda consumer for transaction, login, and fraud-signal rows. The consumer
validates envelopes, writes valid/quarantined JSON Lines to deterministic S3
keys, and publishes checksummed batch manifests last. A CloudFormation template
defines one provisioned Kinesis shard, the Lambda role/function/event mapping,
short log retention, and error/lag alarms. These resources are code only; AWS
deployment and verification remain pending. The local Silver adapter reads
published event objects and applies existing Spark schema contracts; direct
Glue/Step Functions orchestration and AWS end-to-end verification remain
pending.

Prefer a temporary Kinesis stream and a finite demonstration run. A continuously running consumer is not part of the initial cost baseline. The consumer design must document at-least-once delivery and use a stable event identifier for duplicate handling; do not claim exactly-once delivery across Kinesis and S3.

## Batch orchestration implementation

```mermaid
stateDiagram-v2
  [*] --> ValidateInput
  ValidateInput --> InvalidInput: missing or malformed fields
  ValidateInput --> RunSilverJob: batch ID and S3 manifest URI present
  RunSilverJob --> RunSilverJob: selected transient errors; bounded retries
  RunSilverJob --> ReturnSuccess: Glue job succeeds
  RunSilverJob --> GlueJobFailed: permanent failure, exhausted retries, or timeout
  ReturnSuccess --> [*]
  InvalidInput --> [*]
  GlueJobFailed --> [*]
```

`orchestration/state-machine.asl.json` implements the bounded batch path above:
it validates required input fields, starts the named Glue job with `.sync`,
retries selected transient errors, and returns terminal success/failure. The
CloudFormation artifact also configures execution logs and failure/timeout
alarms. EventBridge scheduling remains deferred until the Glue job's
idempotent publication behavior is verified in AWS. AWS deployment and runtime
verification are pending. Lambda remains optional for small event tasks only.

## Security boundary proposal

```mermaid
flowchart TB
  Dev[Developer role] -->|upload / start permitted runs| S3[(S3 data bucket)]
  Dev --> SF[Step Functions]
  SF -->|start job, read status| GlueRole[Glue execution role]
  GlueRole -->|read only| Bronze[(Bronze prefixes)]
  GlueRole -->|write only| Curated[(Silver / quarantine / Gold prefixes)]
  GlueRole --> Catalog[Glue Catalog]
  GlueRole --> Logs[CloudWatch Logs]
  AthenaRole[Athena query role] -->|read curated| Curated
  AthenaRole --> Results[(Athena results prefix)]
```

This is a logical least-privilege boundary, not an IAM policy or proof of access. Exact bucket, role and KMS permissions must be validated by the human AWS owner before deployment. Block public access and do not use repository-stored credentials.

## CI/CD implementation

```mermaid
flowchart LR
  PR[Pull request] --> Actions[GitHub Actions]
  Actions --> Tests[Unit and contract tests]
  Actions --> Quality[Lint / format / dependency checks]
  Tests --> Gate{All checks pass?}
  Quality --> Gate
  Gate -->|yes, approved deployment| OIDC[GitHub OIDC token]
  OIDC --> Role[Scoped AWS role]
  Role --> Deploy[Deploy reviewed artifacts]
  Gate -->|no| Fail[Block merge]
```

The CI checks are configured; the OIDC/deployment path in this diagram remains a future gated stage. No AWS OIDC trust or deployment job is configured.

## Proposed storage layout

```text
s3://<bucket>/bronze/source=<dataset>/ingest_date=YYYY-MM-DD/batch_id=<id>/...
s3://<bucket>/silver/<dataset>/...
s3://<bucket>/quarantine/<dataset>/batch_id=<id>/...
s3://<bucket>/gold/<subject>/...
s3://<bucket>/athena-results/<workgroup>/...
```

Bronze is immutable source history. Silver/Gold publication must use batch-scoped deterministic output locations and explicit overwrite/replacement semantics so retries do not append duplicates. Partition choice for curated tables will follow query patterns and measured file sizes; do not partition by high-cardinality IDs. Tiny local development files should not be used to make production file-size claims.

## Silver and quarantine contract proposal

For each source record, preserve source dataset, source object/path, batch ID, ingestion timestamp and a stable source row identifier. Evaluate rules without mutating Bronze. Emit one accepted row when all blocking rules pass; otherwise emit the original payload plus a list of stable rejection codes. Quality metrics include input, accepted, rejected, duplicate, and per-rule counts. Whether a row with several failures appears once with multiple reasons is recommended; settle this as a rule contract before implementation.

Fraud signals remain valid behavioral observations and should flow through quality checks like other records. Fraud labels are not equivalent to quarantine status. For duplicate transactions, use `transaction_id`; keep one row per key per batch using a deterministic ordering (source event time, then stable source row ID), and report duplicate counts. Cross-batch conflict handling needs a persisted state/table policy before incremental production use.

## Orchestration and failure strategy

Use Step Functions as the proposed primary cross-service coordinator: validate input, start Glue, inspect job result, and publish a terminal batch status. Retry transient service throttling and temporary failures with bounded exponential backoff; do not retry deterministic schema or data errors blindly. Preserve failed batch inputs and execution identifiers for replay. EventBridge is only a schedule/trigger. Lambda is reserved for small event tasks, not bulk transformation.

## Security, monitoring and cost baseline

- S3 public access blocked; encryption at rest enabled; TLS in transit; separate bucket/prefix permissions by role. Use SSE-S3 initially unless key ownership/audit requirements justify KMS costs and policy complexity.
- Glue execution role can read Bronze and write only designated curated prefixes, logs and catalog metadata. Human deployment role is separate. No static credentials in code or Git.
- CloudWatch logs with short retention (initial proposal: 7 days), batch metrics and failure alarms. Configure S3 lifecycle for disposable demonstration data and explicit Athena result cleanup.
- Start with a $20 monthly review threshold in AWS Budgets/Cost Explorer, subject to credit expiry and project duration. Budget alerts do not prevent charges or impose a hard cap.
- Glue runs on demand with the smallest suitable worker count; shut down/delete Kinesis after demonstrations. Avoid NAT gateways, always-on clusters and unnecessary VPC infrastructure.

## Apache Iceberg decision gate

Iceberg may provide atomic table updates, schema evolution and snapshot/time-travel behavior useful for curated data, but introduces catalog, compaction, maintenance and engine-compatibility work. First implement/test local Parquet contracts. Then verify supported Glue version, Spark/Iceberg runtime configuration, Glue Catalog integration, Athena engine support and required write/update operations in `ap-south-1`. Keep plain Parquet if this adds cost or operational burden beyond the project's demonstrated need.

## CI checks and deployment boundary

`.github/workflows/ci.yml` runs package setup, Python/AWS-definition syntax checks,
and the repository test suite on pull requests to `main` or manual dispatch. It
has read-only repository permissions and no AWS credentials. The workflow does
not deploy; AWS OIDC and a separately reviewed deployment stage remain future
work.

## Implementation roadmap

| Milestone | Deliverable | Status |
|---|---|---|
| 0 — audit | Actual repository, generator, data and Git state; test baseline | Audit documented; generator untouched |
| 1 — foundation | Requirements/contracts, root test discovery, style/logging/config decisions | Root test discovery and contracts documented |
| 2 — batch/Bronze | Local batch manifest and S3 adapter with handoff | Implemented and locally tested; AWS pending |
| 3 — quality/Silver | Six dataset validations, deterministic dedup, quarantine | Transformations, Glue driver, marker-gated Catalog registration, and S3 publication implemented locally; AWS execution pending |
| 4 - Gold/SQL | Risk summaries, Athena SQL and table-format decision | Four Athena view definitions implemented locally; Athena verification pending |
| 5 — orchestration/observability | Step Functions, bounded retries, CloudWatch metrics | ASL, CloudFormation, workflow/stream alarms, and post-publication Silver EMF quality metrics implemented locally; AWS deployment pending |
| 6 - streaming | Temporary Kinesis demo, replay and cleanup | Producer, Lambda S3 consumer, CloudFormation stack, manifest-to-Spark Silver adapter and local tests implemented; AWS deployment and end-to-end verification pending |
| 7 - CI/CD and verification | GitHub Actions, evidence-based end-to-end report | Push/PR/manual checks now include Ruff lint/format, dependency consistency and vulnerability audit, AWS-definition validation, and tests; hosted run and AWS end-to-end evidence pending |

## Initial risk register

| Risk | Impact | Mitigation |
|---|---|---|
| Root pytest ignores nested tests and generator test assumes its own working directory | CI may pass with zero tests or fail depending on invocation | Normalize discovery and path handling in foundation milestone; assert nonzero collection. |
| Iceberg behavior differs across Glue/Athena versions | Curated writes or queries fail | Validate compatibility in a disposable low-cost proof before committing to format. |
| Tiny development output misleads partition/file-size decisions | Poor Athena performance/cost | Treat dev data as functional fixtures; assess at controlled scale before tuning. |
| Fraud truth and injected defects are conflated | Invalid analytics and incorrect quarantine counts | Separate semantic fraud signals from record-quality acceptance rules and metrics. |
| Duplicate keys appear through intentional injection and replay | Double counting | Explicit batch identity, deterministic dedup and idempotent publication. |
| AWS credit can be consumed unexpectedly | Budget overrun | Budgets/Cost Explorer alerts, on-demand resources, lifecycle and cleanup runbooks; alert is not a cap. |
| Currency amounts use float64 | Monetary aggregates can have rounding artifacts | Define decimal conversion in Silver; retain original Bronze value and test rounding policy. |

## Questions to resolve before dependent implementation

No decision is blocking the audit or proposed logical architecture. Before a production-facing schema contract is implemented, confirm the preferred currency normalization policy: preserve source transaction currency and aggregate by `(currency, time)` or convert to a base currency with an explicit synthetic exchange-rate table. The first option is the recommended initial scope because the current generator has currency values but no exchange-rate dataset.
