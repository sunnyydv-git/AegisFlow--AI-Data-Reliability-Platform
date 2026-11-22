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
  Glue --> S3S[(S3 Silver / quarantine)]
  Glue --> Q[(S3 quarantine)]
  S3S --> Athena[Amazon Athena Gold views]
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
  G->>S: Write accepted Silver and register Catalog partitions
  G->>S: Publish success marker last
  G-->>SF: Counts, locations, quality status
  SF-->>Dev: Success or categorized failure
  A->>S: Query only the marker's successful Silver attempt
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
published event objects and applies existing Spark schema contracts. Glue and
Step Functions now accept those completed markers plus a Bronze manifest with
dimension snapshots; AWS end-to-end verification remains pending.

Prefer a temporary Kinesis stream and a finite demonstration run. A continuously running consumer is not part of the initial cost baseline. The consumer design must document at-least-once delivery and use a stable event identifier for duplicate handling; do not claim exactly-once delivery across Kinesis and S3.

## Batch orchestration implementation

```mermaid
stateDiagram-v2
  [*] --> ValidateInput
  ValidateInput --> InvalidInput: missing or malformed fields
  ValidateInput --> RunSilverJob: batch ID and Bronze manifest, no stream markers
  ValidateInput --> RunStreamingSilverJob: batch ID, Bronze manifest and stream marker list
  RunSilverJob --> RunSilverJob: selected transient errors; bounded retries
  RunStreamingSilverJob --> RunStreamingSilverJob: selected transient errors; bounded retries
  RunSilverJob --> ReturnSuccess: Glue job succeeds
  RunStreamingSilverJob --> ReturnSuccess: Glue job succeeds
  RunSilverJob --> GlueJobFailed: permanent failure, exhausted retries, or timeout
  RunStreamingSilverJob --> GlueJobFailed: permanent failure, exhausted retries, or timeout
  ReturnSuccess --> [*]
  InvalidInput --> [*]
  GlueJobFailed --> [*]
```

`orchestration/state-machine.asl.json` implements both bounded batch paths above:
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

## Storage layout and partitions

```text
s3://<bucket>/aegisflow/bronze/source=<dataset>/ingest_date=YYYY-MM-DD/batch_id=<id>/...
s3://<bucket>/aegisflow/bronze/_manifests/batch_id=<id>.json
s3://<bucket>/aegisflow/curated/attempts/batch_id=<id>/run_id=<run>/silver/dataset=<dataset>/...
s3://<bucket>/aegisflow/curated/attempts/batch_id=<id>/run_id=<run>/quarantine/dataset=<dataset>/...
s3://<bucket>/aegisflow/curated/_manifests/batch_id=<id>.json
s3://<bucket>/aegisflow/streaming/stream=<name>/event_date=<date>/shard=<id>/batch_id=<hash>/events.jsonl
s3://<bucket>/aegisflow/streaming/_manifests/stream=<name>/shard=<id>/batch_id=<hash>.json
s3://<bucket>/athena-results/<workgroup>/...
```

Bronze is immutable source history. The Glue publisher writes unique attempts,
registers `batch_id`/`run_id` Catalog partitions, and writes the current
successful batch marker last. Gold is currently a set of Athena views over
those Silver partitions, not a separate S3 layer. The local runner uses an
attempt directory plus a local marker with the same last-write principle.
Transactions/login source paths retain year/month partitions in Bronze;
curated Parquet uses batch/run partitions and does not partition by
high-cardinality business IDs. Tiny development files are functional fixtures,
not a basis for production file-size claims.

## Implemented Silver and quarantine contract

For each source record, preserve source dataset, source object/path, batch ID,
ingestion timestamp and a stable source row identifier. Evaluate rules without
mutating Bronze. Emit one accepted row when all blocking rules pass; otherwise
emit a quarantine row with sorted stable rejection codes. Quality metrics
include input, accepted, quarantined and per-rule counts; a row with multiple
failures appears once with all applicable reasons. See
`../data-model/source-to-silver-contracts.md` for exact rules and types.

Fraud signals remain valid behavioral observations and flow through quality
checks like other records. Fraud labels are not equivalent to quarantine
status. For duplicate transactions, use `transaction_id`; keep one row per key
per batch using deterministic event time/source lineage ordering, and quarantine
the losers. Cross-batch key conflict handling still needs a persistent
state/table policy before incremental production use.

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

`.github/workflows/ci.yml` runs on pushes to `main`, pull requests, and manual
dispatch. It checks Ruff lint and formatting for new platform code, dependency
consistency, known dependency vulnerabilities, Python/AWS-definition syntax,
and the repository tests. It has read-only repository permissions and no AWS
credentials. The workflow does not deploy. A protected, manually approved
GitHub OIDC deployment design is documented in
`docs/runbooks/github-oidc-deployment.md`; account trust setup and a deployment
workflow remain unimplemented and unverified.

## Implementation roadmap

| Milestone | Deliverable | Status |
|---|---|---|
| 0 — audit | Actual repository, generator, data and Git state; test baseline | Audit documented; generator untouched |
| 1 — foundation | Requirements/contracts, root test discovery, style/logging/config decisions | Root test discovery and contracts documented; Ruff/dependency checks now run in CI |
| 2 — batch/Bronze | Local batch manifest and S3 adapter with handoff | Implemented and locally tested; AWS pending |
| 3 — quality/Silver | Six dataset validations, deterministic dedup, quarantine | Transformations, Glue driver, marker-gated Catalog registration, and S3 publication implemented locally; AWS execution pending |
| 4 - Gold/SQL | Risk summaries, Athena SQL and table-format decision | Four Athena view definitions implemented locally; Athena verification pending |
| 5 — orchestration/observability | Step Functions, bounded retries, CloudWatch metrics | ASL, CloudFormation, workflow/stream alarms, and post-publication Silver EMF quality metrics implemented locally; AWS deployment pending |
| 6 - streaming | Temporary Kinesis demo, replay and cleanup | Producer, Lambda S3 consumer, CloudFormation stack, manifest-to-Spark Silver adapter, Glue/Step Functions integration, and local tests implemented; AWS deployment and end-to-end verification pending |
| 7 - CI/CD and verification | GitHub Actions, evidence-based end-to-end report | Local batch E2E runner and push/PR/manual quality checks implemented; hosted check result and AWS batch/stream/Athena evidence pending |

## Initial risk register

| Risk | Impact | Mitigation |
|---|---|---|
| Windows Spark cannot write Parquet without compatible Hadoop binaries | Local end-to-end output fails before publication | Document the Windows requirement; run the write integration test in Ubuntu CI and use WSL/Linux when `winutils.exe` is unavailable. |
| Iceberg behavior differs across Glue/Athena versions | Curated writes or queries fail | Validate compatibility in a disposable low-cost proof before committing to format. |
| Tiny development output misleads partition/file-size decisions | Poor Athena performance/cost | Treat dev data as functional fixtures; assess at controlled scale before tuning. |
| Fraud truth and injected defects are conflated | Invalid analytics and incorrect quarantine counts | Separate semantic fraud signals from record-quality acceptance rules and metrics. |
| Duplicate keys appear through intentional injection and replay | Double counting | Explicit batch identity, deterministic dedup and idempotent publication. |
| AWS credit can be consumed unexpectedly | Budget overrun | Budgets/Cost Explorer alerts, on-demand resources, lifecycle and cleanup runbooks; alert is not a cap. |
| Bronze transaction amounts use float64 | Source representation may round before Silver conversion | Retain Bronze unchanged; Silver converts to `decimal(18,2)` with HALF_UP, and Gold groups by source currency. |

## Decisions still requiring evidence

The initial currency policy is set: preserve source currency and group
monetary aggregates by `(currency, time)` because the generator has no exchange
rate table. Before claiming AWS compatibility, run the Glue/Athena proof for
Parquet Catalog tables and marker-gated views, then verify batch replay, stream
landing/checkpoint recovery, alarms, and cleanup in `ap-south-1`. Iceberg
remains a future decision gate until a target-environment proof shows its
update and maintenance behavior is worth the added cost and operational work.
