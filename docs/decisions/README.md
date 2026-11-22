# Architecture decisions

The current decisions are summarized in
[`../architecture/design-baseline.md`](../architecture/design-baseline.md):
S3 medallion storage, Parquet pending an AWS Iceberg proof, Step Functions as the
single cross-service orchestrator, bounded Kinesis demonstrations, and Athena
views for the first Gold layer.

Source and Silver data semantics are recorded in
[`../data-model/source-to-silver-contracts.md`](../data-model/source-to-silver-contracts.md).
These decisions are implemented locally where the status says so; AWS
compatibility and end-to-end execution still require deployment evidence.

\n
