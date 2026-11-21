# Infrastructure

`orchestration-monitoring.yaml` defines the Step Functions state machine, its
CloudWatch execution log group, and failed/timed-out execution alarms. It
expects a pre-existing S3 bucket containing the ASL JSON and a pre-existing
Glue job named by the `GlueJobName` parameter. It does not create S3 data
storage, the Glue job or its data-access role, Glue Catalog tables, or an SNS
notification destination.

The template is a reviewed deployment artifact only. AWS account operations are
owned by the human developer; no stack has been deployed from this repository.
