# Infrastructure

`glue-silver-job.yaml` defines the on-demand Glue 5.1 job and creates the
`aegisflow_silver` Catalog database. It expects an existing Glue execution role, an artifact bucket containing
`processing/glue/silver_batch_job.py` and the `--extra-py-files` ZIP, and an
existing output bucket. `orchestration-monitoring.yaml` defines the Step
Functions state machine, its CloudWatch execution log group, and failed/timed
out execution alarms. It expects an existing artifact bucket containing the
ASL JSON and the Glue job created by the first stack.

Neither template creates Bronze/curated buckets, the Glue data-access role,
Gold Catalog database/views, or an SNS notification destination. The CloudFormation files
are deployment artifacts only. AWS account operations are owned by the human
developer; no stack has been deployed from this repository.
