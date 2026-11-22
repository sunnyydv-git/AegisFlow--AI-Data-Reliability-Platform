# Infrastructure

`glue-silver-job.yaml` defines the on-demand Glue 5.1 job and creates the
`aegisflow_silver` Catalog database. It expects an existing Glue execution role, an artifact bucket containing
`processing/glue/silver_batch_job.py` and the `--extra-py-files` ZIP, and an
existing output bucket. `orchestration-monitoring.yaml` defines the Step
Functions state machine, its CloudWatch execution log group, and failed/timed
out execution alarms. It expects an existing artifact bucket containing the
ASL JSON and the Glue job created by the first stack.

`streaming-consumer.yaml` defines a one-shard, 24-hour Kinesis demo stream, a
Python Lambda consumer, its Kinesis read/S3 write/logging role, an event source
mapping, seven-day log retention, and CloudWatch alarms for function errors,
throttles, and iterator age. It requires an existing private artifact bucket
with `dist/aegisflow_stream_lambda.zip` uploaded, plus an existing private
landing bucket. The stack does not create either bucket or configure alarm
notifications. The event source mapping starts at `LATEST`; deploy it before
publishing the bounded demo records. Delete the stack and its dedicated S3
landing prefix after verification to stop shard-hour and Lambda charges.

For a human-operated deployment, select `ap-south-1` in CloudFormation, create
a stack from this template, and provide `LambdaCodeBucket`,
`LambdaCodeKey=aegisflow/artifacts/aegisflow_stream_lambda.zip`,
`LandingBucket`, and `LandingPrefix=aegisflow/streaming`. `StreamName` and
`FunctionName` have demo defaults. Upload the ZIP with the S3 console before
creating the stack. Expected outputs include the stream name/ARN, function
name, and landing bucket/prefix. Validate by publishing a small fixed event
limit after stack creation, then confirm invocation counts and S3 manifests.
The console deployment must acknowledge IAM resource creation (`CAPABILITY_IAM`).
Alarms have no notification actions; configure a notification destination in
the account if alerts are required.

The templates do not create Bronze/curated/artifact/landing buckets, the Glue
data-access role, Gold Catalog database/views, or an SNS notification
destination. The CloudFormation files are deployment artifacts only. AWS
account operations are owned by the human developer; no stack has been deployed
from this repository.
