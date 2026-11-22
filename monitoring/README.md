# Batch observability

`../infrastructure/orchestration-monitoring.yaml` configures Step Functions
execution logs with seven-day retention and CloudWatch alarms for failed and
timed-out executions. Execution input/output data is excluded from logs to
avoid copying manifest details into the log stream. CloudWatch metrics are
dimensioned to the deployed state machine. No SNS topic or alarm action is
created; attach an existing, approved notification channel after deployment if
needed.

The initial operational signals are:

| Signal | Source | Response |
|---|---|---|
| `ExecutionsFailed` | `AWS/States` | Inspect the Step Functions execution history, then the matching Glue run and CloudWatch job logs. Check manifest URI, schema/quality errors, and output publication marker before replay. |
| `ExecutionsTimedOut` | `AWS/States` | Check whether Glue is still running, inspect its logs and worker duration, then resolve or stop the run before replaying the same batch. |
| Input/accepted/quarantined counts and rejection reasons | `AegisFlow/DataQuality` EMF events in Glue CloudWatch logs, plus the S3 completion marker | One event is written per published dataset after the batch marker succeeds. Metrics include `InputRows`, `AcceptedRows`, `QuarantinedRows`, and `Rule_<CODE>` counts; dimensions are only dataset and Glue job name. Batch and run IDs remain log metadata, not metric dimensions. |
| Lambda errors and throttles | `AWS/Lambda` function metrics | Inspect the consumer log group, Kinesis event source mapping, and last S3 manifest; retry after resolving S3/IAM/runtime failures. |
| Stream records received/accepted/quarantined and published batches | `AegisFlow/Streaming` EMF event in Lambda logs | Compare invocation counts with the corresponding S3 manifest. The event contains counts and batch metadata only; its sole dimension is the fixed consumer name. |
| Kinesis iterator age | `AWS/Lambda` `IteratorAge` metric | Check consumer duration/errors, stream shard limits, and S3 write latency; replay remains available while Kinesis retains the records. |

The alarms transition after one event in a five-minute period and treat missing
metrics as non-breaching. Step Functions metrics may arrive with service metric
latency; use execution history for an immediate run-level diagnosis. A failed
execution alarm has no notification action until an SNS topic or equivalent is
connected.

The streaming template creates error, throttle, and 60-second iterator-age
alarms without notification actions. They treat missing metrics as
non-breaching. No AWS resources or runs have been created for this milestone.

Glue's job definition enables continuous CloudWatch logging. The driver emits
CloudWatch Embedded Metric Format (EMF) JSON only after it writes the successful
publication marker, so these counters describe published output attempts.
CloudWatch extracts metrics from the log events without an extra
`cloudwatch:PutMetricData` permission. Use `dataset` and `glue_job_name` to
filter or group the namespace; avoid adding batch/run IDs as metric dimensions
because they create high-cardinality series. No automatic quality threshold
alarm is set: injected defects are expected in synthetic samples, so alert
thresholds should be chosen from observed baseline data.

The Lambda consumer writes one analogous EMF event after all output objects and
completion markers for its invocation succeed. It records received, accepted,
quarantined and published-batch counts, but never event payloads. EMF extraction
is at-least-once, so dashboards should treat counts as operational signals and
use S3 manifests as the durable reconciliation source.
