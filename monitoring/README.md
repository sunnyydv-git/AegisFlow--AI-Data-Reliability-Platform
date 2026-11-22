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
| Input/accepted/quarantined counts and rejection reasons | Silver output completion marker in S3 | The Glue driver writes reconciled per-dataset quality counts in its batch marker. CloudWatch row-level metrics and alarms are not emitted yet. |
| Lambda errors and throttles | `AWS/Lambda` function metrics | Inspect the consumer log group, Kinesis event source mapping, and last S3 manifest; retry after resolving S3/IAM/runtime failures. |
| Kinesis iterator age | `AWS/Lambda` `IteratorAge` metric | Check consumer duration/errors, stream shard limits, and S3 write latency; replay remains available while Kinesis retains the records. |

The alarms transition after one event in a five-minute period and treat missing
metrics as non-breaching. Step Functions metrics may arrive with service metric
latency; use execution history for an immediate run-level diagnosis. A failed
execution alarm has no notification action until an SNS topic or equivalent is
connected.

The streaming template creates error, throttle, and 60-second iterator-age
alarms without notification actions. They treat missing metrics as
non-breaching. No AWS resources or runs have been created for this milestone.
