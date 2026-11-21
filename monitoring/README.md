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
| Job-specific input/accepted/quarantined counts | Glue job output/metrics (future integration) | Require the job to publish reconciled counts and a completion marker. The current repository has no Glue job or metric emitter, so row-level quality alarms are not configured yet. |

The alarms transition after one event in a five-minute period and treat missing
metrics as non-breaching. Step Functions metrics may arrive with service metric
latency; use execution history for an immediate run-level diagnosis. A failed
execution alarm has no notification action until an SNS topic or equivalent is
connected.

No AWS resources or runs have been created for this milestone.
