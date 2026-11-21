# Batch orchestration

`state-machine.asl.json` defines a Standard Step Functions workflow for one
manifested Bronze batch. It validates the presence of a batch ID and an S3
completion-manifest URI, invokes the configured Glue job synchronously, retries
only selected transient Glue service errors with bounded exponential backoff,
and returns the Glue job name/run ID on success. Invalid input and exhausted or
permanent job failures are terminal failures.

The Glue job must accept `--manifest-uri` and `--batch-id`, verify the manifest
and its checksums, run Silver validation/publication, and fail the job when
publication or metric reconciliation fails. The current repository has no Glue
job script or S3 Silver publisher, so this workflow is not runnable until those
components exist and have been deployed. The workflow does not claim to validate
the contents of the manifest itself; that belongs in the job before reading the
listed files.

## Deployment package

`../infrastructure/orchestration-monitoring.yaml` creates the state machine, an
execution role, a seven-day CloudWatch Logs group, and an alarm for failed
executions. Upload `state-machine.asl.json` to the deployment artifact bucket,
create the Glue job with the expected arguments, then deploy the stack with the
definition bucket/key and Glue job name. Use an existing Glue execution role
that can read the manifest and Bronze objects and write only its dedicated
Silver/quarantine prefixes. This repository does not create that data role,
Glue job, bucket, or catalog.

Example input:

```json
{
  "batch_id": "dev-2026-11-22",
  "manifest_uri": "s3://example-bucket/aegisflow/bronze/_manifests/batch_id=dev-2026-11-22.json"
}
```

Start one execution per completed manifest. Reusing a batch ID is a replay; the
Glue publisher must apply the documented batch-scoped replacement/marker
semantics. Do not use an EventBridge schedule until the job's idempotent
publication behavior is verified. Step Functions execution logs exclude input
and output data; the execution history still records terminal state and job
failure context. The CloudWatch alarm has no notification action by default;
connect it to an approved SNS topic if notifications are wanted.

No AWS deployment or service execution has been performed for this milestone.
