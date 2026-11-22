# Batch orchestration

`state-machine.asl.json` defines a Standard Step Functions workflow for one
manifested Bronze batch. It validates the presence of a batch ID and an S3
completion-manifest URI, invokes the configured Glue job synchronously, retries
only selected transient Glue service errors with bounded exponential backoff,
and returns the Glue job name/run ID on success. Invalid input and exhausted or
permanent job failures are terminal failures.

The Glue job accepts `--MANIFEST_URI` and `--BATCH_ID`, validates the manifest
and each input object's size and SHA-256 metadata, runs Silver validation, writes
attempt-scoped Silver/quarantine Parquet, reconciles quality counts, commits the
Glue job, then publishes a completion manifest last. It also accepts optional
`--STREAM_MANIFEST_URIS`, a JSON array of Lambda completion-marker S3 URIs; the
Bronze manifest supplies accepted dimension snapshots for those streamed facts.
Its script is
`../processing/glue/silver_batch_job.py`; its transformation library is
packaged with `../scripts/package_glue_job.py`. AWS deployment and runtime
verification remain pending.

## Deployment package

`../infrastructure/glue-silver-job.yaml` creates an on-demand Glue 5.1 job and
expects an existing role, code artifact bucket, and output bucket.
`../infrastructure/orchestration-monitoring.yaml` creates the state machine, an
execution role, a seven-day CloudWatch Logs group, and failure/timeout alarms.
First upload the driver and library ZIP, deploy the Glue job stack, then upload
`state-machine.asl.json` and deploy the orchestration stack with the same Glue
job name. The Glue role must read the Bronze manifest/objects and, for streaming
runs, the Lambda completion markers and accepted JSONL objects. It writes only
the dedicated curated prefix and needs Glue Catalog table/partition permissions
in `aegisflow_silver` plus CloudWatch job logging permissions. Scope each S3
action to the relevant source or destination prefixes. The
Glue stack creates the database and the job creates its tables. No data bucket,
execution role, or Gold database/views are created here.

The Glue job writes each attempt under `attempts/batch_id=<id>/run_id=<id>/`,
registers the six accepted and six quarantine partitions, and publishes
`_manifests/batch_id=<id>.json` after metric reconciliation. Gold views join the
`batch_publications` table to that marker's run ID, so registered but unmarked
attempts remain hidden. The marker points to the current successful attempt;
failed/orphan attempt objects and catalog partitions need a retention or
cleanup policy.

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

For a streaming Silver run, include `stream_manifest_uris` with one or more
completed Lambda marker URIs in the same input. Each marker contributes only
its accepted `events.jsonl` object; the Bronze manifest must include dimension
snapshots needed to validate those facts. Step Functions passes the array to
the same Glue driver, which verifies checksums before reading the event files.

No AWS deployment or service execution has been performed for this milestone.
