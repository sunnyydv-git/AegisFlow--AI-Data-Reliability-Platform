# AWS Console Handoff

**Owner:** Human AWS account owner. **Region:** `ap-south-1`. **Status:**
Instructions only; no AWS resource or deployment has been performed by this
repository.

## Before creating resources

1. Confirm remaining AWS credits and expiry. Set an initial $20 monthly review
   alert in AWS Budgets/Cost Explorer. The alert is a notification, not a
   spending cap.
2. Use a dedicated demo account/role and private S3 buckets with Block Public
   Access enabled. SSE-S3 is sufficient for the initial synthetic demo.
3. Use existing buckets for Bronze data, curated data, and code artifacts; the
   CloudFormation templates do not create buckets. Do not create a NAT gateway.
4. Review the Glue and Lambda IAM permissions in
   [`../../processing/README.md`](../../processing/README.md),
   [`../../ingestion/README.md`](../../ingestion/README.md), and the templates.
   The human deployment identity needs CloudFormation permissions and must
   acknowledge IAM resource creation (`CAPABILITY_IAM`) when deploying the
   orchestration or streaming stack; both templates create an IAM role.

## Build and upload code artifacts

From the repository root:

```powershell
python scripts/package_glue_job.py --output dist/aegisflow_silver_lib.zip
python scripts/package_stream_lambda.py --output dist/aegisflow_stream_lambda.zip
```

In the S3 console, upload these files to the existing private artifact bucket:

- `processing/glue/silver_batch_job.py`, for example at
  `aegisflow/scripts/silver_batch_job.py`.
- `dist/aegisflow_silver_lib.zip`, for example at
  `aegisflow/artifacts/aegisflow_silver_lib.zip`.
- `orchestration/state-machine.asl.json`, for example at
  `aegisflow/orchestration/state-machine.asl.json`.
- `dist/aegisflow_stream_lambda.zip`, for example at
  `aegisflow/artifacts/aegisflow_stream_lambda.zip`.

## Deploy batch processing

1. Create or select existing Bronze and curated data buckets.
2. In CloudFormation, select `ap-south-1` and create a stack from
   `infrastructure/glue-silver-job.yaml`. Provide `JobRoleArn`, `ScriptBucket`,
   `ScriptKey`, `SilverLibraryS3Uri`, `OutputBucket`, and `OutputPrefix`. The
   defaults are job `aegisflow-silver-batch-dev`, Glue 5.1, two `G.1X` workers,
   and Catalog database `aegisflow_silver`.
3. The provided Glue role must read the Bronze manifest/objects and, for
   streaming runs, the Lambda completion markers and accepted JSONL objects. It
   must write only the selected curated prefix, create/update the required
   Catalog tables and partitions, and write Glue logs. Grant `s3:DeleteObject`
   only on the curated `attempts/*` output prefix for the Glue S3 target commit;
   do not grant delete access to Bronze data or publication markers. Scope S3
   access to the relevant prefixes and check the IAM policy against the selected
   buckets and Catalog resources before starting a job.
4. Create a stack from `infrastructure/orchestration-monitoring.yaml`. Set
   `GlueJobName` to the Glue stack output and provide `DefinitionBucket` and
   `DefinitionKey`. This creates the Standard Step Functions workflow, a
   seven-day log group, and failure/timeout alarms. It does not create an SNS
   notification destination.
5. Create the Gold Catalog database with
   `CREATE DATABASE IF NOT EXISTS aegisflow_gold;`, then run each SQL file under
   `sql/gold/` in Athena engine 3. Configure an Athena workgroup with a dedicated
   query-results S3 prefix before querying.

## Verify the batch path

1. Generate the small `data/dev` fixture using the local runbook.
2. Upload it with `python -m ingestion.batch.cli`, passing the existing Bronze
   bucket, `aegisflow/bronze` prefix, and a fresh stable batch ID. The CLI writes
   its S3 completion manifest after all data objects.
3. In Step Functions, start one execution with the exact input shape:

   ```json
   {
     "batch_id": "demo-2026-11-22-001",
     "manifest_uri": "s3://<bucket>/aegisflow/bronze/_manifests/batch_id=demo-2026-11-22-001.json"
   }
   ```

4. Confirm the Glue run succeeds, its S3 completion marker has
   `status: SUCCEEDED`, input rows reconcile to accepted plus quarantined rows,
   and Catalog partitions reference the completed attempt.
5. Query the Gold views in Athena. Compare row counts and currency-grouped
   totals to the marker and Silver data. Inspect CloudWatch logs for
   `AegisFlow/DataQuality` EMF metrics and the orchestration alarms.

## Verify the optional streaming demonstration

1. Create/select an existing private landing bucket and upload the Lambda ZIP.
2. Create a CloudFormation stack from
   `infrastructure/streaming-consumer.yaml` in `ap-south-1`. Set
   `LambdaCodeBucket`, `LambdaCodeKey`, `LandingBucket`, and `LandingPrefix`;
   acknowledge `CAPABILITY_IAM`. The default creates one provisioned shard with
   24-hour retention, a 256 MB/30-second Lambda, and seven-day logs.
3. The event source mapping starts at `LATEST`; create the stack before
   publishing. Then run the bounded producer against that named stream with a
   small `--max-events` value.
4. Confirm Lambda success, checksummed S3 JSONL objects, marker-last manifests,
   accepted/quarantined counts, and iterator-age/error alarms. To run streamed
   facts through Silver, start the Step Functions state machine with its usual
   Bronze `manifest_uri` and `batch_id`, plus `stream_manifest_uris`: an array
   of completed Lambda marker S3 URIs. The Bronze manifest must provide accepted
   customer, merchant, and device snapshots. AWS execution of this integrated
   path remains to be verified.

## Cleanup

1. Disable/delete the streaming event source mapping and delete the optional
   streaming CloudFormation stack to stop shard-hour and Lambda charges.
2. Delete only the dedicated demo Bronze, curated, streaming, and Athena-results
   prefixes after confirming no job or query uses them. Do not delete a shared
   bucket.
3. Delete the orchestration and Glue stacks if they are no longer needed.
   Review CloudWatch log groups and remaining Glue Catalog tables/databases
   separately; remove only resources created for this demo.
4. Recheck Cost Explorer and AWS Budgets. CloudFormation cleanup does not
   remove objects from pre-existing buckets.
