# Batch ingestion

## Status

Local Parquet staging, an S3 publication adapter, a bounded Parquet-to-Kinesis producer, and a Kinesis-triggered Lambda S3 landing handler are implemented. None have been run against AWS. Stream and Lambda resources remain human-operated.

## Purpose and flow

`ingestion.batch` discovers the six generator dataset folders, selects Parquet only (so CSV + Parquet output is not ingested twice), computes SHA-256 and file sizes, copies files into an immutable local Bronze layout, then writes a versioned JSON manifest as the batch completion marker. The S3 adapter uploads the same keys, verifies existing objects using metadata/checksums, and writes the S3 manifest last. Downstream jobs must process only batches with a manifest.

```text
generator output -> local Bronze files -> local manifest
                                      -> S3 Bronze objects -> S3 manifest marker
```

This module does not parse, validate or transform row contents. It preserves source objects and Hive partition paths for later processing. No cloud deployment is claimed.

## Inputs and outputs

- Input: a directory containing known dataset folders (`customers`, `merchants`, `devices`, `transactions`, `login_events`, `fraud_signals`) and Parquet files. CSV files are ignored.
- Required caller input: stable batch ID; optional dataset allowlist and ingestion date.
- Local output: `source=<dataset>/ingest_date=YYYY-MM-DD/batch_id=<id>/<original-relative-path>` plus `_manifests/batch_id=<id>.json`.
- S3 output: the same relative keys below a caller-selected S3 prefix. Manifest file records source path, Bronze-relative key, byte size, dataset, and SHA-256.

The same `batch_id` and input content can be staged/uploaded repeatedly. Reusing a batch ID with changed inputs, or finding an existing destination object with a different checksum, raises an error instead of overwriting it.

## Local setup and execution

Install the repository's existing generator dependencies, then run from the repository root:

```powershell
python -m pip install -r synthetic_data/requirements.txt
python -m ingestion.batch.cli `
  --source data/dev `
  --bronze-root data/bronze-local `
  --batch-id dev-2026-11-21 `
  --ingest-date 2026-11-21
```

For S3, install the project extra and add the existing bucket:

```powershell
python -m pip install -e ".[aws]"
python -m ingestion.batch.cli `
  --source data/dev `
  --bronze-root data/bronze-local `
  --batch-id dev-2026-11-21 `
  --ingest-date 2026-11-21 `
  --s3-bucket <existing-bucket-name> `
  --s3-prefix aegisflow/bronze
```

The adapter uses boto3's standard credential chain. Do not pass credentials on the command line or store keys in the repository. `AWS_PROFILE` may select a locally configured profile. S3 upload requires network access and an existing resource; no bucket is created by this code.

## Bounded Kinesis producer

Install the optional streaming dependencies and publish a fixed number of rows
from one generated event dataset to an already-existing Kinesis stream:

```powershell
python -m pip install -e ".[stream]"
python -m ingestion.streaming.cli `
  --source data/dev/transactions `
  --dataset transactions `
  --stream-name <existing-stream-name> `
  --region ap-south-1 `
  --max-events 100
```

Supported sources are `transactions`, `login_events`, and `fraud_signals`.
Input Parquet files are read in deterministic path order. `--max-events` is a
hard per-invocation limit. The producer sends bounded `PutRecords` calls,
retries only selected per-record throttling/internal errors, and reports
exhausted record failures with their event IDs. It uses at most 500 records,
caps events at 1 MiB, and applies a conservative 4 MiB request-size ceiling.
`PutRecords` does not guarantee source ordering, so consumers must use
`occurred_at`, `source_file`, and `source_row_number` when they need a
deterministic event-time order. Grant the caller `kinesis:PutRecords` on the
one demo stream only; the code does not create or delete streams.

Each record is a versioned envelope with a stable transport `event_id`, source
business key in `source_event_id`, `event_type`, raw `occurred_at`, and the
unmodified source row under `payload`. The transport ID hashes dataset, relative
source file, row number, and canonical payload. Replaying the same files and
row ordering produces the same IDs; two source rows with the same business key
remain distinct so Silver can report `DUPLICATE_KEY`. Partitioning uses the
customer ID for transaction/login events and transaction ID for fraud signals.
Missing source IDs remain missing in `source_event_id` and `payload` for
downstream quality rules. Per-record retries are bounded; a network timeout can
be ambiguous, so rerunning may redeliver records. Consumers can deduplicate
transport retries by `event_id` and must treat the stream as at-least-once.

This milestone supplies the bounded producer only. It does not validate source
rows before publishing. Do not claim an end-to-end AWS streaming pipeline until
the human-operated resources have been deployed and verified. For a
cost-conscious demo, provision one short-lived stream, publish a small fixed
limit, collect consumer evidence, then delete the dedicated resources after
confirming no other workflow uses them. No stream or Lambda has been created by
this project.

## Kinesis Lambda consumer and S3 landing

`ingestion.streaming.lambda_consumer.handler` is a Lambda entry point for a
Kinesis event source mapping. It verifies the versioned envelope and recomputes
the producer's stable event ID. Valid records are written as JSON Lines under
`<prefix>/stream=<name>/event_date=<UTC-arrival-date>/shard=<shard>/batch_id=<sha256>/events.jsonl`.
Malformed JSON, unsupported versions/types, and tampered event identities are
preserved as base64 in a parallel `quarantine.jsonl` object with a reason code.
The consumer does not remove or deduplicate duplicate business keys; downstream
Silver quality checks still own that decision.

For each stream/shard/day group, output keys are derived from stream, shard,
and first/last Kinesis sequence numbers. Objects are written before a compact
manifest at `_manifests/stream=<name>/shard=<shard>/batch_id=<sha256>.json`.
The marker includes accepted/quarantined counts, sequence boundaries, sizes,
and SHA-256 checksums. Reprocessing the same Lambda batch overwrites the same
keys with identical bytes. If S3 fails before marker publication, the handler
raises so Lambda retries; a retry safely rewrites already-landed objects.
After the complete invocation succeeds, the handler emits one structured EMF
log event with received, accepted, quarantined, and published-batch counts.
It logs aggregate metadata only, never the event payload; no
`cloudwatch:PutMetricData` permission is required.

This is at-least-once delivery. The Kinesis event source mapping owns shard
checkpointing and advances only after a successful handler return. Output
object boundaries can differ if Lambda retries a different sub-batch, so
consumers should deduplicate transported records by `envelope.event_id`. The
S3 manifest is a completion marker for one handler batch, not the Bronze batch
manifest consumed directly by the Glue Silver job. A local/Spark adapter in
`processing/silver/streaming.py` resolves and checksum-verifies accepted
`events.jsonl` objects and restores source-shaped frames for the existing Silver
transformations. The Glue driver and Step Functions workflow accept these
streaming markers alongside a Bronze manifest containing the required dimension
snapshots. AWS deployment and streaming-to-Silver execution remain pending.

### Human-operated AWS handoff

1. In `ap-south-1`, create a short-lived Kinesis Data Stream with one shard and
   on-demand or provisioned capacity chosen for the demo. Use a dedicated name
   such as `aegisflow-events-dev`; do not reuse a business stream.
2. Package `ingestion/streaming/` into a Lambda deployment ZIP with the
   repository root package path intact. Configure handler
   `ingestion.streaming.lambda_consumer.handler`, Python 3.12 runtime, 256 MB
   memory, and a 30-second timeout. Set `AEGISFLOW_STREAM_BUCKET` to an
   existing private bucket and optionally set `AEGISFLOW_STREAM_PREFIX` (default
   `aegisflow/streaming`). Keep Block Public Access enabled and use the bucket's
   default encryption.
   From the repository root, create the upload artifact with
   `python scripts/package_stream_lambda.py`; it writes
   `dist/aegisflow_stream_lambda.zip` without bundling credentials, generated
   data, or local caches.
3. Attach a Kinesis event source mapping for the dedicated stream with starting
   position `LATEST`, batch size 100, and a one-second maximum batching window.
   Create the mapping before publishing demo events. Do not enable partial
   batch responses: the handler publishes a complete invocation and relies on
   whole-batch retries for marker-last recovery. Retain Kinesis records long
   enough to allow recovery from a temporary S3 outage.
4. The Lambda execution role needs CloudWatch Logs write permissions, read
   access to the one stream (`kinesis:DescribeStream`,
   `kinesis:DescribeStreamSummary`, `kinesis:ListShards`,
   `kinesis:GetShardIterator`, `kinesis:GetRecords`, or the equivalent
   event-source-mapping permissions), and `s3:PutObject` scoped to
   `<bucket>/<prefix>/*`. No delete or bucket-creation permission is needed.
   With bucket default SSE-S3, no KMS permissions are needed.
5. Publish a bounded sample with the producer command above. Confirm the
   Lambda invocation succeeds, one marker exists per stream/shard/day group,
   marker counts reconcile to JSON Lines, checksums match object bytes, and
   malformed records appear only in quarantine. Invoke the same batch again
   or replay the producer input and confirm deterministic event IDs.
6. Alarm on Lambda errors/throttles and Kinesis iterator age; inspect the
   Lambda logs and marker presence after a failure. A successful Lambda return
   is the Kinesis checkpoint boundary. This project does not configure the
   event source mapping, alarms, or an AWS dead-letter destination.
7. Delete the event source mapping, Lambda function/log group, and dedicated
   stream after the demonstration. Remove only the dedicated streaming S3
   prefix after confirming no consumer needs its raw records.

The producer must run after the mapping starts at `LATEST`, because that
position intentionally ignores older records. Lambda, Kinesis shard-hours,
CloudWatch logs, and S3 requests/storage incur charges; publish only a small
fixed event limit and review AWS Budgets/Cost Explorer afterward. No AWS resource
has been created or tested by this repository.

## Tests

Run all repository tests from the root:

```powershell
python -m pytest -q
```

Batch tests cover Parquet selection, partition path preservation, checksum and manifest generation, idempotent staging, batch conflicts, S3 manifest-last publication, upload retries, and modified-file rejection. They use temporary directories and an in-memory fake S3 client; they do not call AWS.

## Failure handling and replay

- A local copy is written to a temporary file, checksum-verified, then renamed into place.
- The manifest is written atomically after every file is staged. No marker means the batch is incomplete and must not be consumed.
- Interrupted staging can be retried with the same batch ID. Identical objects are reused; mismatched objects are reported.
- S3 objects are checked with `HeadObject` and SHA-256 metadata. Existing identical objects are skipped; conflicting keys fail closed. The S3 manifest is the final write, making it the completion marker.
- Reprocessing does not delete or overwrite source/Bronze data. To replay changed input, supply a new batch ID.

## AWS handoff — human developer owns these steps

1. **Service and region:** Amazon S3 in `ap-south-1` (Mumbai). This module does not create resources.
2. **Bucket:** create a globally unique bucket such as `aegisflow-<account-id>-ap-south-1`. Use an S3 general purpose bucket, Block Public Access on, Bucket owner enforced object ownership, and default SSE-S3 encryption. No VPC endpoint or NAT gateway is required for a local uploader with internet access.
3. **Prefix:** `aegisflow/bronze/`; expected keys include `aegisflow/bronze/source=transactions/ingest_date=2026-11-21/batch_id=dev-2026-11-21/year=2026/month=01/part-00000.parquet` and `aegisflow/bronze/_manifests/batch_id=dev-2026-11-21.json`.
4. **Identity:** use a developer IAM role/profile or short-lived federated credentials. Scope permissions to the bucket and `aegisflow/bronze/*` only. Required object actions: `s3:PutObject` and `s3:GetObject` (for `HeadObject`); for multipart uploads above boto3's transfer threshold, also allow `s3:AbortMultipartUpload` and `s3:ListMultipartUploadParts`. No `s3:DeleteObject` or bucket creation permission is needed. `s3:ListBucketMultipartUploads` on the bucket may be required by multipart transfer tooling; grant only if a multipart upload reports that specific denial.
5. **Expected input/output:** local Parquet files under dataset folders; objects and manifest at the prefix above. CSV, logs, credentials and virtual environments are not uploaded.
6. **Validation:** upload a small development batch; confirm object keys, file sizes, `sha256` object metadata and the manifest exists after all data objects. Run the same command again and confirm no duplicate objects are created. Compare downloaded file checksums with the manifest if desired.
7. **Cost:** S3 request/storage charges apply; the dev dataset is small. Do not upload large stress datasets without checking remaining AWS credits. S3 has no continuous compute charge.
8. **Cleanup:** after verification, remove only the demonstration `aegisflow/bronze/` prefix and any configured Athena results, or add a lifecycle expiration rule for a dedicated demo prefix. Confirm no Glue job depends on it before removal. This pipeline does not delete S3 data automatically.

IAM policy shape (replace bucket name; add multipart actions only when needed):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject"],
      "Resource": "arn:aws:s3:::<bucket-name>/aegisflow/bronze/*"
    }
  ]
}
```

\n
