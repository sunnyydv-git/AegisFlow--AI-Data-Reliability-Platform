# Batch ingestion

## Status

Local Parquet staging, an S3 publication adapter, and a bounded Parquet-to-Kinesis producer are implemented. The Kinesis producer has not been run against AWS. A stream consumer, S3 event sink, and stream infrastructure remain pending.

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
rows, checkpoint shard positions, consume Kinesis, persist raw stream records
to S3, or quarantine malformed envelopes. Do not claim an end-to-end streaming
pipeline until those pieces are implemented and verified. For a cost-conscious
demo, provision one short-lived stream, publish a small fixed limit, collect
consumer evidence, then delete the dedicated stream after confirming no other
workflow uses it. No stream has been created by this project.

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
