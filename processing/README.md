# Silver processing

## Status

Six PySpark Silver transformations, an AWS Glue driver, attempt-scoped S3 Silver/quarantine publication, Glue Catalog tables/partitions, and a publication manifest with quality metrics are implemented locally. AWS Glue execution remains unverified. Initial Gold Athena view definitions are in `../sql/gold/` but have not been deployed.

## Purpose and inputs

`processing.silver.transform_batch()` accepts Spark DataFrames for the generator datasets present in a batch and returns a `QualityResult` for all six datasets. If a dataset has no files in the manifest (for example, no fraud signals were emitted), it creates a correctly typed empty input for that dataset. At least one dataset must be present so the Spark session can be obtained. It validates exact source field sets, attaches batch/source lineage, standardizes dates and timestamps, converts transaction amounts to `decimal(18,2)`, applies domain/range/referential checks, deterministically deduplicates by primary key, and splits accepted Silver rows from rejected rows.

Fact timestamps without a timezone are interpreted as UTC. Optional `event_start` and `event_end` are ISO dates; the start is inclusive and the end exclusive. If no event window is passed, timestamp parseability is still enforced but the window bounds are not.

The transform expects the exact input field names and columns in the [source data dictionary](../docs/data-model/data-dictionary.md). It does not alter the Bronze source. `source_uris` may supply one fixed URI per single-file dataset; for multi-file DataFrames, omit that mapping so Spark's `input_file_name()` retains the file-level source. In-memory frames get a `memory://<dataset>` URI.

## Outputs and quality behavior

Each result has:

- `silver`: normalized source fields plus `source_dataset`, `source_uri`, `source_row_id`, `batch_id`, and UTC `ingested_at`.
- `quarantine`: original input fields and lineage plus sorted `rejection_reasons` and `duplicate_winner_row_id` when a duplicate loses.
- `metrics()`: one aggregate with input/accepted/quarantined row counts and per-rule counts. A row with several failures counts once as quarantined and once under each applicable rule.

Business fraud signals are not a rejection condition. A signal referencing a rejected transaction is quarantined as an unresolved reference. Duplicate losers remain available for investigation; transaction amounts are never summed or reconciled during deduplication.

The accepted dimensions are used as Spark broadcast lookup relations for referential and temporal validation. `transform_batch()` returns lazy DataFrames; the caller controls when and where to materialize them. `processing/glue/silver_batch_job.py` reads a versioned S3 Bronze manifest, verifies object size and SHA-256 metadata, persists outputs beneath a unique Glue run ID, checks count reconciliation, registers each output location as a `batch_id`/`run_id` partition, then writes a compact completion marker last. Gold views join the Catalog's `batch_publications` table to the matching batch and run, which hides unmarked attempts. Replaying a batch publishes a new attempt and then updates the marker to that attempt; it does not delete the prior attempt.

After successful marker publication, the Glue driver prints one CloudWatch
Embedded Metric Format event per dataset in the `AegisFlow/DataQuality`
namespace. The fixed dimensions are dataset and Glue job name; batch and run
IDs remain in the log event to keep metric cardinality bounded.

`processing/silver/streaming.py` resolves accepted event object URIs from
published Lambda manifests, verifies size/SHA-256 metadata, reads JSON Lines
with the generator's explicit Spark schemas, and removes duplicate transport
`event_id` replays. The Glue driver accepts an optional list of streaming
completion markers alongside the Bronze manifest. It validates marker objects,
reads event JSONL through the adapter, and reuses the same Silver validation,
quarantine, and marker-last publication path. The Bronze manifest supplies
accepted customer, merchant, and device snapshots. Step Functions selects this
branch when its input includes `stream_manifest_uris`; without that field it
runs the normal Parquet batch path. AWS execution remains unverified.

Stable reason codes include `REQUIRED_CUSTOMER_ID`, `INVALID_TRANSACTION_TIMESTAMP`, `TRANSACTION_TIMESTAMP_AT_OR_AFTER_WINDOW_END`, `INVALID_AMOUNT`, `DUPLICATE_KEY`, `UNKNOWN_DEVICE_ID`, and `UNKNOWN_TRANSACTION_ID`. The implementation applies dataset-specific codes for nulls, domains, date parsing, references, and temporal relationships.

## Local setup and execution

Install the existing generator dependencies and the optional Spark extra:

```powershell
python -m pip install -r synthetic_data/requirements.txt
python -m pip install -e ".[spark]"
python -m pytest tests/test_silver_transform.py -q
```

### One-command local batch demonstration

The local runner exercises generated Parquet through immutable Bronze staging,
all six Silver validations, accepted/quarantine Parquet writes, and an atomic
quality completion marker. It does not use AWS:

```powershell
# Generate the small deterministic development dataset, if data/dev is empty.
Push-Location synthetic_data
python -m generator.main --config generator/config/dev.yaml
Pop-Location

# From the repository root, after installing the spark extra.
python -m scripts.run_local_pipeline `
  --source data/dev `
  --bronze-root data/bronze-local `
  --output-root data/silver-local `
  --batch-id local-dev-2026-11-22 `
  --ingest-date 2026-11-22
```

The completion marker is at
`data/silver-local/_manifests/batch_id=<batch-id>.json`. It points to a unique
attempt directory containing `silver/dataset=<name>/` and
`quarantine/dataset=<name>/` Parquet outputs and reconciled per-dataset quality
counts. Reusing the same batch ID and ingestion date with identical source
bytes stages Bronze idempotently and publishes a new local attempt; changed
input under that ID fails closed. Generated files stay ignored by Git.

Local Spark transformations work on Windows without Hadoop binaries, but Spark
Parquet writes require a compatible `winutils.exe`. This repository's current
Windows environment does not have it, so the full file-writing integration test
is skipped there; the same test runs in the Ubuntu GitHub Actions environment.
For local Windows end-to-end writes, configure `HADOOP_HOME` to a compatible
Hadoop home, or use WSL/Linux. The runner does not download or install Hadoop.

Example driver outline:

```python
from pathlib import Path

from pyspark.sql import SparkSession

from ingestion.batch import read_manifest
from processing.silver import transform_batch

spark = SparkSession.builder.appName("aegisflow-silver").getOrCreate()
bronze_root = Path("data/bronze-local")
manifest = read_manifest(bronze_root / "_manifests/batch_id=dev-2026-11-21.json")
datasets = {
    name: spark.read.parquet(*[
        str(bronze_root / item.bronze_key)
        for item in manifest.files if item.dataset == name
    ])
    for name in {item.dataset for item in manifest.files}
}
```

That snippet shows reading inputs only. Call `transform_batch(datasets, manifest.batch_id, event_start="2026-01-01", event_end="2026-09-01")`; datasets absent from the manifest are filled with typed empty DataFrames. It may use the manifest's `bronze_key` values with `s3://<bucket>/<prefix>/` instead of local paths. The Glue driver implements the S3 output publication path.

For a Kinesis landing batch, resolve accepted objects from their complete
manifest markers and load a source-shaped frame:

```python
from processing.silver import published_event_uris, read_streaming_events, transform_batch

event_uris = published_event_uris(s3_client, marker_uris)
transactions = read_streaming_events(spark, event_uris, "transactions")
results = transform_batch(
    {"transactions": transactions, **dimension_snapshot_frames},
    batch_id="stream-replay-2026-11-22-001",
)
```

`dimension_snapshot_frames` supplies accepted customers, merchants, and
devices required for transaction validation; login events require customers
and devices, while fraud signals require transactions. The stable processing
`batch_id` is caller-supplied; stream marker IDs remain in source URIs. The
adapter can run locally against a fake S3 client and local JSONL files. The Glue
driver and Step Functions workflow can also invoke this reader with the
`stream_manifest_uris` input; deployed execution remains unverified.

## Tests

The Spark tests use `local[1]`, temporary deterministic frames, and the current Python interpreter for Spark workers. They cover all six table paths, quarantine and rejection codes, a duplicate winner, decimal conversion, referential rejection, metrics reconciliation, schema mismatch, and event-window validation. The whole repository command is `python -m pytest -q`.

On this Windows development machine Spark prints a warning that Hadoop `winutils.exe` is absent. The local SQL transformations work without it; the warning is not evidence of AWS behavior. Spark tests take longer than the generator suite because each validation uses real Spark plans.

## AWS Glue handoff — human developer owns these steps

The implementation uses Spark 3.5 APIs (`try_to_timestamp`, higher-order array filtering). AWS currently lists Glue 5.1 with Spark 3.5.6 and Python 3.11; Glue 6.0 uses Spark 4.1.1. Use Glue 5.1 for the initial compatibility target unless the project deliberately upgrades and revalidates on Spark 4.x. See [AWS Glue version compatibility](https://docs.aws.amazon.com/glue/latest/dg/add-job.html).

The job artifacts are ready for a human-operated AWS deployment. Build and upload the Spark library, upload the driver, then deploy `../infrastructure/glue-silver-job.yaml` with an existing least-privilege Glue role. The template's initial configuration is:

| Setting | Proposed value |
|---|---|
| Service / region | AWS Glue for Spark / `ap-south-1` |
| Job name | `aegisflow-silver-batch-dev` |
| Glue version | `5.1` (Spark 3.5.6, Python 3.11) |
| Worker type / count | `G.1X`, 2 workers initially; tune only from measured runs |
| Execution | On demand; no continuous streaming worker |
| Script location | `<existing-bucket>/aegisflow/scripts/silver_batch_job.py` |
| Input | An existing Bronze completion manifest and the manifest's Parquet keys |
| Output | Unique attempt prefix under `attempts/`; publish output/quality marker last |
| Parameters | `MANIFEST_URI` and `BATCH_ID` from Step Functions; output bucket/prefix and catalog database in Glue job defaults |
| Role permissions | `s3:GetObject` for Bronze manifest/data, script/library artifacts, and (for streaming runs) Lambda completion markers/accepted JSONL objects; `s3:PutObject` for Silver/quarantine outputs and publication marker; `s3:DeleteObject` only for `attempts/*` output objects as required by Glue's S3 target commit; `s3:ListBucket` scoped to relevant input/output prefixes; Glue Catalog table/partition CRUD in `aegisflow_silver`; Glue/CloudWatch logging. Do not grant delete access to Bronze inputs or publication markers. |

Package the library with `python scripts/package_glue_job.py --output dist/aegisflow_silver_lib.zip`; upload that ZIP and `processing/glue/silver_batch_job.py` to the existing artifact bucket. Deploy the Glue job stack with `JobRoleArn`, artifact locations, `SilverLibraryS3Uri`, `OutputBucket`, and `OutputPrefix`. Then deploy the Step Functions stack with the same job name. Grant the Glue role Catalog permissions to create/get the tables and partitions in `aegisflow_silver`. The marker is the publication pointer to the current successful run; the Gold views use it to ignore unmarked attempts. Old attempt files and catalog partitions remain available for a separately managed retention cleanup.

After deployment, validate accepted/rejected row counts and reason codes against the local fixtures, inspect S3 keys and metadata, verify that a failed attempt does not publish a completion marker, and query sample Parquet with Athena only after Catalog registration. Glue is billed while running; use the configured two-worker on-demand job and check AWS Budgets/Cost Explorer. Do not create a NAT gateway for this S3-only path. Cleanup should delete only the dedicated demonstration prefixes after confirming no workflow consumes them.
