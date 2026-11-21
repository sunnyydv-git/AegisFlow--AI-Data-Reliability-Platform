# Silver processing

## Status

Six PySpark Silver transformations and record-level quality reporting are implemented and locally tested with PySpark 3.5.9. AWS Glue execution and S3 Silver/quarantine publication are not implemented or verified. Initial Gold Athena view definitions are in `../sql/gold/` but have not been deployed.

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

The accepted dimensions are used as Spark broadcast lookup relations for referential and temporal validation. `transform_batch()` returns lazy DataFrames; the caller controls when and where to materialize them. Reprocessing and publication markers are handled by the ingestion/output layer, not by this transformation function.

Stable reason codes include `REQUIRED_CUSTOMER_ID`, `INVALID_TRANSACTION_TIMESTAMP`, `TRANSACTION_TIMESTAMP_AT_OR_AFTER_WINDOW_END`, `INVALID_AMOUNT`, `DUPLICATE_KEY`, `UNKNOWN_DEVICE_ID`, and `UNKNOWN_TRANSACTION_ID`. The implementation applies dataset-specific codes for nulls, domains, date parsing, references, and temporal relationships.

## Local setup and execution

Install the existing generator dependencies and the optional Spark extra:

```powershell
python -m pip install -r synthetic_data/requirements.txt
python -m pip install -e ".[spark]"
python -m pytest tests/test_silver_transform.py -q
```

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

That snippet shows reading inputs only. Call `transform_batch(datasets, manifest.batch_id, event_start="2026-01-01", event_end="2026-09-01")`; datasets absent from the manifest are filled with typed empty DataFrames. It may use the manifest's `bronze_key` values with `s3://<bucket>/<prefix>/` instead of local paths. Persisting outputs and writing a Silver completion marker is the next implementation step.

## Tests

The Spark tests use `local[1]`, temporary deterministic frames, and the current Python interpreter for Spark workers. They cover all six table paths, quarantine and rejection codes, a duplicate winner, decimal conversion, referential rejection, metrics reconciliation, schema mismatch, and event-window validation. The whole repository command is `python -m pytest -q`.

On this Windows development machine Spark prints a warning that Hadoop `winutils.exe` is absent. The local SQL transformations work without it; the warning is not evidence of AWS behavior. Spark tests take longer than the generator suite because each validation uses real Spark plans.

## AWS Glue handoff — human developer owns these steps

The implementation uses Spark 3.5 APIs (`try_to_timestamp`, higher-order array filtering). AWS currently lists Glue 5.1 with Spark 3.5.6 and Python 3.11; Glue 6.0 uses Spark 4.1.1. Use Glue 5.1 for the initial compatibility target unless the project deliberately upgrades and revalidates on Spark 4.x. See [AWS Glue version compatibility](https://docs.aws.amazon.com/glue/latest/dg/add-job.html).

No job script/driver or S3 output writer is included yet, so create no Glue job until those are added. Proposed first low-cost job configuration for the next milestone:

| Setting | Proposed value |
|---|---|
| Service / region | AWS Glue for Spark / `ap-south-1` |
| Job name | `aegisflow-silver-batch-dev` |
| Glue version | `5.1` (Spark 3.5.6, Python 3.11) |
| Worker type / count | `G.1X`, 2 workers initially; tune only from measured runs |
| Execution | On demand; no continuous streaming worker |
| Script location | `<existing-bucket>/aegisflow/scripts/silver_job.py` (future artifact) |
| Input | An existing Bronze completion manifest and the manifest's Parquet keys |
| Output | Separate Silver and quarantine prefixes; write batch marker last |
| Parameters | Batch ID, manifest URI, Silver prefix, quarantine prefix, event-window bounds |
| Role permissions | `s3:GetObject` for Bronze/manifest, `s3:PutObject` for Silver/quarantine/marker, Glue/CloudWatch logging; no delete permission unless overwrite-based publication is deliberately selected |

Start only after the writer/driver exists. Validate accepted/rejected row counts and reason codes against the local fixture, inspect S3 keys and metadata, query sample Parquet with Athena only in a later milestone, then stop the job. Glue is billed while running; use the smallest short-lived job and check AWS Budgets/Cost Explorer. Do not create a NAT gateway for this S3-only path. Cleanup should delete only the dedicated demonstration prefixes after confirming no workflow consumes them.
