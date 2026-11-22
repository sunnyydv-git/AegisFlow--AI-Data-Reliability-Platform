# Local End-to-End Runbook

**Status:** Locally testable; no AWS access is required. The Spark Parquet-write
integration test runs on Linux CI. On Windows, it requires a compatible
`winutils.exe`; see the platform note below.

## Prerequisites

- Python 3.10 or newer.
- Java 17 for the tested PySpark setup.
- Generator dependencies and the project Spark extra.
- A small generator dataset under `data/dev/`.

From the repository root:

```powershell
python -m pip install -r synthetic_data/requirements.txt
python -m pip install -e ".[spark]"
```

Generate a deterministic development dataset if one is not already available:

```powershell
Push-Location synthetic_data
python -m generator.main --config generator/config/dev.yaml
Pop-Location
```

## Run the complete local batch

```powershell
python -m scripts.run_local_pipeline `
  --source data/dev `
  --bronze-root data/bronze-local `
  --output-root data/silver-local `
  --batch-id local-dev-2026-11-22 `
  --ingest-date 2026-11-22
```

The runner stages Parquet files under an immutable local Bronze batch, reads
only the staged manifest inventory, executes the six Silver transformations,
writes accepted and quarantined Parquet under a unique attempt ID, reconciles
row counts, and publishes the batch marker atomically last. Review:

- `data/bronze-local/_manifests/batch_id=local-dev-2026-11-22.json`
- `data/silver-local/_manifests/batch_id=local-dev-2026-11-22.json`
- `data/silver-local/attempts/batch_id=local-dev-2026-11-22/run_id=<attempt>/`

Reusing the same batch ID, ingestion date, and source bytes is safe. Changed
input under that batch ID fails closed. A successful replay writes a new
attempt and atomically changes the marker pointer. Local data directories are
ignored by Git.

To run all automated tests and local AWS-definition checks:

```powershell
python -m pytest -q
python scripts/validate_aws_definitions.py
```

## Windows Spark file writes

Spark transformations run without Hadoop native binaries, but local Spark file
output uses Hadoop's Windows permission helpers. If `HADOOP_HOME` points to a
missing directory or lacks a compatible `bin/winutils.exe`, Spark Parquet writes
fail before a marker can be created. Configure a compatible Hadoop home or run
the end-to-end command under WSL/Linux. Do not add Hadoop binaries to this
repository. GitHub Actions runs the Parquet-write integration test on Ubuntu.

## Expected limitations

- This runner exercises the local Bronze and Silver path only. It does not
  create AWS resources, register Glue Catalog tables, run Athena, or execute
  Step Functions.
- The output consists of accepted and quarantined Silver Parquet plus quality
  counts. Gold is currently defined as Athena views over the Catalog-backed
  Silver tables.
- Generated development data is small and does not support production file
  sizing or performance claims.
