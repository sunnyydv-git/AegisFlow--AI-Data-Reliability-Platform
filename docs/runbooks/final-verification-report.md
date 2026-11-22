# AegisFlow verification report

**Updated:** 2026-11-22

**Full-suite revision:** `58e042c`

**Focused streaming integration revision:** `e2439a0`

**Overall status:** Locally tested; hosted CI and AWS end-to-end verification are
still outstanding.

## Evidence captured locally

| Area | Result | Evidence / limitation |
|---|---|---|
| Python syntax | Passed | `python -m compileall -q ingestion processing synthetic_data tests scripts` |
| AWS definition structure | Passed | `python scripts/validate_aws_definitions.py` parsed the CloudFormation YAML, ASL JSON, state references, substitutions, and marker-publication SQL gates. |
| Repository test suite | 133 passed, 1 skipped | `.venv\Scripts\python.exe -m pytest -q` at `58e042c`; completed in 115.91 seconds on Windows. |
| Streaming-to-Silver integration | Passed | The updated Spark test also ran directly at `e2439a0`: 1 passed in 31.52 seconds. |
| Local Parquet-write E2E test | Skipped on this host | Windows Hadoop `winutils.exe` is missing at the configured `HADOOP_HOME`; the test is configured for Ubuntu CI. |
| Streaming marker and Glue input selection | Passed | Unit tests cover malformed markers, duplicate IDs, Parquet batch compatibility, stream-plus-dimension inputs, and missing dimensions. |
| Git whitespace check | Passed | `git diff --check` before each milestone commit. |
| Ruff lint/format and pip-audit | Not run locally | Ruff is not installed in the local virtual environment and package network access is restricted. GitHub Actions installs and runs these checks. |
| Hosted GitHub Actions | Not confirmed | The Actions page/API could not be fetched from this environment. Check the latest `main` workflow run. |
| AWS deployment and runtime | Not performed | AWS account access and console operations belong to the human developer. No AWS resource or service behavior is claimed as verified. |

## AWS evidence still required

Follow [`aws-console-handoff.md`](aws-console-handoff.md) and attach the
execution evidence for each row before marking it verified.

| Path | Required evidence |
|---|---|
| S3 batch ingestion | Bronze manifest, object checksums, and a replay showing unchanged source bytes are accepted while changed bytes fail closed. |
| Glue Silver | Successful Glue run; Silver and quarantine output locations; row reconciliation; Glue Catalog partitions; and a completion marker written only after success. |
| Gold/Athena | Successful creation and execution of all four Gold views, with representative counts and grouped totals compared to Silver. |
| Kinesis/Lambda | Bounded producer run; Lambda success; accepted/quarantined counts; checksummed JSONL and marker-last S3 objects; and iterator-age/error alarm behavior. |
| Streaming Silver orchestration | Step Functions execution using a Bronze dimension manifest plus `stream_manifest_uris`; verified stream checksum handling, Silver/quarantine output, and marker-last publication. |
| Monitoring and recovery | CloudWatch EMF data-quality metrics and alarms observed; one controlled failure and recovery/replay documented. |
| Cost and cleanup | Cost Explorer/Budget review, temporary stream shutdown, and evidence that only dedicated demo prefixes/resources were removed or intentionally retained. |

The account owner should use a small deterministic dataset, the on-demand Glue
configuration in `processing/README.md`, and the existing $20 monthly review
threshold as an alert rather than a spending cap. Do not enable EventBridge
scheduling until batch replay and marker replacement behavior has been proven
in AWS.

## Next completion gates

1. Confirm GitHub Actions passes lint, format, dependency audit, definition
   validation, and tests for `58e042c`.
2. Execute and record the AWS checks above using the console handoff.
3. Update this report with timestamps, run IDs, and links or screenshots for
   the evidence. Mark only demonstrated behavior as AWS verified.
4. Remove temporary demonstration resources or record the reason they remain.
