# Data quality

The current validation and quarantine implementation lives with the Spark
Silver transformations in [`../processing/silver/`](../processing/silver/), so
the rule logic and dataset-specific schemas stay together. The rules cover all
six generator datasets, deterministic primary-key deduplication, required and
domain checks, timestamp/range validation, referential integrity, rejection
reason codes, and batch-level counts.

The exact source fields and Silver semantics are documented in
[`../docs/data-model/source-to-silver-contracts.md`](../docs/data-model/source-to-silver-contracts.md).
Local PySpark tests are in [`../tests/test_silver_transform.py`](../tests/test_silver_transform.py).
The Glue job publishes reconciled quality counts to its completion marker and
CloudWatch EMF only after a successful marker write.

There is no second rules engine under `data_quality/` yet. Keep a separate
package here only if quality rules become reusable across multiple processing
engines; do not duplicate the existing Spark contracts.

\n
