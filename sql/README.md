# SQL and Gold views

`gold/` contains Athena engine 3 `CREATE OR REPLACE VIEW` definitions for four
batch-oriented summaries over accepted Silver records:

- `daily_transaction_summary`: transaction count and monetary measures grouped
  by UTC day, currency, country, status, channel, and payment method.
- `daily_merchant_activity`: daily merchant volume and amount, retaining the
  merchant's source risk tier and category as descriptive attributes.
- `daily_login_security`: daily login volume and failed-login counts by country
  and authentication method.
- `daily_fraud_signal_trends`: detected signal counts and values by UTC day,
  type, and severity.

## Catalog assumptions

Create/register the accepted Silver tables as `aegisflow_silver.customers`,
`merchants`, `devices`, `transactions`, `login_events`, and `fraud_signals`.
Create the target database with `CREATE DATABASE IF NOT EXISTS aegisflow_gold;`
before running the scripts in `gold/`. Each script creates its view in
`aegisflow_gold`. Change the database names in the SQL if the catalog uses
different names. The source Silver contract provides typed `date`, `timestamp`,
`decimal(18,2)`, and categorical fields used by these views.

The view SQL does not create Glue tables, publish data, or deploy AWS resources.
It also does not infer fraud truth: signal counts are detector output counts,
and merchant/customer risk fields are synthetic attributes. Monetary measures
remain grouped by currency; there is no exchange-rate source.

## Gold storage decision

For the first Gold milestone, use Athena logical views over Silver rather than
copying aggregate data into another Parquet or Iceberg layer. This avoids an
extra write and refresh workflow for the small portfolio dataset and keeps
definitions reviewable as SQL. Athena evaluates a view query when it is read;
these views do not materialize results or reduce scans by themselves. Revisit
materialized Parquet/CTAS or Iceberg tables only after measured query latency,
scan volume, and update requirements justify their storage and refresh costs.

## Local review

Review the SQL definitions and their group-by grain locally. After the Silver
tables and Glue Catalog are available, deploy the view scripts in Athena engine
3 and compare a few grouped totals with the corresponding Silver rows. No AWS
execution has been performed for this repository milestone.
