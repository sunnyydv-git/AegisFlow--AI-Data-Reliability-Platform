CREATE OR REPLACE VIEW aegisflow_gold.daily_transaction_summary AS
SELECT
    CAST(t.transaction_timestamp AS DATE) AS transaction_date,
    t.currency,
    t.country,
    t.status,
    t.channel,
    t.payment_method,
    COUNT(*) AS transaction_count,
    SUM(t.amount) AS total_amount,
    AVG(t.amount) AS average_amount,
    MIN(t.amount) AS minimum_amount,
    MAX(t.amount) AS maximum_amount
FROM aegisflow_silver.transactions AS t
JOIN aegisflow_silver.batch_publications AS p
    ON p.batch_id = t.batch_id
    AND p.glue_job_run_id = t.run_id
    AND p.status = 'SUCCEEDED'
GROUP BY
    CAST(t.transaction_timestamp AS DATE),
    t.currency,
    t.country,
    t.status,
    t.channel,
    t.payment_method;
