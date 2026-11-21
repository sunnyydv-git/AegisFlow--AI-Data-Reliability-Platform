CREATE OR REPLACE VIEW aegisflow_gold.daily_transaction_summary AS
SELECT
    CAST(transaction_timestamp AS DATE) AS transaction_date,
    currency,
    country,
    status,
    channel,
    payment_method,
    COUNT(*) AS transaction_count,
    SUM(amount) AS total_amount,
    AVG(amount) AS average_amount,
    MIN(amount) AS minimum_amount,
    MAX(amount) AS maximum_amount
FROM aegisflow_silver.transactions
GROUP BY
    CAST(transaction_timestamp AS DATE),
    currency,
    country,
    status,
    channel,
    payment_method;
