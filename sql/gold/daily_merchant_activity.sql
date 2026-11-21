CREATE OR REPLACE VIEW aegisflow_gold.daily_merchant_activity AS
SELECT
    CAST(t.transaction_timestamp AS DATE) AS transaction_date,
    t.merchant_id,
    m.merchant_name,
    m.category AS merchant_category,
    m.merchant_risk,
    t.currency,
    COUNT(*) AS transaction_count,
    SUM(t.amount) AS total_amount,
    SUM(CASE WHEN t.status = 'SUCCESS' THEN 1 ELSE 0 END) AS successful_count,
    SUM(CASE WHEN t.status = 'FAILED' THEN 1 ELSE 0 END) AS failed_count,
    SUM(CASE WHEN t.status = 'DECLINED' THEN 1 ELSE 0 END) AS declined_count
FROM aegisflow_silver.transactions AS t
JOIN aegisflow_silver.merchants AS m
    ON t.merchant_id = m.merchant_id
GROUP BY
    CAST(t.transaction_timestamp AS DATE),
    t.merchant_id,
    m.merchant_name,
    m.category,
    m.merchant_risk,
    t.currency;
