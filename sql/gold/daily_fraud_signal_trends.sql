CREATE OR REPLACE VIEW aegisflow_gold.daily_fraud_signal_trends AS
SELECT
    CAST(detected_at AS DATE) AS detected_date,
    signal_type,
    severity,
    COUNT(*) AS signal_count,
    COUNT(DISTINCT transaction_id) AS distinct_transaction_count,
    AVG(signal_value) AS average_signal_value,
    MIN(signal_value) AS minimum_signal_value,
    MAX(signal_value) AS maximum_signal_value
FROM aegisflow_silver.fraud_signals AS f
JOIN aegisflow_silver.batch_publications AS p
    ON p.batch_id = f.batch_id
    AND p.glue_job_run_id = f.run_id
    AND p.status = 'SUCCEEDED'
GROUP BY
    CAST(f.detected_at AS DATE),
    f.signal_type,
    f.severity;
