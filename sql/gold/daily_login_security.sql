CREATE OR REPLACE VIEW aegisflow_gold.daily_login_security AS
SELECT
    CAST(event_timestamp AS DATE) AS event_date,
    country,
    authentication_method,
    COUNT(*) AS login_event_count,
    SUM(CASE WHEN login_status = 'FAILED' THEN 1 ELSE 0 END) AS failed_login_count,
    SUM(CASE WHEN login_status = 'SUCCESS' THEN 1 ELSE 0 END) AS successful_login_count,
    COUNT(DISTINCT customer_id) AS distinct_customer_count
FROM aegisflow_silver.login_events AS l
JOIN aegisflow_silver.batch_publications AS p
    ON p.batch_id = l.batch_id
    AND p.glue_job_run_id = l.run_id
    AND p.status = 'SUCCEEDED'
GROUP BY
    CAST(l.event_timestamp AS DATE),
    l.country,
    l.authentication_method;
