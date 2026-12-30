-- Reference SQL: replace YOUR_GCP_PROJECT and mec360 with your configured project/dataset.
-- Latest watchdog observation and freshness (independent of selected financial date).
SELECT expected_business_date, published_business_date, pipeline_status, freshness,
       airflow_health, monitoring_freshness, observed_at
FROM `YOUR_GCP_PROJECT.mec360.monitoring_health`;

-- Verified publication history. A loaded snapshot without a marker is not served.
SELECT business_date, revision, table_suffix, row_count, committed_at, execution_id
FROM `YOUR_GCP_PROJECT.mec360.publication_history`
ORDER BY business_date DESC, revision DESC;

-- Latest state for each observed Airflow execution.
SELECT *
FROM `YOUR_GCP_PROJECT.mec360.airflow_run_history`
ORDER BY observed_at DESC;

-- Named data quality checks and failure types.
SELECT business_date, execution_id, event, status, error_type,
       JSON_VALUE(payload_json, '$.details_json') AS check_details
FROM `YOUR_GCP_PROJECT.mec360.data_quality_results`;

-- RCA history (including failed, pending, and superseded assessments).
SELECT business_date, incident_id, execution_id, kind, status, summary, created_at,
       payload_json
FROM `YOUR_GCP_PROJECT.mec360.ai_rca_reports`
ORDER BY created_at DESC;
