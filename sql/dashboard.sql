-- Reference SQL: replace YOUR_GCP_PROJECT and mec360 with your configured project/dataset.
-- KPI: order reconciliation status. Cancelled orders with no obligations remain visible.
SELECT business_date,
       COUNT(*) AS total_orders,
       COUNTIF(order_status = 'CANCELLED' AND obligation_count = 0) AS cancelled_no_activity,
       COUNTIF(obligation_count > 0 AND exception_count = 0) AS matched_orders,
       COUNTIF(exception_count > 0) AS exception_orders,
       SAFE_DIVIDE(COUNTIF(obligation_count > 0 AND exception_count = 0),
                   COUNTIF(obligation_count > 0)) AS match_rate
FROM `YOUR_GCP_PROJECT.mec360.verified_orders`
GROUP BY business_date
ORDER BY business_date DESC;

-- Exception categories: one obligation may contribute to multiple categories.
SELECT business_date, code, COUNT(*) AS affected_obligations
FROM `YOUR_GCP_PROJECT.mec360.verified_findings`,
UNNEST(exception_codes) AS code
GROUP BY business_date, code
ORDER BY business_date DESC, affected_obligations DESC;

-- Financial control totals. Missing amounts count as zero for the comparison,
-- while original NULL amounts remain visible in the investigation table.
SELECT business_date,
       SUM(COALESCE(expected_paise, 0)) / 100.0 AS expected_inr,
       SUM(COALESCE(invoiced_paise, 0)) / 100.0 AS invoiced_inr,
       SUM(COALESCE(posted_paise, 0)) / 100.0 AS posted_inr,
       SUM(COALESCE(expected_paise, 0) - COALESCE(posted_paise, 0)) / 100.0 AS net_posting_gap_inr
FROM `YOUR_GCP_PROJECT.mec360.verified_findings`
GROUP BY business_date
ORDER BY business_date DESC;

-- Investigation table (including orphan obligations).
SELECT business_date, order_id, obligation_id, priority,
       ARRAY_TO_STRING(exception_codes, ', ') AS exceptions,
       expected_paise / 100.0 AS expected_inr,
       invoiced_paise / 100.0 AS invoiced_inr,
       posted_paise / 100.0 AS posted_inr
FROM `YOUR_GCP_PROJECT.mec360.verified_findings`
WHERE priority != 'NONE'
ORDER BY business_date DESC, IF(priority = 'HIGH', 0, 1), order_id, obligation_id;
