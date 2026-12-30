"""Provision and upgrade the local analyst-facing MEC360 dashboard."""

import argparse
import json
import re
from dataclasses import dataclass, field
from getpass import getpass

import httpx

from mec360.cloud import PREFIX, WAREHOUSE, ensure_billing_disabled

BASE_URL = "http://127.0.0.1:3001"
DATABASE_ID = WAREHOUSE.metabase_database_id
COLLECTION = "MEC360 2.0 Intelligence"
DASHBOARD = "MEC360 2.0 – Pipeline & Financial Intelligence"
ORDERS = f"`{PREFIX}.verified_orders`"
FINDINGS = f"`{PREFIX}.verified_findings`"
RCA = f"`{PREFIX}.ai_rca_reports`"
HEALTH = f"`{PREFIX}.monitoring_health`"
TABS = ("Overview", "Exception workbench", "Financial RCA", "Operations & RCA")


@dataclass(frozen=True)
class Question:
    name: str
    query: str
    display: str
    tab: str
    row: int
    col: int
    width: int
    height: int
    settings: dict = field(default_factory=dict)
    description: str = ""


def date_filter(table: str, column: str = "business_date") -> str:
    return (
        f"{column} = COALESCE([[CAST({{{{business_date}}}} AS DATE),]] NULL, "
        f"(SELECT MAX(business_date) FROM {table}))"
    )


def table_style(columns, wrap=()):
    return {
        "table.column_widths": [width for _, _, width in columns],
        "column_settings": {
            json.dumps(["name", name], separators=(",", ":")): {
                "column_title": title,
                **({"text_wrapping": True} if name in wrap else {}),
            }
            for name, title, _ in columns
        },
    }


def graph(dimension, metric, color):
    return {
        "graph.dimensions": [dimension],
        "graph.metrics": [metric],
        "graph.colors": [color],
        "graph.show_values": True,
        "graph.x_axis.title_text": {"revision_label": "Revision", "exception": "Exception"}.get(
            dimension, dimension
        ),
        "graph.y_axis.title_text": metric.replace("_", " ").capitalize(),
    }


def rca_detail_query(financial: bool) -> str:
    # Completed assessments remain readable after later failures or incident closure.
    where = (
        "kind='FINANCIAL_EXCEPTION' AND status='COMPLETE' AND "
        + date_filter(FINDINGS, "SAFE_CAST(business_date AS DATE)")
        + " [[AND JSON_VALUE(payload_json,'$.obligation_id') = {{rca_obligation}}]]"
        if financial
        else "kind!='FINANCIAL_EXCEPTION' AND status='COMPLETE'"
    )
    return f"""
      WITH publication AS (
        SELECT execution_id, MAX(revision) AS revision
        FROM `{PREFIX}.publication_history` GROUP BY execution_id
      ), latest_attempt AS (
        SELECT incident_id, status AS latest_state FROM {RCA}
        QUALIFY ROW_NUMBER() OVER(PARTITION BY incident_id
          ORDER BY created_at DESC, report_id DESC)=1
      ), selected AS (
        SELECT r.*, p.revision, a.latest_state FROM {RCA} AS r
        LEFT JOIN publication AS p ON r.execution_id=p.execution_id
        LEFT JOIN latest_attempt AS a ON r.incident_id=a.incident_id
        WHERE {where}
        ORDER BY created_at DESC, report_id DESC LIMIT 1
      ), report_rows AS (
        SELECT 0 AS position, 'Investigation' AS section,
          CONCAT(business_date, ' | Revision ', COALESCE(CAST(revision AS STRING),'—'),
            ' | ', REPLACE(kind,'_',' '), ' | ', status,
            ' | ', COALESCE(model,'No model'), ' | ',
            FORMAT_TIMESTAMP('%d %b %H:%M IST',SAFE_CAST(created_at AS TIMESTAMP),
              'Asia/Kolkata')) AS detail FROM selected
        UNION ALL
        SELECT 1, 'Obligation / execution',
          COALESCE(JSON_VALUE(payload_json,'$.obligation_id'),execution_id,'Unknown')
          FROM selected
        UNION ALL
        SELECT 2, 'Confidence',
          COALESCE(JSON_VALUE(payload_json,'$.assessment.confidence'),'Not assessed')
          FROM selected
        UNION ALL
        SELECT 3, 'Summary', summary FROM selected
        UNION ALL
        SELECT 4, 'Cause certainty',
          COALESCE(JSON_VALUE(payload_json,'$.assessment.cause_status'),
            'Legacy report: not assessed') FROM selected
        UNION ALL
        SELECT 5, 'Verified financial impact', CONCAT(
          'Expected ₹ ', COALESCE(CAST(SAFE_CAST(JSON_VALUE(payload_json,
            '$.impact.expected_paise') AS NUMERIC)/100 AS STRING),'unknown'),
          ' | Invoiced ₹ ', COALESCE(CAST(SAFE_CAST(JSON_VALUE(payload_json,
            '$.impact.invoiced_paise') AS NUMERIC)/100 AS STRING),'unknown'),
          ' | Posted ₹ ', COALESCE(CAST(SAFE_CAST(JSON_VALUE(payload_json,
            '$.impact.posted_paise') AS NUMERIC)/100 AS STRING),'unknown'),
          ' | Invoice gap ₹ ', COALESCE(CAST(SAFE_CAST(JSON_VALUE(payload_json,
            '$.impact.invoice_gap_paise') AS NUMERIC)/100 AS STRING),'unknown'),
          ' | Posting gap ₹ ', COALESCE(CAST(SAFE_CAST(JSON_VALUE(payload_json,
            '$.impact.posting_gap_paise') AS NUMERIC)/100 AS STRING),'unknown'))
          FROM selected WHERE JSON_VALUE(payload_json,'$.impact.status')='VERIFIED_FINDING'
        UNION ALL
        SELECT 6, 'Financial impact', 'Not established by a verified finding'
          FROM selected WHERE COALESCE(JSON_VALUE(payload_json,'$.impact.status'),'UNKNOWN')
            !='VERIFIED_FINDING'
        UNION ALL
        SELECT 7, 'Remediation', 'Legacy or incomplete report: structured targets unavailable'
          FROM selected WHERE JSON_QUERY_ARRAY(payload_json,'$.assessment.remediation') IS NULL
        UNION ALL
        SELECT 8, 'Latest incident / attempt state', COALESCE(latest_state,'UNKNOWN')
          FROM selected
        UNION ALL
        SELECT 10+n*4, 'Fix target', CONCAT(
          JSON_VALUE(action,'$.target'), ' | Location: ', JSON_VALUE(action,'$.location'),
          ' | Suggested owner: ', JSON_VALUE(action,'$.suggested_owner'))
          FROM selected, UNNEST(JSON_QUERY_ARRAY(payload_json,'$.assessment.remediation'))
          AS action WITH OFFSET n
        UNION ALL
        SELECT 11+n*4, 'Action', JSON_VALUE(action,'$.action')
          FROM selected, UNNEST(JSON_QUERY_ARRAY(payload_json,'$.assessment.remediation'))
          AS action WITH OFFSET n
        UNION ALL
        SELECT 12+n*4, 'Validation', JSON_VALUE(action,'$.validation')
          FROM selected, UNNEST(JSON_QUERY_ARRAY(payload_json,'$.assessment.remediation'))
          AS action WITH OFFSET n
        UNION ALL
        SELECT 13+n*4, 'Action evidence',
          ARRAY_TO_STRING(JSON_VALUE_ARRAY(action,'$.evidence_ids'),', ')
          FROM selected, UNNEST(JSON_QUERY_ARRAY(payload_json,'$.assessment.remediation'))
          AS action WITH OFFSET n
        UNION ALL
        SELECT 30+n, 'Finding', CONCAT(JSON_VALUE(f,'$.statement'),
          '\\nEvidence: ', ARRAY_TO_STRING(JSON_VALUE_ARRAY(f,'$.evidence_ids'),', '))
          FROM selected, UNNEST(JSON_QUERY_ARRAY(payload_json,'$.assessment.findings'))
          AS f WITH OFFSET n
        UNION ALL
        SELECT 40+n, 'Recommended action', recommendation FROM selected,
          UNNEST(JSON_VALUE_ARRAY(payload_json,'$.assessment.recommendations'))
          AS recommendation WITH OFFSET n
        UNION ALL
        SELECT 50+n, 'Open question', open_question FROM selected,
          UNNEST(JSON_VALUE_ARRAY(payload_json,'$.assessment.unknowns')) AS open_question
          WITH OFFSET n
        UNION ALL
        SELECT 60, 'Report reference', report_id FROM selected
        UNION ALL
        SELECT 0, 'Investigation', 'No completed assessment yet; see the investigation queue.'
          FROM UNNEST([1]) AS singleton WHERE NOT EXISTS (SELECT 1 FROM selected)
      )
      SELECT r.section AS section, r.detail AS detail FROM report_rows AS r ORDER BY r.position
    """


def questions() -> list[Question]:
    overview, workbench, financial_rca, operations = TABS
    current = date_filter(ORDERS)
    findings = date_filter(FINDINGS)
    report_style = table_style(
        [("section", "Section", 150), ("detail", "Investigation detail", 700)], ("detail",)
    )
    return [
        Question(
            "Latest pipeline health and financial freshness",
            f"""SELECT CASE WHEN monitoring_freshness='CURRENT'
                THEN COALESCE(pipeline_status,'UNKNOWN') ELSE 'UNKNOWN' END AS pipeline,
              CASE WHEN monitoring_freshness='CURRENT' THEN COALESCE(freshness,'UNKNOWN')
                ELSE 'UNKNOWN' END AS data_freshness,
              COALESCE(expected_business_date,'Unknown') AS expected_date,
              COALESCE((SELECT CAST(MAX(business_date) AS STRING) FROM {FINDINGS}),
                'None') AS last_verified_date,
              COALESCE(monitoring_freshness,'UNKNOWN') AS monitor,
              FORMAT_TIMESTAMP('%d %b %H:%M',SAFE_CAST(observed_at AS TIMESTAMP),
                'Asia/Kolkata') AS checked_ist FROM {HEALTH}""",
            "table",
            overview,
            0,
            0,
            24,
            3,
            table_style(
                [
                    ("pipeline", "Pipeline", 110),
                    ("data_freshness", "Data freshness", 125),
                    ("expected_date", "Expected date", 120),
                    ("last_verified_date", "Last verified", 120),
                    ("monitor", "Monitor", 95),
                    ("checked_ist", "Checked (IST)", 115),
                ]
            ),
            "Live system status, independent of business date filter.",
        ),
        Question(
            "AI insights — current pipeline incident",
            f"""WITH current_incident AS (
              SELECT h.monitoring_freshness, h.pipeline_status, h.freshness,
                h.airflow_health, JSON_VALUE(h.payload_json,'$.warehouse_error') AS warehouse_error,
                r.status, r.summary, r.payload_json, r.model
              FROM {HEALTH} AS h
              LEFT JOIN {RCA} AS r
                ON r.kind!='FINANCIAL_EXCEPTION'
                AND r.business_date=h.expected_business_date
                AND r.execution_id IS NOT DISTINCT FROM h.execution_id
              QUALIFY ROW_NUMBER() OVER(ORDER BY r.created_at DESC,r.report_id DESC)=1
            ), present AS (
              SELECT *,
                CASE WHEN COALESCE(monitoring_freshness,'UNKNOWN')!='CURRENT'
                  THEN 'MONITOR UNKNOWN'
                  WHEN pipeline_status='SUCCESS' AND freshness='CURRENT'
                    AND airflow_health='HEALTHY' AND warehouse_error IS NULL
                  THEN 'NO ACTIVE INCIDENT'
                  WHEN status='SUPERSEDED' OR status IS NULL THEN 'AWAITING RCA'
                  ELSE status END AS rca_state
              FROM current_incident
            )
            SELECT rca_state,
              CASE WHEN rca_state='COMPLETE' THEN CONCAT(
                COALESCE(JSON_VALUE(payload_json,'$.assessment.confidence'),'Not assessed'),
                ' | ',COALESCE(model,'Model unknown')) ELSE '—' END AS confidence,
              CASE WHEN rca_state='COMPLETE' THEN COALESCE(
                JSON_VALUE(payload_json,'$.assessment.remediation[0].location'),
                JSON_VALUE(payload_json,'$.assessment.remediation[0].target'),'Not established')
                ELSE '—' END AS fix_location,
              CASE rca_state
                WHEN 'MONITOR UNKNOWN' THEN 'Monitor heartbeat unavailable or stale.'
                WHEN 'NO ACTIVE INCIDENT' THEN 'Latest pipeline and publication are healthy.'
                WHEN 'AWAITING RCA' THEN 'No matching current technical report yet.'
                ELSE COALESCE(summary,'No summary available') END AS finding,
              CASE WHEN rca_state='COMPLETE' THEN COALESCE(
                JSON_VALUE(payload_json,'$.assessment.remediation[0].action'),
                'See Operations & RCA') ELSE '—' END AS next_action
              FROM present""",
            "table",
            overview,
            3,
            0,
            24,
            5,
            table_style(
                [
                    ("rca_state", "Technical RCA", 135),
                    ("confidence", "Confidence / model", 160),
                    ("fix_location", "Fix location", 200),
                    ("finding", "Gemini finding", 340),
                    ("next_action", "Suggested action", 260),
                ],
                ("confidence", "fix_location", "finding", "next_action"),
            ),
            "Live incident for the monitored date and execution, independent of financial filters. "
            "Open Operations & RCA for evidence, validation and findings.",
        ),
        Question(
            "Total orders",
            f"SELECT IF(COUNT(*)=0,NULL,COUNT(*)) AS orders FROM {ORDERS} WHERE {current}",
            "scalar",
            overview,
            8,
            0,
            6,
            3,
        ),
        Question(
            "Matched active orders",
            "SELECT IF(COUNT(*)=0,NULL,COUNTIF(obligation_count>0 AND exception_count=0)) "
            f"AS matched FROM {ORDERS} WHERE {current}",
            "scalar",
            overview,
            8,
            6,
            6,
            3,
        ),
        Question(
            "Orders with exceptions",
            f"SELECT IF(COUNT(*)=0,NULL,COUNTIF(exception_count>0)) AS exceptions "
            f"FROM {ORDERS} WHERE {current}",
            "scalar",
            overview,
            8,
            12,
            6,
            3,
        ),
        Question(
            "Match rate (%)",
            "SELECT ROUND(100*SAFE_DIVIDE(COUNTIF(obligation_count>0 AND exception_count=0),"
            f"COUNTIF(obligation_count>0)),2) AS match_rate FROM {ORDERS} WHERE {current}",
            "scalar",
            overview,
            8,
            18,
            6,
            3,
            {"scalar.suffix": "%"},
            "Matched active orders divided by orders with financial obligations.",
        ),
        Question(
            "Financial control totals (INR)",
            f"""SELECT business_date AS selected_date, MAX(revision) AS revision,
              CAST(SUM(COALESCE(expected_paise,0)) AS NUMERIC)/100 AS expected_inr,
              CAST(SUM(COALESCE(invoiced_paise,0)) AS NUMERIC)/100 AS invoiced_inr,
              CAST(SUM(COALESCE(posted_paise,0)) AS NUMERIC)/100 AS posted_inr,
              CAST(SUM(COALESCE(expected_paise,0)-COALESCE(posted_paise,0))
                AS NUMERIC)/100 AS net_gap FROM {FINDINGS} WHERE {findings}
              GROUP BY business_date""",
            "table",
            overview,
            11,
            0,
            24,
            3,
            table_style(
                [
                    ("selected_date", "Business date", 125),
                    ("revision", "Rev.", 65),
                    ("expected_inr", "Expected ₹", 130),
                    ("invoiced_inr", "Invoiced ₹", 130),
                    ("posted_inr", "Posted ₹", 130),
                    ("net_gap", "Net gap ₹", 125),
                ]
            ),
            "Selected verified revision. Positive net gap = expected minus posted.",
        ),
        Question(
            "AI insights — completed financial investigations",
            f"""WITH completed AS (
              SELECT JSON_VALUE(r.payload_json,'$.obligation_id') AS obligation,
              p.revision, COALESCE(JSON_VALUE(r.payload_json,'$.assessment.confidence'),
                'Not assessed') AS confidence,
              COALESCE(JSON_VALUE(r.payload_json,'$.assessment.remediation[0].target'),
                'See Financial RCA') AS fix_target, r.summary
              FROM {RCA} AS r LEFT JOIN (
                SELECT execution_id,MAX(revision) AS revision
                FROM `{PREFIX}.publication_history` GROUP BY execution_id
              ) AS p ON r.execution_id=p.execution_id
              WHERE r.kind='FINANCIAL_EXCEPTION' AND r.status='COMPLETE'
                AND {date_filter(FINDINGS, "SAFE_CAST(r.business_date AS DATE)")}
              QUALIFY ROW_NUMBER() OVER(PARTITION BY r.incident_id
                ORDER BY r.created_at DESC,r.report_id DESC)=1
              ORDER BY r.created_at DESC LIMIT 3
              )
              SELECT c.obligation,c.revision,c.confidence,c.fix_target,c.summary
                FROM completed AS c
              UNION ALL
              SELECT '—', CAST(NULL AS INT64),'—','See Financial RCA',
                'No completed AI assessment for selected date. Check the investigation queue.'
              FROM UNNEST([1]) AS singleton WHERE NOT EXISTS (SELECT 1 FROM completed)""",
            "table",
            overview,
            14,
            0,
            24,
            6,
            table_style(
                [
                    ("obligation", "Obligation", 205),
                    ("revision", "Rev.", 65),
                    ("confidence", "Confidence", 95),
                    ("fix_target", "Fix target", 220),
                    ("summary", "Gemini finding", 450),
                ],
                ("fix_target", "summary"),
            ),
            "Latest completed advisory reports for the selected date, up to three. "
            "Open Financial RCA for evidence, actions and the latest attempt status.",
        ),
        Question(
            "Exception categories",
            f"""SELECT REPLACE(INITCAP(REPLACE(code,'_',' ')),'Irn','IRN') AS exception,
              COUNT(*) AS affected_obligations FROM {FINDINGS}, UNNEST(exception_codes) AS code
              WHERE {findings} GROUP BY exception ORDER BY affected_obligations DESC""",
            "row",
            overview,
            20,
            0,
            14,
            8,
            graph("exception", "affected_obligations", "#509EE3"),
            "One obligation may have multiple exception codes; categories are not additive.",
        ),
        Question(
            "Priority distribution",
            f"""SELECT priority, COUNT(*) AS orders FROM {ORDERS}
              WHERE {current} AND priority!='NONE' GROUP BY priority ORDER BY priority""",
            "pie",
            overview,
            20,
            14,
            10,
            8,
            {
                "pie.dimension": "priority",
                "pie.metric": "orders",
                "pie.colors": {"HIGH": "#E55353", "MEDIUM": "#E5A13D"},
            },
            "Unique affected orders by highest obligation priority.",
        ),
        Question(
            "Exception resolution across revisions",
            f"""SELECT CONCAT('R',CAST(revision AS STRING)) AS revision_label,
              COUNTIF(priority!='NONE' AND obligation_id IS NOT NULL) AS exception_obligations
              FROM `{PREFIX}.verified_revisions` WHERE {findings}
              GROUP BY revision ORDER BY revision""",
            "bar",
            workbench,
            0,
            0,
            16,
            7,
            graph("revision_label", "exception_obligations", "#E5A13D"),
            "Exception obligations per verified revision, not count of exception codes.",
        ),
        Question(
            "Open high-priority obligations",
            f"SELECT IF(COUNT(*)=0,NULL,COUNTIF(priority='HIGH')) AS high_priority "
            f"FROM {FINDINGS} WHERE {findings}",
            "scalar",
            workbench,
            0,
            16,
            8,
            3,
        ),
        Question(
            "Absolute posting variance (INR)",
            f"""SELECT CAST(SUM(ABS(COALESCE(expected_paise,0)-COALESCE(posted_paise,0)))
                AS NUMERIC)/100 AS absolute_gap FROM {FINDINGS} WHERE {findings}""",
            "scalar",
            workbench,
            3,
            16,
            8,
            4,
            {"scalar.prefix": "₹"},
            "Absolute obligation-level gaps; over- and under-postings cannot cancel.",
        ),
        Question(
            "Financial RCA queue",
            f"""SELECT COALESCE(JSON_VALUE(payload_json,'$.obligation_id'),'Unknown') AS obligation,
              status,
              CASE WHEN status='PENDING' THEN COALESCE(
                JSON_VALUE(payload_json,'$.pending_reason'),'Awaiting model; reason not recorded')
                WHEN status='FAILED' THEN COALESCE(JSON_VALUE(payload_json,'$.error_type'),
                  'Provider or validation failure') ELSE '—' END AS attempt_note,
              COUNTIF(status='COMPLETE') OVER(PARTITION BY incident_id)>0 AS report_available,
              SAFE_CAST(JSON_VALUE(payload_json,'$.provider_http_status') AS INT64)
                AS provider_http_status,
              COALESCE(JSON_VALUE(payload_json,'$.assessment.confidence'),'—') AS confidence,
              p.revision,
              FORMAT_TIMESTAMP('%d %b %H:%M',SAFE_CAST(created_at AS TIMESTAMP),
                'Asia/Kolkata') AS created_ist
              FROM {RCA} AS r LEFT JOIN (
                SELECT execution_id,MAX(revision) AS revision
                FROM `{PREFIX}.publication_history` GROUP BY execution_id
              ) AS p ON r.execution_id=p.execution_id WHERE kind='FINANCIAL_EXCEPTION'
              AND {date_filter(FINDINGS, "SAFE_CAST(business_date AS DATE)")}
              QUALIFY ROW_NUMBER() OVER(PARTITION BY incident_id
                ORDER BY created_at DESC,report_id DESC)=1 ORDER BY obligation""",
            "table",
            financial_rca,
            0,
            0,
            24,
            5,
            table_style(
                [
                    ("obligation", "Obligation", 210),
                    ("status", "Latest attempt", 110),
                    ("attempt_note", "Reason / status detail", 190),
                    ("report_available", "Report available", 120),
                    ("provider_http_status", "HTTP status", 95),
                    ("confidence", "Latest confidence", 110),
                    ("revision", "Revision", 90),
                    ("created_ist", "Created (IST)", 130),
                ],
                ("attempt_note",),
            ),
            "Latest attempt per incident; at most three selected high-priority obligations per "
            "publication, subject to model quota. Pending does not indicate no financial issue.",
        ),
        Question(
            "Exception investigation tracker",
            f"""SELECT obligation_id, priority, ARRAY_TO_STRING(exception_codes,', ') AS exceptions,
              CAST(expected_paise AS NUMERIC)/100 AS expected_inr,
              CAST(invoiced_paise AS NUMERIC)/100 AS invoiced_inr,
              CAST(posted_paise AS NUMERIC)/100 AS posted_inr,
              CAST(expected_paise-invoiced_paise AS NUMERIC)/100 AS invoice_gap_inr,
              CAST(expected_paise-posted_paise AS NUMERIC)/100 AS posting_gap_inr
              FROM {FINDINGS} WHERE {findings} AND priority!='NONE'
              [[AND priority = {{{{priority}}}}]]
              ORDER BY IF(priority='HIGH',0,1),
              GREATEST(ABS(COALESCE(expected_paise,0)-COALESCE(posted_paise,0)),
                ABS(COALESCE(expected_paise,0)-COALESCE(invoiced_paise,0))) DESC, obligation_id""",
            "table",
            workbench,
            7,
            0,
            24,
            10,
            table_style(
                [
                    ("obligation_id", "Obligation", 205),
                    ("priority", "Priority", 80),
                    ("exceptions", "Exception codes", 260),
                    ("expected_inr", "Expected ₹", 110),
                    ("invoiced_inr", "Invoiced ₹", 110),
                    ("posted_inr", "Posted ₹", 110),
                    ("invoice_gap_inr", "Invoice gap ₹", 105),
                    ("posting_gap_inr", "Posting gap ₹", 105),
                ],
                ("exceptions",),
            ),
            "One row per obligation. Gaps are expected minus actual; missing values remain blank. "
            "Ranking uses zero only for an absent amount, not as a repaired financial value.",
        ),
        Question(
            "Latest completed financial RCA",
            rca_detail_query(True),
            "table",
            financial_rca,
            5,
            0,
            24,
            17,
            report_style,
            "Latest completed assessment for selected date and optional obligation; "
            "check for subsequent "
            "attempts. AI output is advisory.",
        ),
        Question(
            "Pipeline observation details",
            f"""SELECT COALESCE(expected_business_date,'Unknown') AS expected_date,
              CASE WHEN monitoring_freshness='CURRENT' THEN COALESCE(airflow_health,'UNKNOWN')
                ELSE 'UNKNOWN' END AS airflow,
              COALESCE(monitoring_freshness,'UNKNOWN') AS heartbeat,
              CASE WHEN monitoring_freshness='CURRENT' THEN
                COALESCE(JSON_VALUE(payload_json,'$.warehouse_error'),'None')
                ELSE 'Unknown' END AS warehouse_error,
              FORMAT_TIMESTAMP('%d %b %H:%M:%S',SAFE_CAST(observed_at AS TIMESTAMP),
                'Asia/Kolkata') AS checked_ist, COALESCE(execution_id,'Unknown') AS execution_id
              FROM {HEALTH}""",
            "table",
            operations,
            0,
            0,
            24,
            3,
            table_style(
                [
                    ("expected_date", "Business date", 110),
                    ("airflow", "Airflow", 95),
                    ("heartbeat", "Heartbeat", 95),
                    ("warehouse_error", "Warehouse error", 135),
                    ("checked_ist", "Checked (IST)", 125),
                    ("execution_id", "Execution ID", 240),
                ],
                ("execution_id", "warehouse_error"),
            ),
        ),
        Question(
            "Latest technical RCA",
            rca_detail_query(False),
            "table",
            operations,
            3,
            0,
            24,
            12,
            report_style,
            "Latest completed technical assessment; closure/attempt status is shown separately. "
            "Recent RCA investigations lists newer incidents without completed assessments.",
        ),
        Question(
            "Recent RCA investigations",
            f"""SELECT business_date, REPLACE(kind,'_',' ') AS incident_type, status,
              COALESCE(JSON_VALUE(payload_json,'$.assessment.confidence'),'—') AS confidence,
              COALESCE(JSON_VALUE(payload_json,'$.obligation_id'),execution_id,'Unknown')
                AS reference,
              FORMAT_TIMESTAMP('%d %b %H:%M',SAFE_CAST(created_at AS TIMESTAMP),
                'Asia/Kolkata') AS created_ist FROM {RCA}
              QUALIFY ROW_NUMBER() OVER(PARTITION BY incident_id
                ORDER BY created_at DESC,report_id DESC)=1
              ORDER BY created_at DESC LIMIT 30""",
            "table",
            operations,
            15,
            0,
            24,
            7,
            table_style(
                [
                    ("business_date", "Business date", 110),
                    ("incident_type", "Incident", 170),
                    ("status", "State", 95),
                    ("confidence", "Confidence", 95),
                    ("reference", "Obligation / execution", 210),
                    ("created_ist", "Created (IST)", 120),
                ],
                ("incident_type", "reference"),
            ),
            "Latest state for each incident, rather than repeated pending rows.",
        ),
        Question(
            "Airflow task states",
            f"""WITH observed AS (
              SELECT expected_business_date, observed_at,
                JSON_VALUE(run,'$.execution_id') AS execution_id,
                JSON_VALUE(run,'$.task_lookup') AS task_lookup,
                JSON_VALUE(task,'$.task_id') AS task_id,
                JSON_VALUE(task,'$.state') AS task_state,
                SAFE_CAST(JSON_VALUE(task,'$.try_number') AS INT64) AS try_number,
                SAFE_CAST(JSON_VALUE(task,'$.duration') AS FLOAT64) AS reported_seconds,
                SAFE_CAST(JSON_VALUE(task,'$.start_date') AS TIMESTAMP) AS started_at,
                SAFE_CAST(JSON_VALUE(task,'$.end_date') AS TIMESTAMP) AS finished_at
              FROM `{PREFIX}.pipeline_runs`,
                UNNEST(JSON_QUERY_ARRAY(payload_json,'$.runs')) AS run,
                UNNEST(JSON_QUERY_ARRAY(run,'$.tasks')) AS task
              QUALIFY ROW_NUMBER() OVER(PARTITION BY JSON_VALUE(run,'$.execution_id'),
                JSON_VALUE(task,'$.task_id'),JSON_VALUE(task,'$.map_index')
                ORDER BY observed_at DESC,observation_id DESC)=1
              ), timing AS (
                SELECT *, TIMESTAMP_DIFF(finished_at,started_at,MICROSECOND)/1000000
                  AS elapsed_seconds FROM observed
              )
              SELECT expected_business_date,task_id,task_state,try_number,
                ROUND(CASE WHEN elapsed_seconds>=0 THEN elapsed_seconds END,1) AS elapsed_seconds,
                ROUND(reported_seconds,1) AS reported_seconds,
                CASE WHEN reported_seconds<0 OR elapsed_seconds<0 THEN 'INVALID_SOURCE_TIMING'
                  WHEN reported_seconds IS NULL OR elapsed_seconds IS NULL THEN 'NOT_REPORTED'
                  WHEN ABS(reported_seconds-elapsed_seconds)>1 THEN 'TIMING_MISMATCH'
                  ELSE 'CONSISTENT' END AS timing_quality,
                task_lookup,execution_id FROM timing
              ORDER BY observed_at DESC,execution_id,task_id LIMIT 80""",
            "table",
            operations,
            22,
            0,
            24,
            7,
            table_style(
                [
                    ("expected_business_date", "Business date", 115),
                    ("task_id", "Task", 170),
                    ("task_state", "State", 100),
                    ("try_number", "Try", 65),
                    ("elapsed_seconds", "Elapsed (s)", 105),
                    ("reported_seconds", "Airflow (s)", 105),
                    ("timing_quality", "Timing quality", 150),
                    ("task_lookup", "Lookup", 100),
                    ("execution_id", "Execution", 220),
                ],
                ("execution_id",),
            ),
            "Elapsed seconds are derived from reported timestamps; Airflow duration is retained "
            "separately. Negative or inconsistent timings are flagged, never silently corrected.",
        ),
        Question(
            "Airflow native attempt diagnostics",
            f"""SELECT expected_business_date, task_id, attempt, log_status, error_types,
              signals, project_locations FROM `{PREFIX}.airflow_attempt_diagnostics`
              ORDER BY observed_at DESC, execution_id, task_id, attempt DESC LIMIT 80""",
            "table",
            operations,
            29,
            0,
            24,
            10,
            table_style(
                [
                    ("expected_business_date", "Date", 110),
                    ("task_id", "Task", 150),
                    ("attempt", "Try", 60),
                    ("log_status", "Log retrieval", 110),
                    ("error_types", "Error types", 170),
                    ("signals", "Signals", 150),
                    ("project_locations", "Project locations", 220),
                ],
                ("error_types", "signals", "project_locations"),
            ),
            "Bounded native log diagnostics. Raw log text and secrets are never exported.",
        ),
        Question(
            "Latest technical events",
            f"""SELECT FORMAT_TIMESTAMP('%d %b %H:%M:%S',SAFE_CAST(occurred_at AS TIMESTAMP),
              'Asia/Kolkata') AS occurred_ist,business_date,task,layer,event,status,error_type
              FROM `{PREFIX}.task_logs` WHERE status IN ('FAILED','RETRYING')
              ORDER BY occurred_at DESC LIMIT 50""",
            "table",
            operations,
            39,
            0,
            24,
            7,
            table_style(
                [
                    ("occurred_ist", "Occurred (IST)", 130),
                    ("business_date", "Business date", 110),
                    ("task", "Task", 135),
                    ("layer", "Layer", 95),
                    ("event", "Event", 125),
                    ("status", "State", 85),
                    ("error_type", "Error", 140),
                ],
                ("task", "event", "error_type"),
            ),
        ),
    ]


def request(client: httpx.Client, method: str, path: str, **kwargs):
    response = client.request(method, path, **kwargs)
    if not response.is_success:
        detail = ""
        if response.status_code == 400 and path.startswith(("/api/card", "/api/dashboard")):
            # Report only known validation field names; response values may contain secrets.
            try:
                body = response.json()
            except ValueError:
                body = None
            errors = body.get("errors") if isinstance(body, dict) else None
            if isinstance(errors, dict):
                fields = sorted(
                    errors.keys()
                    & {
                        "name",
                        "description",
                        "type",
                        "collection_id",
                        "display",
                        "visualization_settings",
                        "dataset_query",
                        "parameters",
                        "dashcards",
                        "tabs",
                    }
                )
                if fields:
                    detail = f"; validation fields: {', '.join(fields)}"
        raise RuntimeError(f"Metabase {method} {path} failed: HTTP {response.status_code}{detail}")
    return response.json() if response.content else None


def find_or_create(client, path, name, payload, scope=None):
    matches = [
        item
        for item in request(client, "GET", path)
        if item.get("name") == name
        and not item.get("archived")
        and (scope is None or item.get("collection_id") == scope)
    ]
    if len(matches) > 1:
        raise RuntimeError(f"Multiple matching objects: {name}; resolve them before retrying")
    return matches[0] if matches else request(client, "POST", path, json=payload)


def provision(client: httpx.Client) -> str:
    database = request(client, "GET", f"/api/database/{DATABASE_ID}")
    if database.get("name") != "MEC360 Data Warehouse" or "bigquery" not in database.get(
        "engine", ""
    ):
        raise RuntimeError("Database 2 is not the expected MEC360 BigQuery connection")
    collection = find_or_create(
        client,
        "/api/collection",
        COLLECTION,
        {
            "name": COLLECTION,
            "description": "Synthetic month-end closure analytics",
            "color": "#509EE3",
        },
    )
    collection_id = collection["id"]
    dashboard = find_or_create(
        client,
        "/api/dashboard",
        DASHBOARD,
        {
            "name": DASHBOARD,
            "collection_id": collection_id,
            "description": "Financial cards use the selected or last verified date. "
            "Monitoring status is independent and always shows the latest observation.",
        },
        collection_id,
    )
    dashboard_id = dashboard["id"]
    current = request(client, "GET", f"/api/dashboard/{dashboard_id}")
    existing = current.get("dashcards", [])
    tabs = [{"id": t["id"], "name": t["name"]} for t in current.get("tabs", [])]
    for index, name in enumerate(TABS, 1):
        if not any(t["name"] == name for t in tabs):
            tabs.append({"id": -index, "name": name})
    tabs.sort(key=lambda t: TABS.index(t["name"]) if t["name"] in TABS else len(TABS))
    tab_ids = {t["name"]: t["id"] for t in tabs}
    parameters = list(current.get("parameters", []))
    for parameter in [
        {
            "id": "mec360_date",
            "name": "Business date",
            "slug": "business_date",
            "type": "date/single",
        },
        {
            "id": "mec360_priority",
            "name": "Priority (tracker)",
            "slug": "priority",
            "type": "string/=",
        },
        {
            "id": "mec360_rca_obligation",
            "name": "RCA obligation",
            "slug": "rca_obligation",
            "type": "string/=",
        },
    ]:
        if not any(p["id"] == parameter["id"] for p in parameters):
            parameters.append(parameter)
    managed = []
    managed_ids = set()
    for index, question in enumerate(questions(), 1):
        tags = {}
        if "{{business_date}}" in question.query:
            tags["business_date"] = {
                "id": "mec360_date",
                "name": "business_date",
                "display-name": "Business date",
                "type": "date",
                "required": False,
            }
        if "{{priority}}" in question.query:
            tags["priority"] = {
                "id": "mec360_priority",
                "name": "priority",
                "display-name": "Priority",
                "type": "text",
                "required": False,
            }
        if "{{rca_obligation}}" in question.query:
            tags["rca_obligation"] = {
                "id": "mec360_rca_obligation",
                "name": "rca_obligation",
                "display-name": "RCA obligation",
                "type": "text",
                "required": False,
            }
        payload = {
            "name": question.name,
            "description": question.description.strip() or None,
            "type": "question",
            "collection_id": collection_id,
            "display": question.display,
            "visualization_settings": question.settings,
            "dataset_query": {
                "database": DATABASE_ID,
                "type": "native",
                "native": {"query": question.query, "template-tags": tags},
            },
        }
        try:
            card = find_or_create(client, "/api/card", question.name, payload, collection_id)
            card_id = card["id"]
            # Explicitly upgrade questions from the old dashboard. Retain IDs.
            update = {k: v for k, v in payload.items() if k not in ("type", "collection_id")}
            request(client, "PUT", f"/api/card/{card_id}", json=update)
        except RuntimeError as exc:
            raise RuntimeError(f"Question {question.name!r}: {exc}") from exc
        managed_ids.add(card_id)
        matches = [c for c in existing if c.get("card_id") == card_id]
        if len(matches) > 1:
            raise RuntimeError(f"Duplicate dashboard card: {question.name}")
        previous = matches[0] if matches else {}
        mappings = [
            {
                "parameter_id": tag["id"],
                "card_id": card_id,
                "target": ["variable", ["template-tag", name]],
            }
            for name, tag in tags.items()
        ]
        managed.append(
            {
                **previous,
                "id": previous.get("id", -index),
                "card_id": card_id,
                "dashboard_tab_id": tab_ids[question.tab],
                "row": question.row,
                "col": question.col,
                "size_x": question.width,
                "size_y": question.height,
                "parameter_mappings": mappings,
                "visualization_settings": question.settings,
            }
        )
        print(f"Question ready: {question.name}")
    # Preserve user-added cards, relocating them only where a managed tab needs space.
    extra = []
    bottom = {
        tid: max(
            (c["row"] + c["size_y"] for c in managed if c["dashboard_tab_id"] == tid), default=0
        )
        for tid in tab_ids.values()
    }
    for card in existing:
        if card.get("card_id") in managed_ids:
            continue
        item = dict(card)
        tid = item.get("dashboard_tab_id") or tab_ids[TABS[0]]
        item["dashboard_tab_id"] = tid
        if tid in {tab_ids[name] for name in TABS}:
            item["row"] = max(item["row"], bottom[tid])
            bottom[tid] = item["row"] + item["size_y"]
        extra.append(item)
    request(
        client,
        "PUT",
        f"/api/dashboard/{dashboard_id}",
        json={
            "description": (
                "Overview: live status and verified financials. Exception workbench: "
                "selected-date exceptions. Financial RCA: evidence and actions. "
                "Operations & RCA: all-date service evidence."
            ),
            "parameters": parameters,
            "tabs": tabs,
            "dashcards": managed + extra,
        },
    )
    return f"{BASE_URL}/dashboard/{dashboard_id}"


def render_dry_run(query: str, *, filters: bool) -> tuple[str, list]:
    from google.cloud import bigquery

    if filters:
        values = {
            "business_date": ("DATE", "2026-12-28"),
            "priority": ("STRING", "HIGH"),
            "rca_obligation": ("STRING", "ORD-20261228-000041-1"),
        }
        query = query.replace("[[", "").replace("]]", "")
        params = []
        for name, (kind, value) in values.items():
            token = "{{" + name + "}}"
            if token in query:
                query = query.replace(token, "@" + name)
                params.append(bigquery.ScalarQueryParameter(name, kind, value))
        return query, params
    return re.sub(r"\[\[.*?\]\]", "", query, flags=re.S), []


def validate_sql() -> None:
    from google.api_core.exceptions import GoogleAPIError
    from google.cloud import bigquery

    from mec360.cloud import connect

    client = connect()
    failures = []
    for question in questions():
        modes = (False, True) if "[[" in question.query else (False,)
        for filtered in modes:
            mode = "filtered" if filtered else "default"
            sql, params = render_dry_run(question.query, filters=filtered)
            try:
                client.query(
                    sql,
                    job_config=bigquery.QueryJobConfig(
                        dry_run=True, use_query_cache=False, query_parameters=params
                    ),
                )
            except GoogleAPIError as exc:
                # BigQuery parser errors concern fixed synthetic SQL, not query results.
                message = str(exc).split("Location:")[0]
                print(f"FAIL {question.name} ({mode}): {message}")
                failures.append(question.name)
            else:
                print(f"OK {question.name} ({mode})")
    if failures:
        raise RuntimeError(f"SQL preflight failed for {len(failures)} query variants")
    print("All dashboard query variants passed BigQuery dry-run validation.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--validate-sql", action="store_true")
    args = parser.parse_args()
    if args.validate_sql:
        validate_sql()
        return
    ensure_billing_disabled()
    with httpx.Client(base_url=BASE_URL, timeout=60) as client:
        username = input("Metabase login email: ").strip()
        password = getpass("Metabase password (hidden): ")
        session = request(
            client, "POST", "/api/session", json={"username": username, "password": password}
        )
        del password
        client.headers["X-Metabase-Session"] = session["id"]
        print(f"Dashboard ready: {provision(client)}")


if __name__ == "__main__":
    main()
