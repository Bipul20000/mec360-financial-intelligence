"""Sandbox-compatible immutable monitoring shards, published independently of Gold."""

from pathlib import Path

from mec360.cloud import (
    PREFIX,
    connect,
    create_empty,
    ensure_dataset,
    ensure_financial_views,
    ensure_view,
    immutable_json_load,
)
from mec360.operations import finish_export, reserve_export

FIELDS = (
    ("record_key", "STRING"),
    ("kind", "STRING"),
    ("payload_json", "STRING"),
    ("payload_digest", "STRING"),
)


def ensure_monitoring_views(client) -> None:
    create_empty(client, f"{PREFIX}.monitor_shard_seed", FIELDS)
    ensure_view(
        client,
        "monitoring_records",
        f"""
        SELECT record_key, kind, payload_json, payload_digest
        FROM (
          SELECT shard.record_key, ANY_VALUE(shard.kind) AS kind,
            ANY_VALUE(shard.payload_json) AS payload_json,
            ANY_VALUE(shard.payload_digest) AS payload_digest,
            COUNT(DISTINCT shard.payload_digest) AS digest_count
          FROM `{PREFIX}.monitor_shard_*` AS shard
          WHERE shard.record_key IS NOT NULL
          GROUP BY shard.record_key
        )
        WHERE digest_count=1
    """,
    )
    projections = {
        "task_logs": (
            "evidence",
            "evidence_id",
            "execution_id",
            "business_date",
            "revision",
            "task",
            "attempt",
            "layer",
            "event",
            "status",
            "occurred_at",
            "duration_ms",
            "error_type",
        ),
        "record_lineage": (
            "lineage_records",
            "execution_id",
            "attempt",
            "source",
            "record_id",
            "order_id",
            "obligation_id",
            "invoice_id",
            "request_id",
            "page_offset",
        ),
        "pipeline_runs": (
            "monitoring_observations",
            "observation_id",
            "observed_at",
            "expected_business_date",
            "pipeline_status",
            "airflow_health",
            "published_business_date",
            "freshness",
            "execution_id",
        ),
        "ai_rca_reports": (
            "rca_reports",
            "report_id",
            "created_at",
            "incident_id",
            "execution_id",
            "business_date",
            "status",
            "summary",
            "kind",
            "model",
        ),
        "data_quality_results": (
            "evidence",
            "evidence_id",
            "execution_id",
            "business_date",
            "event",
            "status",
            "error_type",
        ),
        "lineage_checkpoints": (
            "lineage_stages",
            "execution_id",
            "stage",
            "attempt",
            "content_digest",
            "artifact",
            "rule_version",
        ),
    }
    for view, (kind, *fields) in projections.items():
        columns = ", ".join(f"JSON_VALUE(payload_json, '$.{f}') AS {f}" for f in fields)
        extra = (
            " AND JSON_VALUE(payload_json, '$.layer')='quality'"
            if view == "data_quality_results"
            else ""
        )
        ensure_view(
            client,
            view,
            f"""
            SELECT {columns}, payload_json FROM `{PREFIX}.monitoring_records`
            WHERE kind='{kind}'{extra}
        """,
        )
    ensure_view(
        client,
        "airflow_run_history",
        f"""
        SELECT JSON_VALUE(run, '$.execution_id') AS execution_id,
          JSON_VALUE(run, '$.dag_run_id') AS dag_run_id,
          JSON_VALUE(run, '$.state') AS state, expected_business_date, observed_at,
          JSON_QUERY(run, '$.tasks') AS tasks_json
        FROM `{PREFIX}.pipeline_runs`,
          UNNEST(JSON_QUERY_ARRAY(payload_json, '$.runs')) AS run
        QUALIFY ROW_NUMBER() OVER(
          PARTITION BY JSON_VALUE(run, '$.execution_id') ORDER BY observed_at DESC)=1
        """,
    )
    # New views retain the immutable definitions of previously deployed views.
    ensure_view(
        client,
        "airflow_task_observations",
        f"""
        SELECT JSON_VALUE(run,'$.execution_id') AS execution_id,
          JSON_VALUE(run,'$.dag_run_id') AS dag_run_id, expected_business_date, observed_at,
          JSON_VALUE(run,'$.task_lookup') AS task_lookup,
          JSON_VALUE(task,'$.task_id') AS task_id,
          JSON_VALUE(task,'$.state') AS task_state,
          SAFE_CAST(JSON_VALUE(task,'$.try_number') AS INT64) AS try_number,
          SAFE_CAST(JSON_VALUE(task,'$.map_index') AS INT64) AS map_index,
          SAFE_CAST(JSON_VALUE(task,'$.duration') AS FLOAT64) AS duration_seconds
        FROM `{PREFIX}.pipeline_runs`,
          UNNEST(JSON_QUERY_ARRAY(payload_json,'$.runs')) AS run,
          UNNEST(JSON_QUERY_ARRAY(run,'$.tasks')) AS task
        QUALIFY ROW_NUMBER() OVER(
          PARTITION BY JSON_VALUE(run,'$.execution_id'), JSON_VALUE(task,'$.task_id'),
            JSON_VALUE(task,'$.map_index') ORDER BY observed_at DESC, observation_id DESC)=1
        """,
    )
    ensure_view(
        client,
        "airflow_attempt_diagnostics",
        f"""
        SELECT JSON_VALUE(run,'$.execution_id') AS execution_id,
          JSON_VALUE(run,'$.dag_run_id') AS dag_run_id, expected_business_date, observed_at,
          JSON_VALUE(task,'$.task_id') AS task_id,
          SAFE_CAST(JSON_VALUE(task,'$.map_index') AS INT64) AS map_index,
          SAFE_CAST(JSON_VALUE(diagnostic,'$.attempt') AS INT64) AS attempt,
          JSON_VALUE(diagnostic,'$.log_status') AS log_status,
          ARRAY_TO_STRING(JSON_VALUE_ARRAY(diagnostic,'$.error_types'), ', ') AS error_types,
          ARRAY_TO_STRING(JSON_VALUE_ARRAY(diagnostic,'$.error_summaries'), '; ') AS summaries,
          ARRAY_TO_STRING(JSON_VALUE_ARRAY(diagnostic,'$.signals'), ', ') AS signals,
          ARRAY_TO_STRING(ARRAY(SELECT JSON_VALUE(frame,'$.location')
            FROM UNNEST(JSON_QUERY_ARRAY(diagnostic,'$.project_frames')) AS frame), ', ')
            AS project_locations
        FROM `{PREFIX}.pipeline_runs`,
          UNNEST(JSON_QUERY_ARRAY(payload_json,'$.runs')) AS run,
          UNNEST(JSON_QUERY_ARRAY(run,'$.tasks')) AS task,
          UNNEST(JSON_QUERY_ARRAY(task,'$.diagnostics')) AS diagnostic
        QUALIFY ROW_NUMBER() OVER(
          PARTITION BY JSON_VALUE(run,'$.execution_id'), JSON_VALUE(task,'$.task_id'),
            JSON_VALUE(task,'$.map_index'), JSON_VALUE(diagnostic,'$.attempt')
          ORDER BY CASE JSON_VALUE(diagnostic,'$.log_status')
            WHEN 'COMPLETE' THEN 0 WHEN 'PARTIAL' THEN 1 ELSE 2 END,
            observed_at DESC, observation_id DESC)=1
        """,
    )
    ensure_view(
        client,
        "monitoring_health",
        f"""
        WITH latest AS (
          SELECT * FROM `{PREFIX}.pipeline_runs`
          QUALIFY ROW_NUMBER() OVER(ORDER BY observed_at DESC, observation_id DESC)=1
        )
        SELECT latest.*, CASE WHEN observed_at IS NULL THEN 'UNKNOWN'
          WHEN TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), TIMESTAMP(observed_at), SECOND)>900
          THEN 'STALE' ELSE 'CURRENT' END AS monitoring_freshness
        FROM (SELECT 1 AS singleton) LEFT JOIN latest ON TRUE
    """,
    )


def export(path: Path, *, max_batches: int = 4, client=None) -> int:
    if not 1 <= max_batches <= 20:
        raise ValueError("max_batches must be 1–20")
    client = client or connect()
    ensure_dataset(client)
    ensure_financial_views(client)
    ensure_monitoring_views(client)
    sent = 0
    for _ in range(max_batches):
        reserved = reserve_export(path)
        if not reserved:
            break
        batch_id, rows = reserved
        immutable_json_load(client, f"{PREFIX}.monitor_shard_{batch_id}", rows, FIELDS)
        finish_export(path, batch_id)
        sent += len(rows)
    return sent


def cloud_events(client, execution_id: str) -> list[dict]:
    """Bound cloud evidence lookup; caller retains local evidence on warehouse failure."""
    import json

    from google.cloud import bigquery

    config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("execution", "STRING", execution_id)],
        maximum_bytes_billed=100 * 1024 * 1024,
    )
    result = client.query(
        f"""SELECT payload_json FROM `{PREFIX}.task_logs` WHERE execution_id=@execution
        ORDER BY CASE WHEN status='FAILED' THEN 0 WHEN event='http_request' THEN 2 ELSE 1 END,
        occurred_at DESC LIMIT 24""",
        job_config=config,
        location="US",
    ).result(timeout=30)
    return [json.loads(row["payload_json"]) for row in result]
