"""Sandbox-only batch publication with immutable, verified commit markers."""

import json
import subprocess
from collections import Counter
from contextlib import suppress
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow.parquet as pq

from mec360.config import WarehouseSettings
from mec360.observability import Evidence
from mec360.reconcile import QualityError

WAREHOUSE = WarehouseSettings.load()
PROJECT = WAREHOUSE.project
DATASET = WAREHOUSE.dataset
LOCATION = WAREHOUSE.location
PREFIX = f"{PROJECT}.{DATASET}"
COMMIT_FIELDS = (
    ("table_suffix", "STRING"),
    ("business_date", "STRING"),
    ("revision", "INTEGER"),
    ("input_digest", "STRING"),
    ("rule_version", "STRING"),
    ("row_count", "INTEGER"),
    ("committed_at", "STRING"),
    ("execution_id", "STRING"),
)


def ensure_billing_disabled() -> None:
    if PROJECT == WarehouseSettings.EXAMPLE_PROJECT:
        raise RuntimeError("Set MEC360_GCP_PROJECT in private .env before BigQuery access.")
    result = subprocess.run(
        ["gcloud", "billing", "projects", "describe", PROJECT, "--format=value(billingEnabled)"],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    if result.returncode != 0 or result.stdout.strip().lower() != "false":
        raise RuntimeError(
            "Billing is enabled or cannot be verified. No BigQuery writes attempted."
        )


def connect():
    from google.cloud import bigquery

    ensure_billing_disabled()
    return bigquery.Client(project=PROJECT, location=LOCATION)


def ensure_dataset(client) -> None:
    from google.cloud import bigquery

    dataset = bigquery.Dataset(PREFIX)
    dataset.location = LOCATION
    dataset.default_table_expiration_ms = 59 * 24 * 60 * 60 * 1000
    client.create_dataset(dataset, exists_ok=True)
    if client.get_dataset(PREFIX).location != LOCATION:
        raise QualityError("existing dataset location does not match lab configuration")


def canonical_rows(rows) -> Counter:
    return Counter(
        json.dumps(dict(row), default=str, sort_keys=True, separators=(",", ":")) for row in rows
    )


def verify_rows(client, table, expected: list[dict]) -> None:
    if table.num_rows != len(expected):
        raise QualityError("remote row count differs from validated input")
    if canonical_rows(client.list_rows(table)) != canonical_rows(expected):
        raise QualityError("remote rows differ from validated input")


def schema(fields):
    from google.cloud import bigquery

    return [bigquery.SchemaField(name, kind) for name, kind in fields]


def create_empty(client, table_id: str, fields) -> None:
    from google.cloud import bigquery

    client.create_table(bigquery.Table(table_id, schema=schema(fields)), exists_ok=True)


def immutable_json_load(client, table_id: str, rows: list[dict], fields) -> None:
    from google.api_core.exceptions import Conflict, NotFound
    from google.cloud import bigquery

    try:
        table = client.get_table(table_id)
    except NotFound:
        config = bigquery.LoadJobConfig(
            schema=schema(fields),
            write_disposition=bigquery.WriteDisposition.WRITE_EMPTY,
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        )
        with suppress(Conflict):
            client.load_table_from_json(
                rows, table_id, job_config=config, location=LOCATION
            ).result(timeout=180)
        table = client.get_table(table_id)
    verify_rows(client, table, rows)


def ensure_view(client, name: str, sql: str) -> None:
    from google.api_core.exceptions import GoogleAPIError
    from google.cloud import bigquery

    view = bigquery.Table(f"{PREFIX}.{name}")
    view.view_query = sql.strip()
    try:
        client.create_table(view, exists_ok=True)
    except GoogleAPIError as exc:
        exc.add_note(f"BigQuery view provisioning failed: {name}")
        raise
    if client.get_table(f"{PREFIX}.{name}").view_query != view.view_query:
        raise QualityError(f"existing view {name} has an unexpected definition")


def snapshot_schema():
    from google.cloud import bigquery

    return [
        bigquery.SchemaField("business_date", "DATE"),
        bigquery.SchemaField("revision", "INTEGER"),
        bigquery.SchemaField("input_digest", "STRING"),
        bigquery.SchemaField("rule_version", "STRING"),
        bigquery.SchemaField("order_id", "STRING"),
        bigquery.SchemaField("order_status", "STRING"),
        bigquery.SchemaField("obligation_id", "STRING"),
        bigquery.SchemaField("expected_paise", "INTEGER"),
        bigquery.SchemaField("invoiced_paise", "INTEGER"),
        bigquery.SchemaField("posted_paise", "INTEGER"),
        bigquery.SchemaField("exception_codes", "STRING", mode="REPEATED"),
        bigquery.SchemaField("priority", "STRING"),
    ]


def ensure_financial_views(client) -> None:
    from google.cloud import bigquery

    client.create_table(
        bigquery.Table(f"{PREFIX}.snapshot_seed", schema=snapshot_schema()), exists_ok=True
    )
    create_empty(client, f"{PREFIX}.publication_commit_seed", COMMIT_FIELDS)
    ensure_view(
        client,
        "publication_history",
        f"""
        SELECT * FROM `{PREFIX}.publication_commit_*`
        WHERE table_suffix IS NOT NULL
    """,
    )
    ensure_view(
        client,
        "verified_revisions",
        f"""
        SELECT s.* FROM `{PREFIX}.snapshot_*` s
        JOIN (SELECT DISTINCT table_suffix, business_date, revision, input_digest, rule_version
              FROM `{PREFIX}.publication_history`) p
        ON s._TABLE_SUFFIX = p.table_suffix
        AND CAST(s.business_date AS STRING) = p.business_date
        AND s.revision = p.revision AND s.input_digest = p.input_digest
        AND s.rule_version = p.rule_version
    """,
    )
    ensure_view(
        client,
        "verified_findings",
        f"""
        SELECT * FROM `{PREFIX}.verified_revisions`
        QUALIFY revision = MAX(revision) OVER (PARTITION BY business_date)
    """,
    )
    ensure_view(
        client,
        "verified_orders",
        f"""
        SELECT business_date, order_id, ANY_VALUE(order_status) AS order_status,
            COUNT(obligation_id) AS obligation_count,
            COUNTIF(priority != 'NONE') AS exception_count,
            SUM(expected_paise) AS expected_paise,
            SUM(invoiced_paise) AS invoiced_paise,
            SUM(posted_paise) AS posted_paise,
            CASE WHEN COUNTIF(priority = 'HIGH') > 0 THEN 'HIGH'
                 WHEN COUNTIF(priority = 'MEDIUM') > 0 THEN 'MEDIUM'
                 ELSE 'NONE' END AS priority
        FROM `{PREFIX}.verified_findings`
        WHERE order_id IS NOT NULL GROUP BY business_date, order_id
    """,
    )


def read_commits(client) -> list[dict]:
    tables = {table.table_id for table in client.list_tables(PREFIX)}
    result = []
    for name in sorted(tables):
        if not name.startswith("publication_commit_"):
            continue
        for row in client.list_rows(client.get_table(f"{PREFIX}.{name}")):
            marker = dict(row)
            snapshot = f"snapshot_{marker['table_suffix']}"
            if snapshot not in tables:
                continue  # Sandbox expiry or removal: no currently available publication.
            if client.get_table(f"{PREFIX}.{snapshot}").num_rows != marker["row_count"]:
                raise QualityError("committed snapshot row count changed")
            result.append(marker)
    return result


def load_snapshot(client, table_id: str, rows: list[dict], *, repair: bool = False):
    """Explicit warehouse types; avoid Parquet LIST inference differing by load job."""
    from google.cloud import bigquery

    payload = [{**row, "business_date": row["business_date"].isoformat()} for row in rows]
    config = bigquery.LoadJobConfig(
        schema=snapshot_schema(),
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition=(
            bigquery.WriteDisposition.WRITE_TRUNCATE
            if repair
            else bigquery.WriteDisposition.WRITE_EMPTY
        ),
    )
    return client.load_table_from_json(payload, table_id, job_config=config, location=LOCATION)


def unwrap_legacy_list(row: dict) -> dict:
    """Recognize only the known malformed Parquet LIST encoding for repair eligibility."""
    encoded = row.get("exception_codes")
    if not isinstance(encoded, dict) or set(encoded) != {"list"}:
        raise QualityError("remote exception_codes is not the known malformed LIST record")
    items = encoded["list"]
    if not isinstance(items, list) or any(
        not isinstance(item, dict)
        or set(item) != {"element"}
        or not isinstance(item["element"], str)
        for item in items
    ):
        raise QualityError("remote LIST elements differ from the known Parquet layout")
    return {**row, "exception_codes": [item["element"] for item in items]}


def require_uncommitted(client, suffix: str) -> None:
    from google.api_core.exceptions import NotFound

    try:
        client.get_table(f"{PREFIX}.publication_commit_{suffix}")
    except NotFound:
        return
    raise QualityError("repair refused: publication commit marker already exists")


def repair_uncommitted_snapshot(client, path: Path, day: date, revision: int) -> None:
    """Explicit operator-only repair. Caller must ensure all writers are stopped."""
    rows = pq.read_table(path).to_pylist()
    if not rows or any(r["business_date"] != day or r["revision"] != revision for r in rows):
        raise QualityError("repair input metadata differs from the requested snapshot")
    suffix = f"{day:%Y%m%d}_r{revision}"
    table_id = f"{PREFIX}.snapshot_{suffix}"
    require_uncommitted(client, suffix)
    table = client.get_table(table_id)
    remote = [unwrap_legacy_list(dict(row)) for row in client.list_rows(table)]
    if table.num_rows != len(rows) or canonical_rows(remote) != canonical_rows(rows):
        raise QualityError("repair refused: remote values differ beyond known LIST encoding")
    require_uncommitted(client, suffix)
    load_snapshot(client, table_id, rows, repair=True).result(timeout=180)
    verify_rows(client, client.get_table(table_id), rows)
    require_uncommitted(client, suffix)


def publish_bigquery(
    path: Path, day: date, revision: int, *, evidence: Evidence | None = None
) -> str:
    from google.api_core.exceptions import Conflict, NotFound

    client = connect()
    rows = pq.read_table(path).to_pylist()
    if not rows:
        raise QualityError("empty gold file")
    digest, rules = rows[0]["input_digest"], rows[0]["rule_version"]
    if any(
        r["business_date"] != day
        or r["revision"] != revision
        or r["input_digest"] != digest
        or r["rule_version"] != rules
        for r in rows
    ):
        raise QualityError("Gold publication metadata inconsistent")
    suffix = f"{day:%Y%m%d}_r{revision}"
    table_id = f"{PREFIX}.snapshot_{suffix}"
    ensure_dataset(client)
    try:
        table = client.get_table(table_id)
    except NotFound:
        try:
            job = load_snapshot(client, table_id, rows)
            if evidence:
                evidence.emit(
                    "bigquery",
                    "load_job",
                    "STARTED",
                    details={"bigquery_job_id": job.job_id, "table_id": table_id},
                )
            job.result(timeout=180)
            if evidence:
                evidence.emit(
                    "bigquery",
                    "load_job",
                    "SUCCESS",
                    details={"bigquery_job_id": job.job_id, "output_rows": job.output_rows},
                )
        except Conflict:
            pass
        table = client.get_table(table_id)
    verify_rows(client, table, rows)
    ensure_financial_views(client)
    marker_id = f"{PREFIX}.publication_commit_{suffix}"
    identity = {
        "table_suffix": suffix,
        "business_date": str(day),
        "revision": revision,
        "input_digest": digest,
        "rule_version": rules,
        "row_count": len(rows),
    }
    try:
        markers = [dict(row) for row in client.list_rows(client.get_table(marker_id))]
    except NotFound:
        marker = {
            **identity,
            "committed_at": datetime.now(UTC).isoformat(),
            "execution_id": str(evidence.execution_id) if evidence else None,
        }
        try:
            immutable_json_load(client, marker_id, [marker], COMMIT_FIELDS)
        except QualityError:
            # Concurrent replay may commit the same verified financial identity first.
            markers = [dict(row) for row in client.list_rows(client.get_table(marker_id))]
        else:
            markers = [marker]
    if len(markers) != 1 or any(markers[0].get(k) != v for k, v in identity.items()):
        raise QualityError("publication marker differs from verified snapshot")
    if evidence:
        from mec360.operations import save_publications

        save_publications(evidence.database, markers)
        evidence.emit(
            "bigquery",
            "verified_publication",
            "SUCCESS",
            details={"table_id": table_id, "input_digest": digest},
        )
    return table_id
