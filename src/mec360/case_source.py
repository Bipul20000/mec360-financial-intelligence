"""Read-only adapter for complete, locally evidenced, verified financial publications."""

import hashlib
import json
import re
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from mec360.models import Finding
from mec360.operations import digest


class CaseSourceError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class VerifiedSnapshot:
    day: date
    revision: int
    publication_id: str
    findings: tuple[Finding, ...]
    rule_version: str | None = None


def _finding(record: dict) -> Finding:
    for name in ("expected_paise", "invoiced_paise", "posted_paise"):
        if record[name] is not None and type(record[name]) is not int:
            raise CaseSourceError("Financial amounts must be integer INR paise")
    result = Finding.model_validate(record)
    if bool(result.codes) != (result.priority != "NONE") or len(set(result.codes)) != len(
        result.codes
    ):
        raise CaseSourceError("Inconsistent finding exception codes or priority")
    return result


def read_verified(database: Path, lake: Path, day: date) -> VerifiedSnapshot:
    """Fail closed on missing marker, incomplete lineage or altered local Gold bytes."""
    with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        markers = [
            json.loads(row[0])
            for row in db.execute(
                "SELECT payload FROM publications WHERE json_extract(payload,'$.business_date')=?",
                (day.isoformat(),),
            )
        ]
        if not markers:
            raise CaseSourceError("No retained verified publication for this business date")
        if any(type(m.get("revision")) is not int or m["revision"] < 1 for m in markers):
            raise CaseSourceError("Invalid publication revision")
        marker = max(markers, key=lambda m: m["revision"])
        revision = marker["revision"]
        if sum(m["revision"] == revision for m in markers) != 1:
            raise CaseSourceError("Ambiguous verified publication revision")
        execution = marker.get("execution_id")
        rule = marker.get("rule_version")
        if (
            not execution
            or not isinstance(rule, str)
            or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", rule)
            or marker.get("table_suffix") != f"{day:%Y%m%d}_r{revision}"
        ):
            raise CaseSourceError("Publication identity or local execution unavailable")
        identity = db.execute(
            "SELECT business_date,revision FROM lineage_executions WHERE execution_id=?",
            (execution,),
        ).fetchone()
        if identity != (day.isoformat(), revision):
            raise CaseSourceError("Publication execution identity does not match")
        checkpoint = db.execute(
            """SELECT attempt, artifact_digest, record_count, exact_input_digest, rule_version
               FROM lineage_stages WHERE execution_id=? AND stage='publish_input'
               ORDER BY attempt DESC LIMIT 1""",
            (execution,),
        ).fetchone()
        if not checkpoint or checkpoint[3:] != (marker.get("input_digest"), rule):
            raise CaseSourceError("Publication has no matching local lineage checkpoint")
        attempt, artifact_hash, count, _, _ = checkpoint
        lineage = {}
        for key, payload in db.execute(
            "SELECT obligation_id,finding_json FROM lineage_findings "
            "WHERE execution_id=? AND stage='publish_input' AND attempt=?",
            (execution, attempt),
        ):
            item = _finding(json.loads(payload))
            if key != item.obligation_id or key in lineage:
                raise CaseSourceError("Invalid lineage obligation identity")
            lineage[key] = item
    raw = (lake / "gold" / day.isoformat() / f"revision-{revision}-{rule}.parquet").read_bytes()
    if hashlib.sha256(raw).hexdigest() != artifact_hash:
        raise CaseSourceError("Gold artifact does not match verified lineage digest")
    rows = pq.read_table(pa.BufferReader(raw)).to_pylist()
    if type(marker.get("row_count")) is not int or len(rows) != marker["row_count"]:
        raise CaseSourceError("Gold publication row count mismatch")
    findings = {}
    for row in rows:
        if (row["business_date"], row["revision"], row["input_digest"], row["rule_version"]) != (
            day,
            revision,
            marker["input_digest"],
            rule,
        ):
            raise CaseSourceError("Gold row metadata differs from publication")
        if row["obligation_id"] is None:
            if (
                row["priority"] != "NONE"
                or row["exception_codes"]
                or any(
                    type(row[k]) is not int or row[k] != 0
                    for k in ("expected_paise", "invoiced_paise", "posted_paise")
                )
            ):
                raise CaseSourceError("Invalid order-only Gold row")
            continue
        finding = _finding(
            {
                key: row[key]
                for key in (
                    "obligation_id",
                    "order_id",
                    "expected_paise",
                    "invoiced_paise",
                    "posted_paise",
                    "priority",
                )
            }
            | {"codes": row["exception_codes"]}
        )
        if finding.obligation_id in findings:
            raise CaseSourceError("Duplicate Gold obligation identity")
        findings[finding.obligation_id] = finding
    if len(findings) != count or findings != lineage:
        raise CaseSourceError("Gold obligation findings differ from complete local lineage")
    return VerifiedSnapshot(
        day, revision, digest(marker), tuple(findings[k] for k in sorted(findings)), rule
    )
