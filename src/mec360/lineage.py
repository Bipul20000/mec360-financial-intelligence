"""Immutable record-level lineage for synthetic snapshots and stage checkpoints."""

import argparse
import hashlib
import json
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from mec360.models import Finding, Snapshot
from mec360.observability import Evidence
from mec360.reconcile import RULE_VERSION, QualityError

KEYS = {
    "orders": "order_id",
    "obligations": "obligation_id",
    "invoices": "invoice_id",
    "ledger": "posting_id",
}
SCHEMA = """
CREATE TABLE IF NOT EXISTS lineage_executions (
    execution_id TEXT PRIMARY KEY, business_date TEXT NOT NULL, revision INTEGER NOT NULL,
    content_digest TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS lineage_pages (
    execution_id TEXT NOT NULL, attempt INTEGER NOT NULL, source TEXT NOT NULL,
    page_offset INTEGER NOT NULL, row_count INTEGER NOT NULL, source_total INTEGER NOT NULL,
    batch_id TEXT NOT NULL, request_id TEXT NOT NULL,
    PRIMARY KEY(execution_id, attempt, source, page_offset)
);
CREATE TABLE IF NOT EXISTS lineage_records (
    execution_id TEXT NOT NULL, attempt INTEGER NOT NULL, source TEXT NOT NULL,
    record_id TEXT NOT NULL, order_id TEXT, obligation_id TEXT, invoice_id TEXT,
    record_digest TEXT NOT NULL, page_offset INTEGER NOT NULL, request_id TEXT NOT NULL,
    PRIMARY KEY(execution_id, attempt, source, record_id)
);
CREATE INDEX IF NOT EXISTS lineage_obligation
ON lineage_records(execution_id, attempt, obligation_id);
CREATE INDEX IF NOT EXISTS lineage_order
ON lineage_records(execution_id, attempt, order_id);
CREATE TABLE IF NOT EXISTS lineage_stages (
    execution_id TEXT NOT NULL, stage TEXT NOT NULL, attempt INTEGER NOT NULL,
    content_digest TEXT NOT NULL, exact_input_digest TEXT NOT NULL,
    artifact TEXT, artifact_digest TEXT, record_count INTEGER NOT NULL,
    rule_version TEXT,
    PRIMARY KEY(execution_id, stage, attempt)
);
CREATE TABLE IF NOT EXISTS lineage_findings (
    execution_id TEXT NOT NULL, stage TEXT NOT NULL, attempt INTEGER NOT NULL,
    obligation_id TEXT NOT NULL, finding_json TEXT NOT NULL,
    PRIMARY KEY(execution_id, stage, attempt, obligation_id)
);
"""


@dataclass(frozen=True)
class SourcePage:
    source: str
    offset: int
    count: int
    total: int
    batch_id: str
    request_id: str


def sha256(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def content_digest(snapshot: Snapshot) -> str:
    """Ignore row order only; preserve every field, source and duplicate."""
    canonical = {
        source: sorted(record.model_dump_json() for record in getattr(snapshot, source))
        for source in KEYS
    }
    return sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode())


def file_digest(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


@contextmanager
def _connect(evidence: Evidence) -> Iterator[sqlite3.Connection]:
    evidence.database.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(evidence.database, timeout=15)) as db:
        db.executescript(SCHEMA)
        with db:
            db.execute("BEGIN IMMEDIATE")
            yield db


def _bind(db: sqlite3.Connection, evidence: Evidence, digest: str) -> None:
    identity = (str(evidence.execution_id), str(evidence.business_date), evidence.revision, digest)
    db.execute("INSERT OR IGNORE INTO lineage_executions VALUES (?,?,?,?)", identity)
    stored = db.execute(
        "SELECT * FROM lineage_executions WHERE execution_id=?", (identity[0],)
    ).fetchone()
    if stored != identity:
        raise QualityError("execution identity or snapshot content changed; use a new execution ID")


def _checkpoint(
    db: sqlite3.Connection,
    evidence: Evidence,
    stage: str,
    snapshot: Snapshot,
    *,
    artifact: str | None = None,
    artifact_digest: str | None = None,
    findings: list[Finding] | None = None,
) -> None:
    digest = content_digest(snapshot)
    _bind(db, evidence, digest)
    identity = (str(evidence.execution_id), stage, evidence.attempt)
    row = (
        *identity,
        digest,
        sha256(snapshot.model_dump_json().encode()),
        artifact,
        artifact_digest,
        len(findings)
        if findings is not None
        else sum(len(getattr(snapshot, source)) for source in KEYS),
        RULE_VERSION if findings is not None else None,
    )
    db.execute("INSERT OR IGNORE INTO lineage_stages VALUES (?,?,?,?,?,?,?,?,?)", row)
    stored = db.execute(
        "SELECT * FROM lineage_stages WHERE execution_id=? AND stage=? AND attempt=?", identity
    ).fetchone()
    if stored != row:
        raise QualityError("immutable lineage checkpoint changed; increment the attempt")
    if findings is not None:
        if len({f.obligation_id for f in findings}) != len(findings):
            raise QualityError("duplicate finding identity in lineage")
        for finding in findings:
            db.execute(
                "INSERT OR IGNORE INTO lineage_findings VALUES (?,?,?,?,?)",
                (*identity, finding.obligation_id, finding.model_dump_json()),
            )
        stored_findings = dict(
            db.execute(
                "SELECT obligation_id, finding_json FROM lineage_findings "
                "WHERE execution_id=? AND stage=? AND attempt=?",
                identity,
            )
        )
        if stored_findings != {f.obligation_id: f.model_dump_json() for f in findings}:
            raise QualityError("immutable lineage findings changed")


def record_stage(
    evidence: Evidence,
    stage: str,
    snapshot: Snapshot,
    *,
    artifact: str | None = None,
    artifact_digest: str | None = None,
    findings: list[Finding] | None = None,
) -> None:
    with _connect(evidence) as db:
        _checkpoint(
            db,
            evidence,
            stage,
            snapshot,
            artifact=artifact,
            artifact_digest=artifact_digest,
            findings=findings,
        )


def record_extraction(evidence: Evidence, snapshot: Snapshot, pages: list[SourcePage]) -> None:
    """Commit only a fully validated snapshot, with page-level request provenance."""
    execution = str(evidence.execution_id)
    attempt = evidence.attempt
    with _connect(evidence) as db:
        _checkpoint(db, evidence, "ingestion", snapshot)
        for source, key in KEYS.items():
            records = getattr(snapshot, source)
            source_pages = sorted((p for p in pages if p.source == source), key=lambda p: p.offset)
            cursor = 0
            if not source_pages:
                raise QualityError(f"missing page lineage for {source}")
            seen: set[str] = set()
            for page in source_pages:
                if page.offset != cursor or page.total != len(records) or page.count < 0:
                    raise QualityError(f"incomplete page lineage for {source}")
                cursor += page.count
                if cursor > len(records):
                    raise QualityError(f"excess page lineage for {source}")
                page_row = (
                    execution,
                    attempt,
                    source,
                    page.offset,
                    page.count,
                    page.total,
                    page.batch_id,
                    page.request_id,
                )
                db.execute("INSERT OR IGNORE INTO lineage_pages VALUES (?,?,?,?,?,?,?,?)", page_row)
                stored = db.execute(
                    "SELECT * FROM lineage_pages WHERE execution_id=? AND attempt=? "
                    "AND source=? AND page_offset=?",
                    page_row[:4],
                ).fetchone()
                if stored != page_row:
                    raise QualityError("immutable source page changed; increment the attempt")
                for record in records[page.offset : cursor]:
                    record_id = getattr(record, key)
                    if record_id in seen:
                        raise QualityError(f"duplicate source identity in {source}")
                    seen.add(record_id)
                    row = (
                        execution,
                        attempt,
                        source,
                        record_id,
                        getattr(record, "order_id", None),
                        getattr(record, "obligation_id", None),
                        getattr(record, "invoice_id", None),
                        sha256(record.model_dump_json().encode()),
                        page.offset,
                        page.request_id,
                    )
                    db.execute(
                        "INSERT OR IGNORE INTO lineage_records VALUES (?,?,?,?,?,?,?,?,?,?)", row
                    )
                    stored_record = db.execute(
                        "SELECT * FROM lineage_records WHERE execution_id=? AND attempt=? "
                        "AND source=? AND record_id=?",
                        row[:4],
                    ).fetchone()
                    if stored_record != row:
                        raise QualityError("immutable source record changed")
            if cursor != len(records):
                raise QualityError(f"missing record lineage for {source}")


def trace(
    database: Path, execution_id: UUID, obligation_id: str, *, source_attempt: int | None = None
) -> dict:
    """Return source identities and observed stage checkpoints without inventing missing links."""
    execution = str(execution_id)
    with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        run = db.execute(
            "SELECT * FROM lineage_executions WHERE execution_id=?", (execution,)
        ).fetchone()
        if run is None:
            raise ValueError("execution has no lineage")
        stages = [
            dict(row)
            for row in db.execute(
                "SELECT * FROM lineage_stages WHERE execution_id=? ORDER BY rowid", (execution,)
            )
        ]
        latest = db.execute(
            "SELECT MAX(attempt) FROM lineage_stages WHERE execution_id=? AND stage='ingestion'",
            (execution,),
        ).fetchone()[0]
        if source_attempt is not None:
            if not any(
                s["stage"] == "ingestion" and s["attempt"] == source_attempt for s in stages
            ):
                raise ValueError("source attempt has no validated lineage")
            latest = source_attempt
        records = [
            dict(row)
            for row in db.execute(
                """SELECT * FROM lineage_records WHERE execution_id=? AND attempt=? AND
            (obligation_id=? OR (source='orders' AND order_id IN
                (SELECT order_id FROM lineage_records WHERE execution_id=? AND attempt=?
                 AND source='obligations' AND obligation_id=?)))
            ORDER BY source, record_id""",
                (execution, latest, obligation_id, execution, latest, obligation_id),
            )
        ]
        pages = [
            dict(row)
            for row in db.execute(
                """SELECT source, SUM(row_count) AS records_received,
               MAX(source_total) AS source_total, COUNT(*) AS pages, MIN(batch_id) AS batch_id
               FROM lineage_pages WHERE execution_id=? AND attempt=?
               GROUP BY source ORDER BY source""",
                (execution, latest),
            )
        ]
        findings = [
            {"stage": row["stage"], "attempt": row["attempt"], **json.loads(row["finding_json"])}
            for row in db.execute(
                "SELECT * FROM lineage_findings WHERE execution_id=? AND obligation_id=? "
                "ORDER BY rowid",
                (execution, obligation_id),
            )
        ]
        if not records and not findings:
            raise ValueError("obligation not observed in this execution")
        source_presence = {}
        for source in KEYS:
            count = sum(row["source"] == source for row in records)
            source_presence[source] = {
                "matched_records": count,
                "status": "PRESENT"
                if count
                else ("NOT_OBSERVED" if latest is None else "ABSENT_IN_VALIDATED_SNAPSHOT"),
            }
        referenced_invoices = [
            dict(row)
            for row in db.execute(
                """SELECT * FROM lineage_records WHERE execution_id=? AND attempt=?
                AND source='invoices' AND obligation_id<>? AND record_id IN
                (SELECT invoice_id FROM lineage_records WHERE execution_id=? AND attempt=?
                 AND source='ledger' AND obligation_id=?) ORDER BY record_id""",
                (execution, latest, obligation_id, execution, latest, obligation_id),
            )
        ]
        return {
            "execution": dict(run),
            "obligation_id": obligation_id,
            "source_attempt": latest,
            "source_coverage": pages,
            "source_presence": source_presence,
            "source_records": records,
            "cross_obligation_referenced_invoices": referenced_invoices,
            "stage_checkpoints": stages,
            "findings": findings,
        }


def main() -> None:
    parser = argparse.ArgumentParser(description="Trace a financial obligation in an execution")
    parser.add_argument("--execution-id", required=True, type=UUID)
    parser.add_argument("--obligation-id", required=True)
    parser.add_argument("--source-attempt", type=int)
    parser.add_argument("--evidence-db", type=Path, default=Path("data/observability.db"))
    args = parser.parse_args()
    try:
        result = trace(
            args.evidence_db,
            args.execution_id,
            args.obligation_id,
            source_attempt=args.source_attempt,
        )
    except (ValueError, sqlite3.OperationalError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
