"""Local control-plane storage and durable export outbox."""

import hashlib
import json
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path

from mec360.reconcile import QualityError

SCHEMA = """
CREATE TABLE IF NOT EXISTS publications (
    table_suffix TEXT PRIMARY KEY, payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS monitoring_observations (
    observation_id TEXT PRIMARY KEY, payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rca_reports (
    report_id TEXT PRIMARY KEY, payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS export_batches (
    batch_id TEXT PRIMARY KEY, payload TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS exported_records (
    record_key TEXT PRIMARY KEY, payload_digest TEXT NOT NULL
);
"""
# Fixed names and keys only; never take SQL identifiers from user input.
SOURCE_KEYS = {
    "monitoring_observations": ("observation_id",),
    "publications": ("table_suffix",),
    "rca_reports": ("report_id",),
    "evidence": ("evidence_id",),
    "lineage_executions": ("execution_id",),
    "lineage_pages": ("execution_id", "attempt", "source", "page_offset"),
    "lineage_records": ("execution_id", "attempt", "source", "record_id"),
    "lineage_stages": ("execution_id", "stage", "attempt"),
    "lineage_findings": ("execution_id", "stage", "attempt", "obligation_id"),
}


def encode(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def digest(value) -> str:
    return hashlib.sha256(encode(value).encode()).hexdigest()


@contextmanager
def transaction(path: Path) -> Iterator[sqlite3.Connection]:
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path, timeout=15)) as db:
        db.row_factory = sqlite3.Row
        db.executescript(SCHEMA)
        with db:
            db.execute("BEGIN IMMEDIATE")
            yield db


def save_publications(path: Path, rows: list[dict]) -> None:
    with transaction(path) as db:
        for row in rows:
            payload = encode(row)
            key = row["table_suffix"]
            db.execute("INSERT OR IGNORE INTO publications VALUES (?,?)", (key, payload))
            if (
                db.execute(
                    "SELECT payload FROM publications WHERE table_suffix=?", (key,)
                ).fetchone()[0]
                != payload
            ):
                raise QualityError("immutable publication marker changed")


def save_observation(path: Path, row: dict) -> None:
    with transaction(path) as db:
        db.execute(
            "INSERT INTO monitoring_observations VALUES (?,?)", (row["observation_id"], encode(row))
        )


def save_report(path: Path, report: dict) -> None:
    with transaction(path) as db:
        db.execute(
            "INSERT OR IGNORE INTO rca_reports VALUES (?,?)", (report["report_id"], encode(report))
        )


def documents(db: sqlite3.Connection, table: str) -> list[dict]:
    if table not in ("publications", "monitoring_observations", "rca_reports"):
        raise ValueError("unsupported document table")
    return [json.loads(row[0]) for row in db.execute(f"SELECT payload FROM {table}")]


def _rows(db: sqlite3.Connection, table: str) -> Iterator[dict]:
    exists = db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone()
    if not exists:
        return
    # Identifiers are from the fixed allowlist above, not parameters or untrusted input.
    for record in db.execute(f"SELECT * FROM {table}"):
        row = dict(record)
        key = f"{table}:{digest([row[k] for k in SOURCE_KEYS[table]])}"
        payload = json.loads(row["payload"]) if "payload" in row else row
        yield {
            "record_key": key,
            "kind": table,
            "payload_json": encode(payload),
            "payload_digest": digest(payload),
        }


def reserve_export(path: Path, limit: int = 2000) -> tuple[str, list[dict]] | None:
    if not 1 <= limit <= 5000:
        raise ValueError("export batch limit must be 1–5000")
    with transaction(path) as db:
        pending = db.execute(
            "SELECT batch_id,payload FROM export_batches WHERE done=0 ORDER BY rowid LIMIT 1"
        ).fetchone()
        if pending:
            return pending[0], json.loads(pending[1])
        rows = []
        for table in SOURCE_KEYS:
            for row in _rows(db, table):
                prior = db.execute(
                    "SELECT payload_digest FROM exported_records WHERE record_key=?",
                    (row["record_key"],),
                ).fetchone()
                if prior:
                    if prior[0] != row["payload_digest"]:
                        raise QualityError("an exported immutable record was changed")
                    continue
                rows.append(row)
                if len(rows) == limit:
                    break
            if len(rows) == limit:
                break
        if not rows:
            return None
        batch_id = digest(rows)
        db.execute("INSERT INTO export_batches VALUES (?,?,0)", (batch_id, encode(rows)))
        return batch_id, rows


def finish_export(path: Path, batch_id: str) -> None:
    with transaction(path) as db:
        row = db.execute(
            "SELECT payload FROM export_batches WHERE batch_id=?", (batch_id,)
        ).fetchone()
        if row is None:
            raise ValueError("unknown export batch")
        for record in json.loads(row[0]):
            db.execute(
                "INSERT OR IGNORE INTO exported_records VALUES (?,?)",
                (record["record_key"], record["payload_digest"]),
            )
        db.execute("UPDATE export_batches SET done=1 WHERE batch_id=?", (batch_id,))
