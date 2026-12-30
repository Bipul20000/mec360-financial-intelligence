import hashlib
import json
import sqlite3
from contextlib import closing
from datetime import UTC, date, datetime
from pathlib import Path

from mec360.models import Finding, Snapshot
from mec360.reconcile import RULE_VERSION, QualityError

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY, business_date TEXT NOT NULL, revision INTEGER NOT NULL,
    order_count INTEGER NOT NULL, input_digest TEXT NOT NULL, rule_version TEXT NOT NULL,
    snapshot_json TEXT NOT NULL, created_at TEXT NOT NULL,
    UNIQUE(business_date, revision, order_count, rule_version)
);
CREATE TABLE IF NOT EXISTS findings (
    run_id TEXT NOT NULL REFERENCES runs(run_id), obligation_id TEXT NOT NULL,
    order_id TEXT, expected_paise INTEGER, invoiced_paise INTEGER, posted_paise INTEGER,
    codes TEXT NOT NULL, priority TEXT NOT NULL CHECK(priority IN ('NONE','MEDIUM','HIGH')),
    PRIMARY KEY(run_id, obligation_id)
);
CREATE TABLE IF NOT EXISTS run_orders (
    run_id TEXT NOT NULL REFERENCES runs(run_id), order_id TEXT NOT NULL,
    order_status TEXT NOT NULL, PRIMARY KEY(run_id, order_id)
);
CREATE TABLE IF NOT EXISTS latest (
    business_date TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(run_id)
);
CREATE VIEW IF NOT EXISTS current_findings AS
    SELECT l.business_date, f.* FROM latest l JOIN findings f ON f.run_id = l.run_id;
CREATE VIEW IF NOT EXISTS current_orders AS
    SELECT l.business_date, o.order_id, o.order_status,
        COUNT(f.obligation_id) AS obligation_count,
        SUM(CASE WHEN f.priority != 'NONE' THEN 1 ELSE 0 END) AS exception_count,
        COALESCE(SUM(f.expected_paise), 0) AS expected_paise,
        COALESCE(SUM(f.invoiced_paise), 0) AS invoiced_paise,
        COALESCE(SUM(f.posted_paise), 0) AS posted_paise,
        CASE WHEN MAX(CASE WHEN f.priority='HIGH' THEN 2
                           WHEN f.priority='MEDIUM' THEN 1 ELSE 0 END)=2 THEN 'HIGH'
             WHEN MAX(CASE WHEN f.priority='MEDIUM' THEN 1 ELSE 0 END)=1 THEN 'MEDIUM'
             ELSE 'NONE' END AS priority
    FROM latest l JOIN run_orders o ON o.run_id=l.run_id
    LEFT JOIN findings f ON f.run_id=o.run_id AND f.order_id=o.order_id
    GROUP BY l.business_date, o.order_id, o.order_status;
"""


def publish(
    path: Path, day: date, revision: int, snapshot: Snapshot, findings: list[Finding]
) -> str:
    payload = snapshot.model_dump_json()
    digest = hashlib.sha256(payload.encode()).hexdigest()
    run_id = hashlib.sha256(f"{day}:{revision}:{digest}:{RULE_VERSION}".encode()).hexdigest()
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path, timeout=15)) as db:
        db.execute("PRAGMA foreign_keys = ON")
        db.executescript(SCHEMA)
        with db:
            db.execute("BEGIN IMMEDIATE")
            prior = db.execute(
                "SELECT run_id, input_digest FROM runs WHERE business_date=? "
                "AND revision=? AND order_count=? AND rule_version=?",
                (str(day), revision, len(snapshot.orders), RULE_VERSION),
            ).fetchone()
            if prior and prior[1] != digest:
                raise QualityError("immutable source snapshot changed without revision")
            if not prior:
                db.execute(
                    "INSERT INTO runs VALUES (?,?,?,?,?,?,?,?)",
                    (
                        run_id,
                        str(day),
                        revision,
                        len(snapshot.orders),
                        digest,
                        RULE_VERSION,
                        payload,
                        datetime.now(UTC).isoformat(),
                    ),
                )
                db.executemany(
                    "INSERT INTO findings VALUES (?,?,?,?,?,?,?,?)",
                    (
                        (
                            run_id,
                            f.obligation_id,
                            f.order_id,
                            f.expected_paise,
                            f.invoiced_paise,
                            f.posted_paise,
                            json.dumps(f.codes),
                            f.priority,
                        )
                        for f in findings
                    ),
                )
                db.executemany(
                    "INSERT INTO run_orders VALUES (?,?,?)",
                    ((run_id, o.order_id, o.status) for o in snapshot.orders),
                )
            current = db.execute(
                "SELECT r.revision, r.order_count FROM latest l "
                "JOIN runs r ON l.run_id=r.run_id WHERE l.business_date=?",
                (str(day),),
            ).fetchone()
            if current and current[1] != len(snapshot.orders):
                raise QualityError(
                    "cannot change order population for an existing business date; "
                    "use a separate lab database"
                )
            if current is None or revision >= current[0]:
                db.execute(
                    "INSERT INTO latest VALUES (?,?) ON CONFLICT(business_date) "
                    "DO UPDATE SET run_id=excluded.run_id",
                    (str(day), run_id),
                )
    return run_id
