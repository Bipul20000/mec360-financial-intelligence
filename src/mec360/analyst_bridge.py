"""Mirror local operational evidence into an isolated Metabase PostgreSQL database."""

import argparse
import base64
import json
import os
import secrets
import sqlite3
import subprocess
from contextlib import closing
from datetime import UTC, date, datetime
from pathlib import Path

from mec360 import cases
from mec360.case_source import read_verified
from mec360.operations_suite import cycle_lock

ROOT = Path(__file__).resolve().parents[2]
DATABASE = "mec360_analyst_v1"
ROLE = "mec360_analyst_v1"
CONNECTION = "MEC360 Analyst Operations"
PASSWORD = ROOT / "data" / "analyst" / "password"
SCHEMA = ROOT / "sql" / "analyst_workspace.sql"
READY = PASSWORD.parent / "ready"


def docker_container() -> str:
    result = subprocess.run(
        [
            "docker",
            "ps",
            "--filter",
            "label=com.docker.compose.project=mec360",
            "--filter",
            "label=com.docker.compose.service=metabase-db",
            "--format",
            "{{.ID}}",
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    matches = []
    for identifier in result.stdout.splitlines():
        info = subprocess.run(
            ["docker", "inspect", identifier],
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        )
        labels = json.loads(info.stdout)[0]["Config"]["Labels"]
        if labels.get("com.docker.compose.project.working_dir") == str(ROOT):
            matches.append(identifier)
    if len(matches) != 1:
        raise RuntimeError("exactly one running MEC360 PostgreSQL container required")
    return matches[0]


def psql(container: str, sql: str, database: str = DATABASE) -> str:
    result = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            container,
            "psql",
            "-X",
            "-qAt",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "metabase",
            "-d",
            database,
        ],
        input=sql,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if result.returncode:
        # Do not print SQL or PostgreSQL diagnostics which may contain credentials or notes.
        raise RuntimeError("analyst PostgreSQL operation failed")
    return result.stdout.strip()


def password() -> str:
    PASSWORD.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if PASSWORD.parent.is_symlink() or PASSWORD.parent.stat().st_mode & 0o077:
        raise ValueError("analyst credential directory must be private")
    if not PASSWORD.exists():
        fd = os.open(PASSWORD, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "w") as handle:
            handle.write(secrets.token_hex(32))
    if PASSWORD.is_symlink() or PASSWORD.stat().st_mode & 0o077:
        raise ValueError("analyst credential file must be private")
    value = PASSWORD.read_text().strip()
    if len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
        raise ValueError("invalid analyst credential")
    return value


def bootstrap(container: str) -> None:
    existing = psql(container, f"SELECT count(*) FROM pg_roles WHERE rolname='{ROLE}';", "postgres")
    if existing != "0" and not PASSWORD.exists():
        raise RuntimeError("existing analyst role without its local credential")
    safe = psql(
        container,
        f"""
        SELECT count(*) FROM pg_roles WHERE rolname='{ROLE}' AND
        (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls
        OR EXISTS (SELECT 1 FROM pg_auth_members WHERE member=pg_roles.oid));
    """,
        "postgres",
    )
    if safe != "0":
        raise RuntimeError("analyst role has unexpected elevated privileges")
    secret = password()
    # Fixed dedicated names, never touch Metabase's application schema.
    psql(
        container,
        rf"""SELECT 'CREATE ROLE {ROLE} LOGIN PASSWORD ''{secret}'''
        WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='{ROLE}') \gexec
        SELECT 'CREATE DATABASE {DATABASE}'
        WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname='{DATABASE}') \gexec
        """,
        "postgres",
    )
    psql(container, SCHEMA.read_text())
    READY.touch(mode=0o600, exist_ok=True)


def read_payloads(path: Path, table: str) -> list[dict] | None:
    # Independent local stores, read-only. None means not yet available, not zero rows.
    queries = {
        "cases": "SELECT payload FROM cases ORDER BY business_date, obligation_id",
        "case_events": "SELECT payload FROM case_events ORDER BY rowid",
        "anomaly_reports": "SELECT payload FROM anomaly_reports ORDER BY rowid",
        "alert_events": "SELECT payload FROM alert_events ORDER BY rowid",
        "samples": "SELECT payload FROM samples ORDER BY rowid",
        "recovery_plans": "SELECT payload FROM recovery_plans ORDER BY rowid",
    }
    if not path.exists():
        return None
    if path.is_symlink():
        raise ValueError("symlink operational store rejected")
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        return [json.loads(row[0]) for row in db.execute(queries[table])]


def snapshot(data: Path, now: datetime) -> dict:
    specs = {
        "cases": "financial_cases.db",
        "case_events": "financial_cases.db",
        "anomaly_reports": "anomaly_reports.db",
        "alert_events": "enterprise_telemetry.db",
        "samples": "enterprise_telemetry.db",
        "recovery_plans": "remediation.db",
    }
    result = {key: read_payloads(data / filename, key) for key, filename in specs.items()}
    # Minimize exposure: no financial records, raw logs, free-text notes or credentials.
    result["case_events"] = (
        [
            {k: row.get(k) for k in ("event_id", "case_id", "event", "actor", "at")}
            for row in result["case_events"]
        ]
        if result["case_events"] is not None
        else None
    )
    result["recovery_plans"] = (
        [
            {k: row.get(k) for k in ("plan_id", "business_date", "action", "status")}
            for row in result["recovery_plans"]
        ]
        if result["recovery_plans"] is not None
        else None
    )
    result["synced_at"] = now.astimezone(UTC).isoformat()
    return result


def literal(value: object) -> str:
    encoded = base64.b64encode(json.dumps(value, ensure_ascii=False).encode()).decode()
    return f"convert_from(decode('{encoded}','base64'),'UTF8')::jsonb"


def process_request(data: Path, item: dict, now: datetime) -> str:
    day = date.fromisoformat(item["business_date"])
    store = data / "financial_cases.db"
    request_id = item["request_id"]
    token = f"[request:{request_id}]"
    # Replay after a crash between SQLite commit and PostgreSQL acknowledgement.
    history = cases.read_cases(store, day, item["case_id"])
    if any(event.get("note", "").endswith(token) for event in history):
        return "APPLIED"
    if item["action"] == "close":
        verified = read_verified(data / "observability.db", data / "lake", day)
        cases.sync(store, verified, now)
    cases.transition(
        store,
        day,
        item["case_id"],
        item["version"],
        item["action"],
        item["actor"],
        f"{item['note']} {token}",
        now,
        item.get("team"),
    )
    return "APPLIED"


def sync(container: str, data: Path, now: datetime) -> dict:
    with cycle_lock(data / "analyst"):
        raw = psql(
            container,
            """
            SELECT COALESCE(jsonb_agg(to_jsonb(q) ORDER BY created_at),'[]'::jsonb)
            FROM (SELECT * FROM analyst.case_requests WHERE status='QUEUED'
                  ORDER BY created_at LIMIT 100) q;
        """,
        )
        for item in json.loads(raw):
            try:
                status = process_request(data, item, now)
            except ValueError:
                # Invalid transitions are rejected; database/IO errors remain retryable.
                status = "REJECTED"
            acknowledgement = literal({"request_id": item["request_id"], "status": status})
            psql(
                container,
                f"""
                WITH x AS (SELECT {acknowledgement} AS p)
                UPDATE analyst.case_requests SET status=x.p->>'status', finished_at=now()
                FROM x WHERE request_id=(x.p->>'request_id')::uuid AND status='QUEUED';
            """,
            )
        report = snapshot(data, now)
        psql(
            container,
            f"""
            INSERT INTO analyst.snapshot(id,payload) VALUES (1,{literal(report)})
            ON CONFLICT(id) DO UPDATE SET payload=excluded.payload;
        """,
        )
        return {
            key: len(value) if isinstance(value, list) else value for key, value in report.items()
        }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("bootstrap", "sync", "preview"))
    args = parser.parse_args()
    now = datetime.now(UTC)
    if args.command == "preview":
        report = snapshot(ROOT / "data", now)
        print(json.dumps({k: len(v) if isinstance(v, list) else v for k, v in report.items()}))
        return
    try:
        container = docker_container()
        if args.command == "bootstrap":
            bootstrap(container)
        print(json.dumps(sync(container, ROOT / "data", now)))
    except (OSError, subprocess.SubprocessError, ValueError, RuntimeError, sqlite3.Error) as exc:
        parser.exit(1, f"Analyst bridge unavailable: {type(exc).__name__}\n")


if __name__ == "__main__":
    main()
