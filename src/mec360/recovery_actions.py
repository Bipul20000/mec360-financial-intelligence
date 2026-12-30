"""Allowlisted operational actions. No arbitrary commands or financial writes."""

import json
import re
import sqlite3
from contextlib import closing
from pathlib import Path
from time import sleep

import httpx

from mec360.operations import SOURCE_KEYS, digest, transaction

PROBES = {
    "CHECK_AIRFLOW": "http://127.0.0.1:8088/api/v2/monitor/health",
    "CHECK_METABASE": "http://127.0.0.1:3001/api/health",
}


def probe(action: str, *, client=None, pause=sleep) -> dict:
    if action not in PROBES:
        raise ValueError("unknown local probe")
    if client is None:
        with httpx.Client(timeout=5, trust_env=False, follow_redirects=False) as session:
            return probe(action, client=session, pause=pause)
    attempts = []
    for index in range(3):
        try:
            response = client.get(PROBES[action], timeout=5, follow_redirects=False)
            if response.status_code in (401, 403):
                status = "AUTH_REQUIRED"
            elif response.status_code != 200:
                status = f"HTTP_{response.status_code}"
            else:
                body = response.json()
                if action == "CHECK_AIRFLOW":
                    parts = [
                        body.get(key, {}).get("status") for key in ("scheduler", "metadatabase")
                    ]
                    if body.get("dag_processor") is not None:
                        parts.append(body["dag_processor"].get("status"))
                    status = "HEALTHY" if all(p == "healthy" for p in parts) else "NOT_HEALTHY"
                else:
                    status = "HEALTHY" if body.get("status") == "ok" else "NOT_HEALTHY"
        except (httpx.HTTPError, ValueError, AttributeError, TypeError) as exc:
            status = type(exc).__name__
        attempts.append(status)
        if status in ("HEALTHY", "AUTH_REQUIRED"):
            break
        if index < 2:
            pause(index + 1)
    return {
        "verified": attempts[-1] == "HEALTHY",
        "scope": "SERVICE_HEALTH_ONLY",
        "attempts": attempts,
    }


def batch_snapshot(path: Path, batch_id: str) -> tuple[list[dict], bool]:
    if not re.fullmatch(r"[0-9a-f]{64}", batch_id):
        raise ValueError("invalid monitoring batch identity")
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        row = db.execute(
            "SELECT payload,done FROM export_batches WHERE batch_id=?", (batch_id,)
        ).fetchone()
    if row is None:
        raise ValueError("reserved monitoring batch not found")
    rows = json.loads(row[0])
    if not isinstance(rows, list) or not 1 <= len(rows) <= 5000 or digest(rows) != batch_id:
        raise ValueError("immutable monitoring batch digest or size mismatch")
    keys = set()
    for item in rows:
        if (
            set(item) != {"record_key", "kind", "payload_json", "payload_digest"}
            or item["kind"] not in SOURCE_KEYS
            or not item["record_key"].startswith(item["kind"] + ":")
            or item["record_key"] in keys
            or digest(json.loads(item["payload_json"])) != item["payload_digest"]
        ):
            raise ValueError("invalid monitoring batch record")
        keys.add(item["record_key"])
    if row[1] not in (0, 1):
        raise ValueError("invalid monitoring batch state")
    return rows, bool(row[1])


def pending_batches(path: Path) -> list[dict]:
    """Read-only discovery; never reserves or exports new data."""
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        ids = [
            row[0]
            for row in db.execute(
                "SELECT batch_id FROM export_batches WHERE done=0 ORDER BY rowid LIMIT 20"
            )
        ]
    result = []
    for batch_id in ids:
        rows, done = batch_snapshot(path, batch_id)
        if not done:
            result.append({"batch_id": batch_id, "record_count": len(rows)})
    return result


def _acknowledge(path: Path, batch_id: str, rows: list[dict]) -> None:
    """Re-check immutable payload and exported identity inside the acknowledgment transaction."""
    with transaction(path) as db:
        row = db.execute(
            "SELECT payload FROM export_batches WHERE batch_id=?", (batch_id,)
        ).fetchone()
        if row is None or json.loads(row[0]) != rows:
            raise ValueError("reserved monitoring batch changed during export")
        for item in rows:
            existing = db.execute(
                "SELECT payload_digest FROM exported_records WHERE record_key=?",
                (item["record_key"],),
            ).fetchone()
            if existing and existing[0] != item["payload_digest"]:
                raise ValueError("exported immutable record identity conflict")
            db.execute(
                "INSERT OR IGNORE INTO exported_records VALUES (?,?)",
                (item["record_key"], item["payload_digest"]),
            )
        db.execute("UPDATE export_batches SET done=1 WHERE batch_id=?", (batch_id,))


def replay_batch(path: Path, batch_id: str, *, connector=None, loader=None) -> dict:
    """Replay exactly the approved shard; no financial view changes or new reservations."""
    from google.api_core.exceptions import GoogleAPIError
    from google.auth.exceptions import GoogleAuthError

    from mec360 import cloud
    from mec360.monitoring_cloud import FIELDS

    rows, done = batch_snapshot(path, batch_id)
    if done:
        # Local completion may have been recorded by the regular watchdog already.
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            for item in rows:
                ack = db.execute(
                    "SELECT payload_digest FROM exported_records WHERE record_key=?",
                    (item["record_key"],),
                ).fetchone()
                if ack != (item["payload_digest"],):
                    raise ValueError("completed batch acknowledgment incomplete")
        return {"verified": True, "scope": "LOCAL_ACK_ALREADY_PRESENT", "rows": len(rows)}
    connect = connector or cloud.connect  # Existing fail-closed billing check.
    load = loader or cloud.immutable_json_load
    client = None
    try:
        client = connect()
        load(client, f"{cloud.PREFIX}.monitor_shard_{batch_id}", rows, FIELDS)
        _acknowledge(path, batch_id, rows)
    except (GoogleAPIError, GoogleAuthError) as exc:
        return {"verified": False, "error_type": type(exc).__name__}
    finally:
        if hasattr(client, "close"):
            client.close()
    return {"verified": True, "scope": "MONITORING_SHARD_AND_LOCAL_ACK", "rows": len(rows)}
