"""Independent, read-only enterprise metrics collector with durable alert transitions."""

import argparse
import json
import sqlite3
from contextlib import closing
from datetime import UTC, date, datetime
from pathlib import Path
from time import sleep
from uuid import uuid4

import psutil

HEARTBEAT_LIMIT = 900
METRICS = frozenset(
    {
        "host_cpu_percent",
        "host_memory_percent",
        "host_disk_percent",
        "watchdog_age_seconds",
        "watchdog_current",
        "pipeline_failed",
        "pipeline_missed",
        "publication_stale",
        "airflow_unavailable",
        "ingestion_requests",
        "ingestion_errors",
        "ingestion_retries",
        "ingestion_mean_latency_ms",
        "quality_failures",
        "execution_events",
    }
)
ALERTS = {
    "HOST_MEMORY_HIGH": ("host_memory_percent", 85, "WARNING", False),
    "HOST_DISK_HIGH": ("host_disk_percent", 90, "WARNING", False),
    "WATCHDOG_NOT_CURRENT": ("watchdog_current", 0, "CRITICAL", True),
    "PIPELINE_FAILED": ("pipeline_failed", 1, "CRITICAL", True),
    "PIPELINE_MISSED": ("pipeline_missed", 1, "CRITICAL", True),
    "PUBLICATION_STALE": ("publication_stale", 1, "CRITICAL", True),
    "AIRFLOW_UNAVAILABLE": ("airflow_unavailable", 1, "CRITICAL", True),
}
SCHEMA = """
CREATE TABLE IF NOT EXISTS samples(id TEXT PRIMARY KEY, payload TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS alert_state(key TEXT PRIMARY KEY, active INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS alert_events(id TEXT PRIMARY KEY, payload TEXT NOT NULL);
"""


def host_metrics(root: Path) -> dict[str, float]:
    return {
        "host_cpu_percent": psutil.cpu_percent(interval=0.1),
        "host_memory_percent": psutil.virtual_memory().percent,
        "host_disk_percent": psutil.disk_usage(str(root)).percent,
    }


def read_evidence(database: Path, day: date) -> tuple[dict | None, dict]:
    """Use the requested logical date, never the clock, to select financial evidence."""
    if not database.is_file():
        return None, {}
    with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "monitoring_observations" not in tables:
            return None, {}
        row = db.execute(
            """SELECT payload FROM monitoring_observations
               WHERE json_extract(payload,'$.expected_business_date')=?
               ORDER BY rowid DESC LIMIT 1""",
            (day.isoformat(),),
        ).fetchone()
        if not row:
            return None, {}
        obs = json.loads(row[0])
        execution = obs.get("execution_id")
        if not execution or "evidence" not in tables:
            return obs, {}
        metrics = db.execute(
            """SELECT COUNT(*) AS execution_events,
               SUM(CASE WHEN event='http_request' THEN 1 ELSE 0 END) AS ingestion_requests,
               SUM(CASE WHEN event='http_request' AND status='FAILED' THEN 1 ELSE 0 END)
                   AS ingestion_errors,
               SUM(CASE WHEN event='http_request' AND status='RETRYING' THEN 1 ELSE 0 END)
                   AS ingestion_retries,
               AVG(CASE WHEN event='http_request' THEN duration_ms END)
                   AS ingestion_mean_latency_ms,
               SUM(CASE WHEN layer='quality' AND status='FAILED' THEN 1 ELSE 0 END)
                   AS quality_failures
               FROM evidence WHERE execution_id=? AND business_date=?""",
            (execution, day.isoformat()),
        ).fetchone()
        return obs, dict(metrics) if metrics["execution_events"] else {}


def observation_metrics(obs: dict | None, now: datetime) -> dict:
    if not obs or not obs.get("observed_at"):
        return {"watchdog_current": 0}
    age = (now - datetime.fromisoformat(obs["observed_at"])).total_seconds()
    if age < 0:
        return {"watchdog_current": 0}
    result = {"watchdog_age_seconds": age, "watchdog_current": int(age <= HEARTBEAT_LIMIT)}
    if age > HEARTBEAT_LIMIT:
        return result  # Stale observations cannot assert current pipeline health or recovery.
    status = obs.get("pipeline_status")
    if status in ("FAILED", "SUCCESS"):
        result["pipeline_failed"] = int(status == "FAILED")
    if status in ("SUCCESS", "FAILED", "RUNNING", "QUEUED", "PENDING"):
        result["pipeline_missed"] = 0
    elif status == "MISSED" and obs.get("run_lookup_complete") is True:
        result["pipeline_missed"] = 1
    health = obs.get("airflow_health")
    if health in ("HEALTHY", "UNHEALTHY", "UNREACHABLE"):
        result["airflow_unavailable"] = int(health != "HEALTHY")
    freshness = obs.get("freshness")
    if obs.get("publication_observed") is True:
        if freshness == "CURRENT":
            result["publication_stale"] = 0
        elif freshness in ("STALE", "UNAVAILABLE") and obs.get("overdue") is True:
            result["publication_stale"] = 1
    return result


def collect(database: Path, day: date, now: datetime, *, host=host_metrics) -> dict:
    obs, counts = read_evidence(database, day)
    metrics = {**host(database.parent), **observation_metrics(obs, now)}
    if metrics["watchdog_current"]:
        metrics.update({key: value for key, value in counts.items() if value is not None})
    return {
        "sample_id": str(uuid4()),
        "observed_at": now.isoformat(),
        "business_date": day.isoformat(),
        "metrics": metrics,
        "observation_id": obs.get("observation_id") if obs else None,
    }


def persist(path: Path, sample: dict) -> list[dict]:
    """Atomic sample and alert transitions. Missing signals never resolve an alert."""
    path.parent.mkdir(parents=True, exist_ok=True)
    events = []
    with closing(sqlite3.connect(path, timeout=15)) as db, db:
        db.executescript(SCHEMA)
        db.execute("BEGIN IMMEDIATE")
        inserted = db.execute(
            "INSERT OR IGNORE INTO samples VALUES (?,?)",
            (sample["sample_id"], json.dumps(sample, sort_keys=True)),
        )
        if not inserted.rowcount:
            prior_sample = db.execute(
                "SELECT payload FROM samples WHERE id=?", (sample["sample_id"],)
            ).fetchone()
            if prior_sample[0] != json.dumps(sample, sort_keys=True):
                raise ValueError("Telemetry sample identity reused with changed data")
            return []
        for code, (metric, threshold, severity, scoped) in ALERTS.items():
            value = sample["metrics"].get(metric)
            if value is None:
                continue
            active = int(value == 0 if code == "WATCHDOG_NOT_CURRENT" else value >= threshold)
            key = f"{sample['business_date'] if scoped else 'host'}:{code}"
            prior = db.execute("SELECT active FROM alert_state WHERE key=?", (key,)).fetchone()
            if active == (prior[0] if prior else 0):
                continue
            event = {
                "event_id": str(uuid4()),
                "sample_id": sample["sample_id"],
                "business_date": sample["business_date"],
                "observed_at": sample["observed_at"],
                "code": code,
                "severity": severity,
                "state": "OPEN" if active else "RESOLVED",
                "metric": metric,
                "value": value,
                "threshold": threshold,
            }
            db.execute(
                "INSERT INTO alert_state VALUES (?,?) "
                "ON CONFLICT(key) DO UPDATE SET active=excluded.active",
                (key, active),
            )
            db.execute(
                "INSERT INTO alert_events VALUES (?,?)", (event["event_id"], json.dumps(event))
            )
            events.append(event)
    return events


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--evidence-db", type=Path, default=Path("data/observability.db"))
    parser.add_argument("--store", type=Path, default=Path("data/enterprise_telemetry.db"))
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--loop", action="store_true")
    parser.add_argument("--interval", type=int, default=60)
    parser.add_argument("--gcp-project")
    parser.add_argument("--instance", default="mec360-local")
    args = parser.parse_args()
    if args.interval < 60 or args.dry_run and args.gcp_project:
        parser.error("interval must be >=60 seconds; dry-run cannot export")
    if args.store.resolve() == args.evidence_db.resolve():
        parser.error("telemetry store must be separate from evidence database")
    while True:
        sample = collect(args.evidence_db, args.date, datetime.now(UTC))
        alerts = [] if args.dry_run else persist(args.store, sample)
        result = {"sample": sample, "alerts": alerts}
        if args.gcp_project:
            from mec360.telemetry_gcp import export_sample

            result["gcp_export"] = export_sample(args.gcp_project, args.instance, sample, alerts)
        print(json.dumps(result), flush=True)
        if not args.loop:
            if args.gcp_project and any(
                status != "SUCCESS" for status in result["gcp_export"].values()
            ):
                raise SystemExit(1)
            break
        sleep(args.interval)


if __name__ == "__main__":
    main()
