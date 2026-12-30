"""Independent host-side observer; never mark an Airflow failure as success."""

import argparse
import json
import sqlite3
import subprocess
from datetime import UTC, date, datetime, time, timedelta
from functools import partial
from getpass import getpass
from pathlib import Path
from time import sleep
from uuid import NAMESPACE_URL, uuid4, uuid5
from zoneinfo import ZoneInfo

import httpx

from mec360 import cloud, monitoring_cloud
from mec360.airflow_diagnostics import MAX_LOG_REQUESTS, MAX_RUNS_WITH_TASKS, fetch_tasks
from mec360.config import DEFAULT_ENV_FILE, Settings
from mec360.operations import documents, save_observation, save_publications, transaction
from mec360.reconcile import QualityError

DAG_ID = "mec360_daily_reconciliation"
ZONE = ZoneInfo("Asia/Kolkata")


def expected_slot(now: datetime, explicit_date: date | None = None) -> tuple[date, datetime]:
    local = now.astimezone(ZONE)
    slot = datetime.combine(local.date(), time(4), ZONE)
    if local < slot:
        slot -= timedelta(days=1)
    if explicit_date is not None:
        slot = datetime.combine(explicit_date + timedelta(days=1), time(4), ZONE)
    return slot.date() - timedelta(days=1), slot


def _run_day(run: dict) -> date | None:
    conf = run.get("conf") or {}
    if conf.get("business_date"):
        return date.fromisoformat(conf["business_date"])
    if run.get("data_interval_end"):
        end = datetime.fromisoformat(run["data_interval_end"]).astimezone(ZONE)
        return end.date() - timedelta(days=1)
    return None


def airflow_observation(client: httpx.Client, day: date) -> dict:
    """Use actual orchestrator state; unavailable/unauthorized is not proof of a missed run."""
    observation = {
        "airflow_health": "UNKNOWN",
        "run_lookup_complete": False,
        "airflow_auth_required": False,
        "runs": [],
    }
    try:
        health = client.get("/api/v2/monitor/health")
        health.raise_for_status()
        body = health.json()
        statuses = [body.get(part, {}).get("status") for part in ("scheduler", "metadatabase")]
        observation["airflow_health"] = (
            "HEALTHY"
            if all(s == "healthy" for s in statuses)
            else "UNHEALTHY"
            if "unhealthy" in statuses
            else "UNKNOWN"
        )
        response = client.get(
            f"/api/v2/dags/{DAG_ID}/dagRuns", params={"limit": 100, "order_by": "-start_date"}
        )
        response.raise_for_status()
        payload = response.json()
        runs = payload["dag_runs"]
        observation["run_lookup_complete"] = len(runs) == payload["total_entries"]
        selected = []
        for run in runs:
            if _run_day(run) != day:
                continue
            run_id = run["dag_run_id"]
            execution = str(uuid5(NAMESPACE_URL, f"mec360:{DAG_ID}:{run_id}"))
            entry = {
                "execution_id": execution,
                "dag_run_id": run_id,
                "state": run["state"].upper(),
                "observed_run_at": run.get("start_date") or run.get("run_after") or "",
                "tasks": [],
            }
            entry["task_lookup"] = "DEFERRED"
            selected.append(entry)
        observation["runs"] = sorted(selected, key=lambda r: r["observed_run_at"], reverse=True)
        budget = MAX_LOG_REQUESTS
        for entry in observation["runs"][:MAX_RUNS_WITH_TASKS]:
            detail, budget = fetch_tasks(client, DAG_ID, entry["dag_run_id"], budget)
            entry.update(detail)
            if detail["task_lookup"] == "AUTH_REQUIRED":
                observation["airflow_auth_required"] = True
    except httpx.TransportError:
        observation["airflow_health"] = "UNREACHABLE"
    except httpx.HTTPStatusError as exc:
        observation["airflow_auth_required"] = exc.response.status_code in (401, 403)
        observation["run_lookup_complete"] = False
    except (ValueError, KeyError, TypeError):
        # Malformed or incompatible data is unknown, not a failed DAG.
        observation["run_lookup_complete"] = False
    return observation


def classify(
    now: datetime,
    day: date,
    slot: datetime,
    grace_minutes: int,
    source: dict,
    publications: list[dict],
    *,
    publication_observed: bool,
) -> dict:
    latest = max(
        (p for p in publications if p["business_date"] <= str(day)),
        key=lambda p: (p["business_date"], p["revision"]),
        default=None,
    )
    runs = source["runs"]
    run = runs[0] if runs else None
    overdue = now >= slot + timedelta(minutes=grace_minutes)
    if run:
        pipeline_status = run["state"]
    elif source["airflow_health"] in ("UNREACHABLE", "UNHEALTHY"):
        pipeline_status = "AIRFLOW_UNAVAILABLE"
    elif source["run_lookup_complete"]:
        pipeline_status = "MISSED" if overdue else "PENDING"
    else:
        pipeline_status = "UNKNOWN"
    published_day = latest["business_date"] if latest else None
    if not publication_observed:
        freshness = "UNKNOWN"
    elif latest is None:
        freshness = "UNAVAILABLE"
    elif published_day >= str(day):
        freshness = "CURRENT"
    else:
        freshness = (
            "STALE"
            if overdue or pipeline_status in ("FAILED", "AIRFLOW_UNAVAILABLE")
            else "PENDING"
        )
    return {
        "observation_id": str(uuid4()),
        "observed_at": now.astimezone(UTC).isoformat(),
        "expected_business_date": str(day),
        "expected_slot": slot.isoformat(),
        "pipeline_status": pipeline_status,
        "airflow_health": source["airflow_health"],
        "run_lookup_complete": source["run_lookup_complete"],
        "airflow_auth_required": source.get("airflow_auth_required", False),
        "execution_id": run["execution_id"] if run else None,
        "runs": runs,
        "published_business_date": published_day,
        "published_revision": latest["revision"] if latest else None,
        "publication_observed": publication_observed,
        "freshness": freshness,
        "overdue": overdue,
    }


def tick(
    path: Path,
    client: httpx.Client,
    now: datetime,
    *,
    day: date | None = None,
    grace_minutes: int = 60,
    cloud_enabled: bool = False,
    gemini_enabled: bool = False,
    max_reports: int = 2,
    settings: Settings | None = None,
) -> dict:
    from mec360.rca import gemini_assessment, investigate

    business_day, slot = expected_slot(now, day)
    source = airflow_observation(client, business_day)
    warehouse = None
    publication_observed = False
    cloud_error = None
    if cloud_enabled:
        from google.api_core.exceptions import GoogleAPIError
        from google.auth.exceptions import GoogleAuthError

        try:
            warehouse = cloud.connect()
            remote = cloud.read_commits(warehouse)
            save_publications(path, remote)
            publication_observed = True
        except (
            GoogleAPIError,
            GoogleAuthError,
            OSError,
            RuntimeError,
            QualityError,
            sqlite3.Error,
            subprocess.SubprocessError,
        ) as exc:
            # Boundary isolation: monitoring continues; only safe error class is retained.
            cloud_error = type(exc).__name__
    with transaction(path) as db:
        local = documents(db, "publications")
    row = classify(
        now,
        business_day,
        slot,
        grace_minutes,
        source,
        remote if publication_observed else local,
        publication_observed=publication_observed,
    )
    row["warehouse_error"] = cloud_error
    save_observation(path, row)
    if warehouse is not None:
        try:
            monitoring_cloud.export(path, client=warehouse)
        except (
            GoogleAPIError,
            GoogleAuthError,
            OSError,
            RuntimeError,
            QualityError,
            sqlite3.Error,
            subprocess.SubprocessError,
        ) as exc:
            # Preserve the observation and pending outbox for a future independent retry.
            failure = {
                **row,
                "observation_id": str(uuid4()),
                "observed_at": datetime.now(UTC).isoformat(),
                "warehouse_error": type(exc).__name__,
            }
            save_observation(path, failure)
            row = failure
    reports = investigate(
        path,
        row,
        enabled=gemini_enabled,
        max_reports=max_reports,
        cloud_client=warehouse if row["warehouse_error"] is None else None,
        provider=partial(gemini_assessment, settings=settings),
        daily_limit=settings.daily_limit if settings else 10,
        rules_first=settings.rca_rules_first if settings else False,
    )
    if reports and warehouse is not None and row["warehouse_error"] is None:
        try:
            monitoring_cloud.export(path, client=warehouse)
        except (
            GoogleAPIError,
            GoogleAuthError,
            OSError,
            RuntimeError,
            QualityError,
            sqlite3.Error,
            subprocess.SubprocessError,
        ) as exc:
            row = {**row, "observation_id": str(uuid4()), "warehouse_error": type(exc).__name__}
            save_observation(path, row)
    return row


def authenticate_airflow(client: httpx.Client, username: str, password: str) -> bool:
    """Get an in-memory bearer token; never persist or print credentials or responses."""
    try:
        response = client.post("/auth/token", json={"username": username, "password": password})
        response.raise_for_status()
        token = response.json()["access_token"]
        if not isinstance(token, str) or not token:
            return False
        client.headers["Authorization"] = f"Bearer {token}"
        return True
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        return False


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, default=DEFAULT_ENV_FILE)
    parser.add_argument("--evidence-db", type=Path, default=Path("data/observability.db"))
    parser.add_argument("--date", type=date.fromisoformat)
    parser.add_argument("--grace-minutes", type=int)
    parser.add_argument("--interval", type=int)
    parser.add_argument("--loop", action="store_true")
    parser.add_argument("--cloud", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument("--gemini", action=argparse.BooleanOptionalAction, default=None)
    parser.add_argument(
        "--airflow-login",
        action="store_true",
        help="Prompt for credentials if not configured in .env",
    )
    parser.add_argument("--max-reports", type=int)
    args = parser.parse_args()
    try:
        settings = Settings.load(args.env_file)
        cloud_enabled = settings.enable_cloud if args.cloud is None else args.cloud
        gemini_enabled = settings.enable_gemini if args.gemini is None else args.gemini
        if gemini_enabled:
            settings.require_gemini()
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    grace = settings.grace_minutes if args.grace_minutes is None else args.grace_minutes
    interval = settings.monitor_interval if args.interval is None else args.interval
    max_reports = settings.max_reports if args.max_reports is None else args.max_reports
    if not 0 <= grace <= 1440 or not 30 <= interval <= 600 or not 0 <= max_reports <= 10:
        parser.error("invalid monitoring limits")

    username, password = settings.airflow_username, settings.airflow_password
    if args.airflow_login and not password:
        username = input(f"Airflow username [{username}]: ").strip() or username
        password = getpass("Airflow password (hidden): ")
    token = settings.airflow_token
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    with httpx.Client(base_url="http://127.0.0.1:8088", headers=headers, timeout=10) as client:
        # A configured password also allows login/refresh after Airflow recovers.
        needs_login = bool(password) and (args.airflow_login or not token)
        while True:
            if needs_login:
                needs_login = not authenticate_airflow(client, username, password)
            row = tick(
                args.evidence_db,
                client,
                datetime.now(UTC),
                day=args.date,
                grace_minutes=grace,
                cloud_enabled=cloud_enabled,
                gemini_enabled=gemini_enabled,
                max_reports=max_reports,
                settings=settings,
            )
            print(json.dumps(row), flush=True)
            if settings.enable_operations:
                from mec360.operations_suite import EXPECTED_ERRORS, run_cycle

                try:
                    result = run_cycle(
                        args.evidence_db,
                        args.evidence_db.parent / "lake",
                        args.evidence_db.parent,
                        date.fromisoformat(row["expected_business_date"]),
                        datetime.now(UTC),
                    )
                    print(json.dumps({"operations": result["stages"]}), flush=True)
                except EXPECTED_ERRORS as exc:
                    print(json.dumps({"operations_error": type(exc).__name__}), flush=True)
                # The bridge only activates after explicit successful analyst setup.
                from mec360.analyst_bridge import READY, ROOT, docker_container, sync

                if READY.is_file() and args.evidence_db.resolve() == (
                    ROOT / "data" / "observability.db"
                ):
                    try:
                        summary = sync(docker_container(), ROOT / "data", datetime.now(UTC))
                        print(json.dumps({"analyst_sync": summary}), flush=True)
                    except (*EXPECTED_ERRORS, subprocess.SubprocessError) as exc:
                        print(json.dumps({"analyst_sync_error": type(exc).__name__}), flush=True)
            if not args.loop:
                break
            if password and row.get("airflow_auth_required"):
                needs_login = True
            sleep(interval)


if __name__ == "__main__":
    main()
