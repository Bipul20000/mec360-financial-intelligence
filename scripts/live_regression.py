"""Controlled live failure/recovery of an unpublished synthetic business date."""

import argparse
import json
from datetime import date, datetime, timedelta
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import httpx

from mec360 import cloud
from mec360.config import Settings
from mec360.operations import digest, documents, transaction
from mec360.watchdog import DAG_ID, ZONE, authenticate_airflow

PATH = Path("data/observability.db")
RUNS = f"/api/v2/dags/{DAG_ID}/dagRuns"


def run_id(day: str, recovery: bool = False) -> str:
    return f"manual__mec360_regression_{day}_{'recovery' if recovery else 'failure'}"


def execution_id(day: str, recovery: bool = False) -> str:
    return str(uuid5(NAMESPACE_URL, f"mec360:{DAG_ID}:{run_id(day, recovery)}"))


def marker_map(rows: list[dict]) -> dict:
    return {row["table_suffix"]: row for row in rows}


def validate_baseline(day: str, rows: list[dict], today: date) -> None:
    if not rows:
        raise RuntimeError("A verified historical publication is required")
    latest = max(date.fromisoformat(row["business_date"]) for row in rows)
    if date.fromisoformat(day) != latest + timedelta(days=1):
        raise RuntimeError("Choose the next unpublished business date after the latest commit")
    if date.fromisoformat(day) >= today:
        raise RuntimeError("Regression cannot publish today's or a future business date")


def check_publications(day: str, baseline: list[dict], rows: list[dict], recovery: bool) -> None:
    original, current = marker_map(baseline), marker_map(rows)
    if any(current.get(key) != marker for key, marker in original.items()):
        raise RuntimeError("Historical publication missing or changed")
    added = [row for key, row in current.items() if key not in original]
    if not recovery and added:
        raise RuntimeError("Unexpected publication during failure regression")
    if recovery and (
        len(added) != 1
        or added[0]["business_date"] != day
        or added[0]["revision"] != 1
        or added[0]["execution_id"] != execution_id(day, True)
    ):
        raise RuntimeError("Recovery publication not yet verified for the expected execution")


def check_observation(day: str, baseline: list[dict], recovery: bool) -> bool:
    with transaction(PATH) as db:
        observations = documents(db, "monitoring_observations")
        reports = documents(db, "rca_reports")
        exported = dict(db.execute("SELECT record_key, payload_digest FROM exported_records"))
    rows = [o for o in observations if o["expected_business_date"] == day]
    if not rows:
        raise RuntimeError("Waiting for monitor observation for regression date")
    row = max(rows, key=lambda o: o["observed_at"])
    expected = ("SUCCESS", "CURRENT") if recovery else ("FAILED", "STALE")
    prior = max(baseline, key=lambda p: (p["business_date"], p["revision"]))
    expected_publication = (day, 1) if recovery else (prior["business_date"], prior["revision"])
    if (
        (row["pipeline_status"], row["freshness"]) != expected
        or row["execution_id"] != execution_id(day, recovery)
        or not row["publication_observed"]
        or row["warehouse_error"] is not None
        or (row["published_business_date"], row["published_revision"]) != expected_publication
    ):
        raise RuntimeError("Waiting for expected verified pipeline and publication observation")
    if exported.get(f"monitoring_observations:{digest([row['observation_id']])}") != digest(row):
        raise RuntimeError("Waiting for cloud export acknowledgement of monitor observation")
    run = next(r for r in row["runs"] if r["execution_id"] == row["execution_id"])
    tasks = {t["task_id"]: t for t in run["tasks"]}
    expected_tasks = {
        "extract_bronze": "success",
        "spark_silver": "success" if recovery else "failed",
        "reconcile_quality_gold": "success" if recovery else "upstream_failed",
        "publish_bigquery": "success" if recovery else "upstream_failed",
    }
    if any(tasks.get(task, {}).get("state") != state for task, state in expected_tasks.items()):
        raise RuntimeError("Waiting for expected task states")
    if not recovery and not any(
        "REGRESSION_FAULT_SILVER" in diag["signals"] and diag["log_status"] == "COMPLETE"
        for diag in tasks["spark_silver"]["diagnostics"]
    ):
        raise RuntimeError("Waiting for native injected-failure log evidence")
    technical = [
        r
        for r in reports
        if r["kind"] == "TECHNICAL_FAILURE" and r["execution_id"] == execution_id(day)
    ]
    latest = max(technical, key=lambda r: r["created_at"], default={})
    status = latest.get("status", "NOT_RECORDED")
    print(f"PASS: {expected[0]} / {expected[1]}, task states, publication markers")
    report_exported = bool(latest) and (
        exported.get(f"rca_reports:{digest([latest['report_id']])}") == digest(latest)
    )
    print(f"Technical RCA: {status}; cloud export acknowledged: {report_exported}")
    if not recovery and status != "COMPLETE":
        print("RCA not yet complete; wait for Gemini or inspect its quota/error.")
    if recovery and status != "SUPERSEDED":
        print("RCA recovery lifecycle not yet verified.")
    return report_exported and status == ("SUPERSEDED" if recovery else "COMPLETE")


def trigger(day: str, recovery: bool) -> None:
    settings = Settings.load()
    headers = (
        {"Authorization": f"Bearer {settings.airflow_token}"} if settings.airflow_token else {}
    )
    with httpx.Client(base_url="http://127.0.0.1:8088", headers=headers, timeout=15) as client:
        if settings.airflow_password and not authenticate_airflow(
            client, settings.airflow_username, settings.airflow_password
        ):
            raise RuntimeError("Airflow authentication failed")
        dag = client.get(f"/api/v2/dags/{DAG_ID}")
        dag.raise_for_status()
        body = dag.json()
        if "regression-v1" not in {t["name"] for t in body["tags"]}:
            raise RuntimeError("Wait for Airflow to parse the updated regression-v1 DAG")
        if body["is_paused"]:
            raise RuntimeError("Unpause the MEC360 DAG before running regression")
        recent = client.get(RUNS, params={"limit": 100})
        recent.raise_for_status()
        runs = recent.json()
        if len(runs["dag_runs"]) != runs["total_entries"]:
            raise RuntimeError("Run inventory incomplete")
        if any(r["state"] in ("queued", "running") for r in runs["dag_runs"]):
            raise RuntimeError("Another DAG run is active; wait before triggering")
        if any(r["dag_run_id"] == run_id(day, recovery) for r in runs["dag_runs"]):
            raise RuntimeError("Regression run already exists; use check")
        conf = {"business_date": day, "revision": 1, "orders": 1000}
        if not recovery:
            conf["regression_fault"] = "silver"
        response = client.post(
            RUNS, json={"dag_run_id": run_id(day, recovery), "logical_date": None, "conf": conf}
        )
        response.raise_for_status()
    print(f"Triggered {run_id(day, recovery)}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["fail", "check-failure", "recover", "check-recovery"])
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument(
        "--allow-incomplete-rca",
        action="store_true",
        help="Recover even if Gemini or its cloud export is unavailable",
    )
    args = parser.parse_args()
    day = str(args.date)
    manifest = Path("data/regression") / f"{day}.json"
    try:
        rows = cloud.read_commits(cloud.connect())
        if args.action == "fail":
            validate_baseline(day, rows, datetime.now(ZONE).date())
            if manifest.exists():
                if marker_map(json.loads(manifest.read_text())) != marker_map(rows):
                    raise RuntimeError("Existing regression baseline differs from warehouse")
            else:
                manifest.parent.mkdir(parents=True, exist_ok=True)
                with manifest.open("x") as file:
                    json.dump(rows, file, indent=2)
            trigger(day, False)
        else:
            baseline = json.loads(manifest.read_text())
            recovery = args.action == "check-recovery"
            check_publications(day, baseline, rows, recovery)
            rca_verified = check_observation(day, baseline, recovery)
            if args.action == "recover":
                if not rca_verified and not args.allow_incomplete_rca:
                    raise RuntimeError(
                        "Wait for the technical RCA, or explicitly allow incomplete RCA"
                    )
                trigger(day, True)
            elif not rca_verified:
                parser.exit(2, "Pipeline checks passed; RCA check is incomplete.\n")
    except httpx.HTTPStatusError as exc:
        parser.exit(1, f"Airflow HTTP {exc.response.status_code}; inspect the local UI.\n")
    except (RuntimeError, OSError, httpx.TransportError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
