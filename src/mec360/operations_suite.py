"""Optional local orchestration of telemetry, cases, anomaly analysis and reporting."""

import argparse
import fcntl
import json
import os
import sqlite3
from collections import Counter
from contextlib import closing, contextmanager
from datetime import UTC, date, datetime
from pathlib import Path

from mec360 import anomalies, cases, telemetry
from mec360.case_source import read_verified
from mec360.operations import encode
from mec360.ops_dashboard import render, write_private
from mec360.recovery_actions import pending_batches

EXPECTED_ERRORS = (OSError, ValueError, sqlite3.Error, RuntimeError)


@contextmanager
def cycle_lock(directory: Path):
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    if directory.is_symlink() or directory.stat().st_mode & 0o077:
        raise ValueError("operations directory must be private and non-symlink (0700)")
    fd = os.open(directory / "cycle.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("operations cycle already running") from None
        yield


def _private_store(path: Path) -> None:
    # New feature stores only; do not change permissions of source/evidence or lake files.
    if path.is_symlink() or (path.exists() and (not path.is_file() or path.stat().st_nlink != 1)):
        raise ValueError("unsafe operations store path")
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        os.fchmod(fd, 0o600)
    finally:
        os.close(fd)


def _read(path: Path, sql: str, params: tuple = ()) -> list:
    if not path.is_file():
        return []
    if path.is_symlink():
        raise ValueError("symlink store not allowed")
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        return db.execute(sql, params).fetchall()


def _stage(report: dict, name: str, action):
    try:
        result = action()
        report["stages"][name] = "COMPLETE"
        return result
    except EXPECTED_ERRORS as exc:
        report["stages"][name] = f"FAILED ({type(exc).__name__})"
        return None


def _matches_current(obs: dict | None, sample: dict, day: date) -> bool:
    return bool(
        obs
        and sample["metrics"].get("watchdog_current") == 1
        and obs.get("publication_observed") is True
        and obs.get("freshness") == "CURRENT"
        and obs.get("expected_business_date") == day.isoformat()
        and obs.get("published_business_date") == day.isoformat()
    )


def _case_summary(path: Path, day: date) -> dict:
    if not path.exists():
        return {"open": None, "states": {}, "teams": {}}
    rows = cases.read_cases(path, day)
    return {
        "open": sum(row["state"] != "CLOSED" for row in rows),
        "states": dict(Counter(row["state"] for row in rows)),
        "teams": dict(Counter(row["assigned_team"] for row in rows if row["state"] != "CLOSED")),
        "escalated_open": sum(row["escalated"] and row["state"] != "CLOSED" for row in rows),
    }


def _status_counts(path: Path, table: str, day: date) -> dict:
    # Fixed queries; no untrusted SQL identifiers.
    queries = {
        "rca": "SELECT payload FROM rca_reports "
        "WHERE json_extract(payload,'$.business_date')=? ORDER BY rowid",
        "recovery": "SELECT payload FROM recovery_plans "
        "WHERE json_extract(payload,'$.business_date')=?",
    }
    rows = _read(path, queries[table], (day.isoformat(),))
    latest = {}
    for (payload,) in rows:
        item = json.loads(payload)
        key = item["incident_id"] if table == "rca" else item["plan_id"]
        latest[key] = item["status"]
    return dict(Counter(latest.values()))


def _escalate_existing(path: Path, day: date, now: datetime) -> int:
    dates = _read(
        path, "SELECT DISTINCT business_date FROM cases WHERE business_date<=?", (day.isoformat(),)
    )
    return sum(len(cases.escalate(path, date.fromisoformat(row[0]), now)) for row in dates)


def run_cycle(
    evidence: Path,
    lake: Path,
    data: Path,
    day: date,
    now: datetime,
    *,
    historical: bool = False,
    preview: bool = False,
) -> dict:
    """Never trigger recovery or a financial DAG. Each step reports its result."""
    if now.tzinfo is None:
        raise ValueError("timezone-aware cycle timestamp required")
    directory = data / "operations"
    paths = {
        name: data / filename
        for name, filename in {
            "telemetry": "enterprise_telemetry.db",
            "cases": "financial_cases.db",
            "anomaly": "anomaly_reports.db",
            "recovery": "remediation.db",
        }.items()
    }
    if evidence.resolve() in {path.resolve() for path in paths.values()} or len(
        {p.resolve() for p in paths.values()}
    ) != len(paths):
        raise ValueError("operations stores must be separate from source and one another")
    report = {
        "business_date": day.isoformat(),
        "generated_at": now.astimezone(UTC).isoformat(),
        "mode": "HISTORICAL PREVIEW"
        if historical and preview
        else "HISTORICAL"
        if historical
        else "PREVIEW"
        if preview
        else "LIVE",
        "pipeline": "UNKNOWN",
        "stages": {},
    }
    with cycle_lock(directory):
        sample = _stage(
            report, "Telemetry observation", lambda: telemetry.collect(evidence, day, now)
        )
        observation = _stage(
            report, "Watchdog evidence", lambda: telemetry.read_evidence(evidence, day)[0]
        )
        if sample:
            report["telemetry"] = sample["metrics"]
            if (
                observation
                and sample["observation_id"] == observation.get("observation_id")
                and sample["metrics"].get("watchdog_current")
            ):
                report["pipeline"] = observation.get("pipeline_status", "UNKNOWN")
            if not preview and not historical:

                def save_metrics():
                    _private_store(paths["telemetry"])
                    return telemetry.persist(paths["telemetry"], sample)

                _stage(report, "Telemetry persistence", save_metrics)
        live_gate = bool(
            sample
            and observation
            and sample["observation_id"] == observation.get("observation_id")
            and _matches_current(observation, sample, day)
        )
        if historical or live_gate:

            def verified():
                snapshot = read_verified(evidence, lake, day)
                if not historical and snapshot.revision != observation.get("published_revision"):
                    raise ValueError("publication revision changed after observation")
                return snapshot

            snapshot = _stage(report, "Verified publication", verified)
            if snapshot:
                report["financial"] = {
                    "revision": snapshot.revision,
                    "obligations": len(snapshot.findings),
                    "exception_obligations": sum(bool(f.codes) for f in snapshot.findings),
                }
                if not preview:

                    def sync_cases():
                        _private_store(paths["cases"])
                        return cases.sync(paths["cases"], snapshot, now)

                    _stage(report, "Case synchronization", sync_cases)

                def analyze_snapshot():
                    analysis = anomalies.analyze(evidence, lake, day)
                    if analysis["publication_id"] != snapshot.publication_id:
                        raise ValueError("publication changed during analysis")
                    if not preview:
                        _private_store(paths["anomaly"])
                        anomalies.persist(paths["anomaly"], analysis)
                    return analysis

                analysis = _stage(report, "Statistical analysis", analyze_snapshot)
                if analysis:
                    report["anomaly"] = {
                        "metrics": analysis["metrics"],
                        "summary": analysis["summary"],
                    }
        else:
            report["stages"]["Verified publication"] = (
                "SKIPPED: no current exact-date publication evidence"
            )
        if not preview and not historical and paths["cases"].exists():
            _stage(report, "SLA escalation", lambda: _escalate_existing(paths["cases"], day, now))
        report["cases"] = (
            _stage(report, "Case summary", lambda: _case_summary(paths["cases"], day)) or {}
        )

        def alert_summary():
            rows = _read(
                paths["telemetry"],
                "SELECT key,active FROM alert_state "
                "WHERE active=1 AND (key LIKE ? OR key LIKE 'host:%')",
                (day.isoformat() + ":%",),
            )
            return {key.split(":", 1)[1]: "OPEN" for key, _ in rows}

        report["alerts"] = _stage(report, "Alert summary", alert_summary) or {}
        report["rca"] = (
            _stage(report, "RCA summary", lambda: _status_counts(evidence, "rca", day)) or {}
        )
        report["recovery"] = (
            _stage(
                report,
                "Recovery summary",
                lambda: _status_counts(paths["recovery"], "recovery", day),
            )
            or {}
        )
        pending = _stage(report, "Pending outbox", lambda: pending_batches(evidence))
        if pending is not None:
            report["recovery"]["pending_monitor_batches_sampled_up_to_20"] = len(pending)
        # Data-only aggregate output. No raw logs, actor labels, or financial record IDs.
        stem = day.isoformat()
        if historical:
            stem += "-historical"
        if preview:
            stem += "-preview"
        write_private(directory / f"{stem}.json", encode(report))
        write_private(directory / f"{stem}.html", render(report))
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--data", type=Path, default=Path("data"))
    parser.add_argument("--preview", action="store_true")
    parser.add_argument("--historical", action="store_true")
    args = parser.parse_args()
    try:
        result = run_cycle(
            args.data / "observability.db",
            args.data / "lake",
            args.data,
            args.date,
            datetime.now(UTC),
            historical=args.historical,
            preview=args.preview,
        )
    except EXPECTED_ERRORS as exc:
        parser.exit(1, f"Operations cycle rejected: {type(exc).__name__}\n")
    print(
        json.dumps(
            {
                "business_date": result["business_date"],
                "mode": result["mode"],
                "stages": result["stages"],
            },
            indent=2,
        )
    )
    if any(status.startswith("FAILED") for status in result["stages"].values()):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
