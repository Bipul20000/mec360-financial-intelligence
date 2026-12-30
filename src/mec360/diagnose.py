"""Offline investigation of existing RCA evidence; never modifies the database."""

import argparse
import json
import sqlite3
from contextlib import closing
from datetime import date
from pathlib import Path

from mec360.diagnostic_rules import triage
from mec360.rca_routing import POLICY_VERSION, defer_model


def diagnose_day(database: Path, day: date, limit: int = 20) -> list[dict]:
    if not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")
    uri = database.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        rows = db.execute(
            """SELECT payload FROM rca_reports
               WHERE json_extract(payload, '$.business_date') = ?
               ORDER BY rowid DESC LIMIT ?""",
            (day.isoformat(), limit),
        ).fetchall()
    results = []
    for (payload,) in rows:
        report = json.loads(payload)
        evidence = report.get("evidence_bundle", [])
        diagnostic = triage(evidence, report["kind"])
        results.append(
            {
                "report_id": report["report_id"],
                "business_date": report["business_date"],
                "kind": report["kind"],
                "existing_report_status": report["status"],
                "diagnostic": diagnostic,
                "routing_preview": {
                    "policy_version": POLICY_VERSION,
                    "eligible_for_model_deferral": defer_model(evidence, report, diagnostic),
                },
            }
        )
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--database", type=Path, default=Path("data/observability.db"))
    parser.add_argument("--limit", type=int, default=20)
    args = parser.parse_args()
    try:
        reports = diagnose_day(args.database, args.date, args.limit)
    except (sqlite3.Error, ValueError) as exc:
        parser.exit(1, f"Diagnostic read failed: {type(exc).__name__}\n")
    print(json.dumps({"business_date": args.date.isoformat(), "reports": reports}, indent=2))


if __name__ == "__main__":
    main()
