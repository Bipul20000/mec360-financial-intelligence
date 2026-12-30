"""Read-only operational views and deterministic, evidence-grounded answers."""

import json
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import UTC, date, datetime
from pathlib import Path

from mec360 import cases, telemetry
from mec360.case_source import read_verified
from mec360.diagnostic_rules import FINANCIAL_RULES


def read(path: Path, sql: str, params: tuple = ()) -> list:
    if not path.exists():
        return []
    if path.is_symlink():
        raise ValueError("unsafe local evidence path")
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        return db.execute(sql, params).fetchall()


def documents(path: Path, sql: str, params: tuple = ()) -> list[dict]:
    return [json.loads(row[0]) for row in read(path, sql, params)]


def money(paise: int | None) -> str:
    if paise is None:
        return "Missing"
    sign = "−" if paise < 0 else ""
    whole, fraction = divmod(abs(paise), 100)
    return f"{sign}₹{whole:,}.{fraction:02d}"


class Workspace:
    def __init__(self, data: Path):
        self.data = data
        self.evidence = data / "observability.db"
        self.store = data / "financial_cases.db"
        self.lake = data / "lake"

    def dates(self) -> list[str]:
        return [
            row[0]
            for row in read(
                self.evidence,
                "SELECT DISTINCT json_extract(payload,'$.business_date') FROM publications "
                "ORDER BY 1 DESC",
            )
            if row[0]
        ]

    def worklist(self, day: date) -> dict:
        rows = cases.read_cases(self.store, day)
        for row in rows:
            row["overdue"] = row["state"] != "CLOSED" and datetime.fromisoformat(
                row["deadline"]
            ) <= datetime.now(UTC)
        rows.sort(
            key=lambda r: (
                r["state"] == "CLOSED",
                r["priority"] != "HIGH",
                r["deadline"],
                r["obligation_id"],
            )
        )
        active = [r for r in rows if r["state"] != "CLOSED"]
        synchronized = bool(
            read(self.store, "SELECT 1 FROM case_syncs WHERE business_date=?", (str(day),))
        )
        return {
            "business_date": str(day),
            "cases": rows,
            "store_available": self.store.exists(),
            "synchronized": synchronized,
            "counts": {
                "open": len(active),
                "high": sum(r["priority"] == "HIGH" for r in active),
                "awaiting": sum(r["state"] == "AWAITING_VERIFICATION" for r in active),
                "ready": sum(r["state"] == "READY_TO_CLOSE" for r in active),
                "overdue": sum(r["overdue"] for r in active),
            },
            "teams": dict(Counter(r["assigned_team"] for r in active)),
        }

    def status(self, day: date) -> dict:
        observed, _ = telemetry.read_evidence(self.evidence, day)
        metrics = telemetry.observation_metrics(observed, datetime.now(UTC))
        publication = None
        try:
            verified = read_verified(self.evidence, self.lake, day)
            publication = {
                "revision": verified.revision,
                "obligations": len(verified.findings),
                "exceptions": sum(bool(f.codes) for f in verified.findings),
                "publication_id": verified.publication_id,
            }
        except (ValueError, OSError, sqlite3.Error):
            pass
        # A verified historical publication is not a live freshness assertion.
        return {
            "publication": publication,
            "monitor_current": bool(metrics["watchdog_current"]),
            "pipeline": observed.get("pipeline_status", "UNKNOWN")
            if observed and metrics["watchdog_current"]
            else "UNKNOWN",
            "observed_at": observed.get("observed_at") if observed else None,
            "freshness": observed.get("freshness", "UNKNOWN")
            if observed and metrics["watchdog_current"]
            else "UNKNOWN",
        }

    def case(self, day: date, case_id: str) -> dict:
        all_cases = cases.read_cases(self.store, day)
        row = next((r for r in all_cases if r["case_id"] == case_id), None)
        if row is None:
            raise KeyError("case not found")
        history = cases.read_cases(self.store, day, case_id)
        rules = []
        for code in row["finding"]["codes"]:
            rule = FINANCIAL_RULES.get(code)
            rules.append(
                {
                    "code": code,
                    "owner": rule.owner if rule else "UNKNOWN",
                    "action": rule.action if rule else "Review source evidence manually.",
                    "validation": rule.validation if rule else "Verify subsequent revision.",
                }
            )
        reports = documents(
            self.evidence,
            "SELECT payload FROM rca_reports WHERE json_extract(payload,'$.business_date')=? "
            "AND json_extract(payload,'$.obligation_id')=? ORDER BY rowid DESC LIMIT 20",
            (str(day), row["obligation_id"]),
        )
        latest = reports[0] if reports else None
        completed = next((r for r in reports if r.get("status") == "COMPLETE"), None)
        assessment = completed.get("assessment") or {} if completed else {}
        return {
            "case": row,
            "rules": rules,
            "history": [
                {k: e.get(k) for k in ("event", "actor", "at", "note", "event_id")} for e in history
            ],
            "review_requested": bool(
                history
                and history[-1]["event"] == "REQUEST_REVIEW"
                and history[-1]["after"]["version"] == row["version"]
            ),
            "reviewer_excluded": history[-1]["actor"]
            if history and history[-1]["event"] == "REQUEST_REVIEW"
            else None,
            "rca": {
                "latest_status": latest.get("status") if latest else "NOT_REQUESTED",
                "pending_reason": latest.get("pending_reason") if latest else None,
                "completed": {
                    "report_id": completed["report_id"],
                    "summary": completed.get("summary"),
                    "confidence": assessment.get("confidence"),
                    "cause_status": assessment.get("cause_status"),
                    "recommendations": assessment.get("recommendations", []),
                    "findings": assessment.get("findings", []),
                }
                if completed
                else None,
            },
        }

    def answer(self, day: date, question: str, case_id: str | None) -> dict:
        query = question.strip().lower()
        aggregate = any(
            word in query
            for word in (
                "how many",
                "overdue",
                "sla",
                "team",
                "owner",
                "high priority",
                "review readiness",
            )
        )
        if (
            case_id
            and not aggregate
            and any(
                word in query
                for word in (
                    "why",
                    "explain",
                    "investigat",
                    "next",
                    "evidence",
                    "gap",
                    "amount",
                    "case",
                )
            )
        ):
            detail = self.case(day, case_id)
            row = detail["case"]
            finding = row["finding"]
            amounts = ", ".join(
                f"{name}: {money(finding.get(key))}"
                for name, key in (
                    ("expected", "expected_paise"),
                    ("invoiced", "invoiced_paise"),
                    ("posted", "posted_paise"),
                )
            )
            lines = [
                f"{row['obligation_id']} — {row['state'].replace('_', ' ').lower()}. "
                f"Finding revision {row['finding_revision']}. {amounts}."
            ]
            lines += [
                f"{r['code'].replace('_', ' ').title()}: {r['action']}" for r in detail["rules"]
            ]
            lines.append("These are observed symptoms and suggested checks, not confirmed cause.")
            return {
                "answer": "\n".join(lines),
                "source": "Verified case finding and rule registry",
                "case_id": case_id,
            }
        report = self.worklist(day)
        counts = report["counts"]
        if not report["synchronized"]:
            return {
                "answer": "Cases for this business date are not synchronized. "
                "Import a verified publication first.",
                "source": "Local case store availability",
            }
        if "overdue" in query or "sla" in query:
            answer = f"{counts['overdue']} open cases are past their recorded deadline."
        elif "high" in query or "priority" in query:
            answer = f"{counts['high']} open cases are high priority."
        elif "team" in query or "owner" in query:
            answer = (
                "; ".join(f"{k.replace('_', ' ').title()}: {v}" for k, v in report["teams"].items())
                or "No open cases."
            )
        elif "review" in query or "close" in query:
            answer = f"{counts['ready']} cases have verified clear evidence and can enter review."
        elif "open" in query or "case" in query or "exception" in query:
            answer = f"{counts['open']} open exception cases exist for {day}."
        else:
            return {
                "answer": "I can answer open cases, high priority, overdue, ownership, review "
                "readiness, or explain a selected case. For other analysis, use Metabase.",
                "source": "Supported deterministic questions",
            }
        return {"answer": answer, "source": f"Local case store, business date {day}"}
