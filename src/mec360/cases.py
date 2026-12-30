"""Local financial case workflow: no financial writes, no automatic closure."""

import argparse
import json
import sqlite3
from collections import Counter
from contextlib import closing, contextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from mec360.case_policy import POLICY_VERSION, SLA_HOURS, TEAMS, owner
from mec360.case_source import VerifiedSnapshot, read_verified
from mec360.models import Finding
from mec360.operations import digest, encode

SCHEMA = """
CREATE TABLE IF NOT EXISTS cases (
 case_id TEXT PRIMARY KEY, business_date TEXT NOT NULL, obligation_id TEXT NOT NULL,
 payload TEXT NOT NULL, UNIQUE(business_date, obligation_id)
);
CREATE TABLE IF NOT EXISTS case_events (
 event_id TEXT PRIMARY KEY, case_id TEXT NOT NULL REFERENCES cases(case_id), payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS case_syncs (
 business_date TEXT PRIMARY KEY, revision INTEGER NOT NULL, publication_id TEXT NOT NULL
);
"""


@contextmanager
def store(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path, timeout=15)) as db, db:
        db.execute("PRAGMA foreign_keys=ON")
        db.executescript(SCHEMA)
        db.execute("BEGIN IMMEDIATE")
        yield db


def stamp(now: datetime) -> str:
    if now.tzinfo is None:
        raise ValueError("case operation time must be timezone-aware")
    return now.astimezone(UTC).isoformat()


def _save(db, case: dict, kind: str, now: datetime, actor: str, *, previous=None, note="") -> None:
    case["version"] = 1 if previous is None else previous["version"] + 1
    case["updated_at"] = stamp(now)
    db.execute(
        "INSERT INTO cases VALUES (?,?,?,?) "
        "ON CONFLICT(case_id) DO UPDATE SET payload=excluded.payload",
        (case["case_id"], case["business_date"], case["obligation_id"], encode(case)),
    )
    event = {
        "event_id": str(uuid4()),
        "case_id": case["case_id"],
        "event": kind,
        "actor": actor,
        "at": stamp(now),
        "note": note,
        "before": previous,
        "after": case,
    }
    db.execute(
        "INSERT INTO case_events VALUES (?,?,?)",
        (event["event_id"], case["case_id"], encode(event)),
    )


def _finding_payload(finding: Finding) -> dict:
    return {"currency": "INR", **finding.model_dump(mode="json")}


def _open_case(snapshot: VerifiedSnapshot, finding: Finding, now: datetime) -> dict:
    assigned = owner(finding)
    return {
        "case_id": digest([snapshot.day.isoformat(), finding.obligation_id]),
        "business_date": snapshot.day.isoformat(),
        "obligation_id": finding.obligation_id,
        "state": "OPEN",
        "priority": finding.priority,
        "assigned_team": assigned,
        "suggested_team": assigned,
        "manual_assignment": False,
        "policy_version": POLICY_VERSION,
        "opened_at": stamp(now),
        "deadline": stamp(now + timedelta(hours=SLA_HOURS[finding.priority])),
        "escalated": False,
        "last_revision": snapshot.revision,
        "publication_id": snapshot.publication_id,
        "evidence_state": "EXCEPTION",
        "finding": _finding_payload(finding),
        "finding_revision": snapshot.revision,
    }


def sync(path: Path, snapshot: VerifiedSnapshot, now: datetime) -> dict:
    findings = {finding.obligation_id: finding for finding in snapshot.findings}
    if len(findings) != len(snapshot.findings):
        raise ValueError("duplicate obligation in case source")
    day = snapshot.day.isoformat()
    events = Counter()
    with store(path) as db:
        prior = db.execute(
            "SELECT revision,publication_id FROM case_syncs WHERE business_date=?", (day,)
        ).fetchone()
        if prior:
            if snapshot.revision < prior[0] or (
                snapshot.revision == prior[0] and prior[1] != snapshot.publication_id
            ):
                raise ValueError("case sync rejected older or changed publication")
            if snapshot.revision == prior[0]:
                return {"revision": snapshot.revision, "events": {}, "replayed": True}
        existing = {
            row[0]: json.loads(row[1])
            for row in db.execute(
                "SELECT obligation_id,payload FROM cases WHERE business_date=?", (day,)
            )
        }
        for obligation, finding in findings.items():
            if finding.codes and obligation not in existing:
                case = _open_case(snapshot, finding, now)
                _save(db, case, "CREATED", now, "SYSTEM")
                events["CREATED"] += 1
        for obligation, previous in existing.items():
            case = {
                **previous,
                "last_revision": snapshot.revision,
                "publication_id": snapshot.publication_id,
            }
            finding = findings.get(obligation)
            event = "REVISION_OBSERVED"
            if finding is None:
                case["evidence_state"] = "ABSENT"
                if case["state"] == "READY_TO_CLOSE":
                    case["state"] = "IN_PROGRESS"
                event = "OBLIGATION_ABSENT"
            elif not finding.codes:
                case.update(
                    evidence_state="CLEAR",
                    finding=_finding_payload(finding),
                    finding_revision=snapshot.revision,
                )
                if case["state"] != "CLOSED":
                    case["state"] = "READY_TO_CLOSE"
                    event = "VERIFIED_CLEAR"
            else:
                case.update(
                    evidence_state="EXCEPTION",
                    finding=_finding_payload(finding),
                    finding_revision=snapshot.revision,
                    priority=finding.priority,
                    suggested_team=owner(finding),
                )
                if not case["manual_assignment"]:
                    case["assigned_team"] = case["suggested_team"]
                if previous["state"] == "CLOSED":
                    case.update(
                        state="OPEN",
                        opened_at=stamp(now),
                        escalated=False,
                        deadline=stamp(now + timedelta(hours=SLA_HOURS[finding.priority])),
                    )
                    event = "REOPENED"
                else:
                    if previous["state"] in {"READY_TO_CLOSE", "AWAITING_VERIFICATION"}:
                        case["state"] = "IN_PROGRESS"
                    tightened = datetime.fromisoformat(case["opened_at"]) + timedelta(
                        hours=SLA_HOURS[finding.priority]
                    )
                    case["deadline"] = min(case["deadline"], stamp(tightened))
            _save(db, case, event, now, "SYSTEM", previous=previous)
            events[event] += 1
        db.execute(
            "INSERT INTO case_syncs VALUES (?,?,?) ON CONFLICT(business_date) "
            "DO UPDATE SET revision=excluded.revision,publication_id=excluded.publication_id",
            (day, snapshot.revision, snapshot.publication_id),
        )
    return {"revision": snapshot.revision, "events": dict(events), "replayed": False}


def transition(
    path: Path,
    day: date,
    case_id: str,
    version: int,
    action: str,
    actor: str,
    note: str,
    now: datetime,
    team: str | None = None,
    *,
    require_independent_review: bool = False,
) -> dict:
    if (
        not actor.strip()
        or actor.strip().upper() == "SYSTEM"
        or not note.strip()
        or len(actor) > 100
        or len(note) > 500
    ):
        raise ValueError("operator identity and a short audit note are required")
    with store(path) as db:
        row = db.execute(
            "SELECT payload FROM cases WHERE case_id=? AND business_date=?",
            (case_id, day.isoformat()),
        ).fetchone()
        if row is None:
            raise ValueError("case not found for requested business date")
        previous = json.loads(row[0])
        if previous["version"] != version:
            raise ValueError("case version changed; refresh before updating")
        case = dict(previous)
        # Optional product review gate: an authenticated product analyst requests review
        # against the exact current case version; any intervening change invalidates it.
        if action in ("close", "reject_review") and require_independent_review:
            latest = db.execute(
                "SELECT payload FROM case_events WHERE case_id=? ORDER BY rowid DESC LIMIT 1",
                (case_id,),
            ).fetchone()
            review = json.loads(latest[0]) if latest else {}
            if (
                review.get("event") != "REQUEST_REVIEW"
                or review.get("actor") == actor.strip()
                or not str(review.get("actor", "")).startswith("product:")
                or review.get("after", {}).get("version") != version
            ):
                raise ValueError("independent current review request required")
        allowed = {
            "start": ("OPEN", "IN_PROGRESS"),
            "submit": ("IN_PROGRESS", "AWAITING_VERIFICATION"),
            "close": ("READY_TO_CLOSE", "CLOSED"),
        }
        if action == "note":
            pass  # Append an audit note without changing financial evidence.
        elif action in ("request_review", "reject_review") and require_independent_review:
            if previous["state"] != "READY_TO_CLOSE" or previous["evidence_state"] != "CLEAR":
                raise ValueError("verified clear obligation required for review")
        elif action == "assign" and team in TEAMS and previous["state"] != "CLOSED":
            case.update(assigned_team=team, manual_assignment=True)
        elif action in allowed and previous["state"] == allowed[action][0]:
            if action == "close" and previous["evidence_state"] != "CLEAR":
                raise ValueError("verified clear obligation required before closure")
            case["state"] = allowed[action][1]
        else:
            raise ValueError("invalid case transition or team")
        _save(db, case, action.upper(), now, actor.strip(), previous=previous, note=note.strip())
        return case


def escalate(path: Path, day: date, now: datetime) -> list[str]:
    result = []
    with store(path) as db:
        for (payload,) in db.execute(
            "SELECT payload FROM cases WHERE business_date=?", (day.isoformat(),)
        ).fetchall():
            previous = json.loads(payload)
            if (
                previous["state"] == "CLOSED"
                or previous["escalated"]
                or now < datetime.fromisoformat(previous["deadline"])
            ):
                continue
            case = {**previous, "escalated": True}
            _save(db, case, "SLA_BREACHED", now, "SYSTEM", previous=previous)
            result.append(case["case_id"])
    return result


def read_cases(path: Path, day: date, case_id: str | None = None) -> list[dict]:
    if not path.exists():
        return []
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        if case_id is None:
            rows = db.execute(
                "SELECT payload FROM cases WHERE business_date=? ORDER BY obligation_id",
                (day.isoformat(),),
            )
        else:
            rows = db.execute(
                "SELECT e.payload FROM case_events e JOIN cases c ON c.case_id=e.case_id "
                "WHERE c.business_date=? AND c.case_id=? ORDER BY e.rowid",
                (day.isoformat(), case_id),
            )
        return [json.loads(row[0]) for row in rows]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        choices=(
            "preview",
            "sync",
            "list",
            "history",
            "escalate",
            "start",
            "submit",
            "assign",
            "close",
        ),
    )
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--evidence-db", type=Path, default=Path("data/observability.db"))
    parser.add_argument("--lake", type=Path, default=Path("data/lake"))
    parser.add_argument("--store", type=Path, default=Path("data/financial_cases.db"))
    parser.add_argument("--case-id")
    parser.add_argument("--version", type=int)
    parser.add_argument("--actor", default="")
    parser.add_argument("--note", default="")
    parser.add_argument("--team", choices=TEAMS)
    args = parser.parse_args()
    if args.store.resolve() == args.evidence_db.resolve():
        parser.error("case store must be separate from evidence database")
    now = datetime.now(UTC)
    try:
        if args.action in ("preview", "sync", "close"):
            snapshot = read_verified(args.evidence_db, args.lake, args.date)
        if args.action == "preview":
            exceptions = [f for f in snapshot.findings if f.codes]
            result = {
                "revision": snapshot.revision,
                "obligations": len(snapshot.findings),
                "exception_obligations": len(exceptions),
                "priorities": dict(Counter(f.priority for f in exceptions)),
                "suggested_teams": dict(Counter(owner(f) for f in exceptions)),
            }
        elif args.action == "sync":
            result = sync(args.store, snapshot, now)
        elif args.action == "list":
            result = read_cases(args.store, args.date)
        elif args.action == "escalate":
            result = {"breached_cases": escalate(args.store, args.date, now)}
        elif args.action == "history":
            if not args.case_id:
                parser.error("history requires --case-id")
            result = read_cases(args.store, args.date, args.case_id)
        else:
            if not args.case_id or args.version is None:
                parser.error("operator actions require --case-id and --version")
            if not args.actor.strip() or not args.note.strip():
                parser.error("operator actions require --actor and --note")
            if args.action == "close":
                sync(args.store, snapshot, now)
            result = transition(
                args.store,
                args.date,
                args.case_id,
                args.version,
                args.action,
                args.actor,
                args.note,
                now,
                args.team,
            )
    except (OSError, sqlite3.Error, ValueError) as exc:
        parser.exit(1, f"Case operation rejected: {type(exc).__name__}: {exc}\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
