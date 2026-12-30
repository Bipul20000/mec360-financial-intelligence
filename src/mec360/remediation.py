"""Explicitly invoked recovery plans, approval gates and durable execution audit."""

import argparse
import json
import re
import sqlite3
import subprocess
from contextlib import closing, contextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from mec360.operations import digest, encode
from mec360.recovery_actions import PROBES, batch_snapshot, pending_batches, probe, replay_batch

POLICY_VERSION = "1.0.0"
ACTIONS = {**dict.fromkeys(PROBES, "READ_ONLY"), "REPLAY_MONITOR_BATCH": "APPROVAL_REQUIRED"}
SCHEMA = """
CREATE TABLE IF NOT EXISTS recovery_plans (plan_id TEXT PRIMARY KEY,payload TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS recovery_events (
 event_id TEXT PRIMARY KEY,plan_id TEXT NOT NULL,payload TEXT NOT NULL
);
"""


@contextmanager
def store(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path, timeout=15)) as db, db:
        db.executescript(SCHEMA)
        db.execute("BEGIN IMMEDIATE")
        yield db


def _actor(actor: str) -> str:
    actor = actor.strip()
    if not re.fullmatch(r"[A-Za-z0-9_.@-]{1,80}", actor) or actor.casefold() == "system":
        raise ValueError("explicit local operator label required")
    return actor


def _now(now: datetime) -> str:
    if now.tzinfo is None:
        raise ValueError("timezone-aware event timestamp required")
    return now.astimezone(UTC).isoformat()


def _get(db, plan_id: str) -> dict:
    row = db.execute("SELECT payload FROM recovery_plans WHERE plan_id=?", (plan_id,)).fetchone()
    if row is None:
        raise ValueError("unknown recovery plan")
    return json.loads(row[0])


def _write(db, plan: dict, event: str, actor: str, now: datetime) -> None:
    db.execute(
        "INSERT INTO recovery_plans VALUES (?,?) "
        "ON CONFLICT(plan_id) DO UPDATE SET payload=excluded.payload",
        (plan["plan_id"], encode(plan)),
    )
    entry = {
        "event_id": str(uuid4()),
        "plan_id": plan["plan_id"],
        "event": event,
        "actor": actor,
        "at": _now(now),
        "plan": plan,
    }
    db.execute(
        "INSERT INTO recovery_events VALUES (?,?,?)",
        (entry["event_id"], plan["plan_id"], encode(entry)),
    )


def plan_action(
    path: Path,
    evidence: Path,
    day: date,
    action: str,
    actor: str,
    now: datetime,
    *,
    batch_id: str | None = None,
    request_id: str = "initial",
) -> dict:
    actor = _actor(actor)
    if action not in ACTIONS or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", request_id):
        raise ValueError("invalid action or request identity")
    if path.resolve() == evidence.resolve():
        raise ValueError("recovery store must be separate from operational evidence")
    if action == "REPLAY_MONITOR_BATCH":
        if not batch_id:
            raise ValueError("explicit reserved batch ID required")
        batch_snapshot(evidence, batch_id)
    elif batch_id is not None:
        raise ValueError("batch ID only applies to monitoring export replay")
    identity = {
        "policy_version": POLICY_VERSION,
        "business_date": day.isoformat(),
        "action": action,
        "batch_id": batch_id,
        "evidence_path": str(evidence.resolve()),
        "request_id": request_id,
        "requested_by": actor,
    }
    plan_id = digest(identity)
    with store(path) as db:
        row = db.execute(
            "SELECT payload FROM recovery_plans WHERE plan_id=?", (plan_id,)
        ).fetchone()
        if row:
            return json.loads(row[0])
        plan = {
            **identity,
            "plan_id": plan_id,
            "risk": ACTIONS[action],
            "status": "PLANNED",
            "created_at": _now(now),
            "approved_by": None,
            "result": None,
        }
        _write(db, plan, "PLANNED", actor, now)
        return plan


def approve(path: Path, plan_id: str, actor: str, now: datetime) -> dict:
    actor = _actor(actor)
    with store(path) as db:
        plan = _get(db, plan_id)
        if (
            plan["risk"] != "APPROVAL_REQUIRED"
            or plan["status"] != "PLANNED"
            or plan["policy_version"] != POLICY_VERSION
        ):
            raise ValueError("plan not eligible for approval")
        if actor.casefold() == plan["requested_by"].casefold():
            raise ValueError("requester cannot approve own recovery plan")
        plan.update(
            status="APPROVED",
            approved_by=actor,
            approval_expires_at=_now(now + timedelta(minutes=30)),
        )
        _write(db, plan, "APPROVED", actor, now)
        return plan


def dispatch(plan: dict) -> dict:
    if plan["action"] in PROBES:
        return probe(plan["action"])
    if plan["action"] == "REPLAY_MONITOR_BATCH":
        return replay_batch(Path(plan["evidence_path"]), plan["batch_id"])
    raise ValueError("action not allowlisted")


def execute(
    path: Path,
    plan_id: str,
    actor: str,
    now: datetime,
    *,
    runner=dispatch,
    clock=lambda: datetime.now(UTC),
) -> dict:
    actor = _actor(actor)
    with store(path) as db:
        plan = _get(db, plan_id)
        risk = ACTIONS.get(plan["action"])
        if risk is None or risk != plan["risk"] or plan["policy_version"] != POLICY_VERSION:
            raise ValueError("recovery policy changed or invalid action")
        if plan["status"] in ("SUCCEEDED", "FAILED"):
            return plan  # Execution is idempotent for this plan identity.
        if plan["status"] != ("APPROVED" if risk == "APPROVAL_REQUIRED" else "PLANNED"):
            raise ValueError("plan is not executable; approval or crash review required")
        if risk == "APPROVAL_REQUIRED" and (
            not plan["approved_by"]
            or plan["approved_by"].casefold() == plan["requested_by"].casefold()
        ):
            raise ValueError("separate approval required")
        if risk == "APPROVAL_REQUIRED" and now >= datetime.fromisoformat(
            plan["approval_expires_at"]
        ):
            raise ValueError("approval expired; create a fresh request")
        if actor.casefold() != plan["requested_by"].casefold():
            raise ValueError("only the requesting operator may execute this plan")
        if Path(plan["evidence_path"]).resolve() == path.resolve():
            raise ValueError("recovery store cannot be the operational evidence database")
        plan.update(status="RUNNING", executed_by=actor)
        _write(db, plan, "RUNNING", actor, now)
    try:
        result = runner(plan)
        if type(result.get("verified")) is not bool:
            raise ValueError("invalid recovery verification result")
        status = "SUCCEEDED" if result["verified"] else "FAILED"
    except (
        OSError,
        ValueError,
        RuntimeError,
        sqlite3.Error,
        subprocess.SubprocessError,
    ) as exc:
        result = {"verified": False, "error_type": type(exc).__name__}
        status = "FAILED"
    with store(path) as db:
        current = _get(db, plan_id)
        if current["status"] != "RUNNING":
            raise ValueError("recovery state changed while executing")
        current.update(status=status, result=result)
        _write(db, current, status, actor, clock())
    return current


def history(path: Path, plan_id: str) -> list[dict]:
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        return [
            json.loads(row[0])
            for row in db.execute(
                "SELECT payload FROM recovery_events WHERE plan_id=? ORDER BY rowid", (plan_id,)
            )
        ]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("pending", "plan", "approve", "execute", "history"))
    parser.add_argument("--action", choices=ACTIONS)
    parser.add_argument("--date", type=date.fromisoformat)
    parser.add_argument("--batch-id")
    parser.add_argument("--request-id", default="initial")
    parser.add_argument("--actor", default="")
    parser.add_argument("--plan-id")
    parser.add_argument("--evidence-db", type=Path, default=Path("data/observability.db"))
    parser.add_argument("--store", type=Path, default=Path("data/remediation.db"))
    args = parser.parse_args()
    if args.store.resolve() == args.evidence_db.resolve():
        parser.error("recovery store must be separate from evidence")
    now = datetime.now(UTC)
    try:
        if args.command == "pending":
            result = {"pending_batches": pending_batches(args.evidence_db)}
        elif args.command == "plan":
            if not args.action or not args.date:
                parser.error("plan requires --action and --date")
            result = plan_action(
                args.store,
                args.evidence_db,
                args.date,
                args.action,
                args.actor,
                now,
                batch_id=args.batch_id,
                request_id=args.request_id,
            )
        else:
            if not args.plan_id:
                parser.error("command requires --plan-id")
            if args.command == "approve":
                result = approve(args.store, args.plan_id, args.actor, now)
            elif args.command == "execute":
                result = execute(args.store, args.plan_id, args.actor, now)
            else:
                result = history(args.store, args.plan_id)
    except (OSError, ValueError, sqlite3.Error) as exc:
        parser.exit(1, f"Recovery operation rejected: {type(exc).__name__}: {exc}\n")
    print(json.dumps(result, indent=2))
    if args.command == "execute" and result["status"] == "FAILED":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
