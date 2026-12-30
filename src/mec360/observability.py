"""Local, append-only operational evidence; independent of financial publication."""

import json
import logging
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from time import monotonic_ns
from typing import Literal
from uuid import UUID, uuid4

Metric = str | int | bool | None
Metrics = dict[str, Metric]
Status = Literal["STARTED", "SUCCESS", "FAILED", "RETRYING", "OBSERVED"]
LOGGER = logging.getLogger("mec360.evidence")
SCHEMA = """
CREATE TABLE IF NOT EXISTS evidence (
    evidence_id TEXT PRIMARY KEY,
    execution_id TEXT NOT NULL,
    business_date TEXT NOT NULL,
    revision INTEGER NOT NULL,
    task TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    layer TEXT NOT NULL,
    event TEXT NOT NULL,
    status TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    duration_ms INTEGER,
    error_type TEXT,
    details_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS evidence_execution
ON evidence(execution_id, task, attempt, occurred_at);
"""


@dataclass(frozen=True)
class Evidence:
    database: Path
    execution_id: UUID
    business_date: date
    revision: int
    task: str
    attempt: int = 1

    def emit(
        self,
        layer: str,
        event: str,
        status: Status,
        *,
        details: Metrics | None = None,
        duration_ms: int | None = None,
        error_type: str | None = None,
    ) -> None:
        # Only explicitly selected diagnostic fields are recorded, never raw requests or errors.
        record = {
            "evidence_id": str(uuid4()),
            "execution_id": str(self.execution_id),
            "business_date": str(self.business_date),
            "revision": self.revision,
            "task": self.task,
            "attempt": self.attempt,
            "layer": layer,
            "event": event,
            "status": status,
            "occurred_at": datetime.now(UTC).isoformat(),
            "duration_ms": duration_ms,
            "error_type": error_type,
            "details": details or {},
        }
        self.database.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.database, timeout=15)) as db, db:
            db.executescript(SCHEMA)
            db.execute(
                """INSERT INTO evidence (
                    evidence_id, execution_id, business_date, revision, task, attempt,
                    layer, event, status, occurred_at, duration_ms, error_type, details_json
                ) VALUES (:evidence_id, :execution_id, :business_date, :revision, :task,
                    :attempt, :layer, :event, :status, :occurred_at, :duration_ms,
                    :error_type, :details_json)""",
                {**record, "details_json": json.dumps(record["details"], sort_keys=True)},
            )
        LOGGER.info("%s", json.dumps(record, sort_keys=True))

    @contextmanager
    def stage(self, layer: str, event: str) -> Iterator[Metrics]:
        self.emit(layer, event, "STARTED")
        started = monotonic_ns()
        details: Metrics = {}
        try:
            yield details
        except Exception as exc:
            # Evidence failure must not hide the original technical failure.
            try:
                self.emit(
                    layer,
                    event,
                    "FAILED",
                    details=details,
                    duration_ms=(monotonic_ns() - started) // 1_000_000,
                    error_type=type(exc).__name__,
                )
            except (OSError, sqlite3.Error) as evidence_error:
                exc.add_note(f"Could not persist failure evidence: {type(evidence_error).__name__}")
            raise
        else:
            self.emit(
                layer,
                event,
                "SUCCESS",
                details=details,
                duration_ms=(monotonic_ns() - started) // 1_000_000,
            )
