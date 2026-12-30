import json
import sqlite3
from contextlib import closing
from datetime import date
from uuid import UUID

import httpx
import pytest
from fastapi.testclient import TestClient

from mec360.api import app
from mec360.ingest import extract, get_json
from mec360.observability import Evidence
from mec360.reconcile import reconcile

DAY = date(2026, 12, 28)
EXECUTION = UUID("00000000-0000-4000-8000-000000000001")


def read_events(evidence: Evidence) -> list[dict]:
    with closing(sqlite3.connect(evidence.database)) as db:
        db.row_factory = sqlite3.Row
        return [dict(row) for row in db.execute("SELECT * FROM evidence ORDER BY rowid")]


def test_success_with_business_exceptions(tmp_path):
    evidence = Evidence(tmp_path / "events.db", EXECUTION, DAY, 1, "extract")
    with TestClient(app) as client, evidence.stage("ingestion", "extract"):
        snapshot = extract(client, DAY, 100, 1, evidence=evidence)
    with evidence.stage("quality", "reconcile") as metrics:
        findings = reconcile(snapshot)
        metrics["exception_count"] = sum(bool(f.codes) for f in findings)
    rows = read_events(evidence)
    assert {row["execution_id"] for row in rows} == {str(EXECUTION)}
    assert len({row["evidence_id"] for row in rows}) == len(rows)
    assert rows[-1]["status"] == "SUCCESS"
    assert json.loads(rows[-1]["details_json"])["exception_count"] > 0
    assert sum(row["event"] == "source_complete" for row in rows) == 4
    assert all(row["duration_ms"] >= 0 for row in rows if row["duration_ms"] is not None)


def test_http_retry_exhaustion_persists_failure(tmp_path, monkeypatch):
    evidence = Evidence(tmp_path / "events.db", EXECUTION, DAY, 1, "extract", 2)
    request_ids = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["X-MEC360-Execution-ID"] == str(EXECUTION)
        request_ids.append(request.headers["X-Request-ID"])
        return httpx.Response(503, text="sensitive raw response")

    monkeypatch.setattr("mec360.ingest.sleep", lambda _: None)
    with (
        httpx.Client(transport=httpx.MockTransport(handler), base_url="http://test") as client,
        pytest.raises(httpx.HTTPStatusError),
        evidence.stage("ingestion", "extract"),
    ):
        get_json(client, "/api/v1/invoices", evidence=evidence)

    rows = read_events(evidence)
    assert [row["status"] for row in rows] == [
        "STARTED",
        "RETRYING",
        "RETRYING",
        "FAILED",
        "FAILED",
    ]
    assert all(row["attempt"] == 2 for row in rows)
    assert rows[-1]["error_type"] == "HTTPStatusError"
    assert len(set(request_ids)) == 3
    assert "sensitive raw response" not in str(rows)
    assert all(
        json.loads(row["details_json"])["http_status"] == 503
        for row in rows
        if row["event"] == "http_request"
    )


def test_attempts_and_replays_keep_evidence(tmp_path):
    database = tmp_path / "events.db"
    for attempt in (1, 2):
        evidence = Evidence(database, EXECUTION, DAY, 1, "extract", attempt)
        with evidence.stage("ingestion", "extract"):
            pass
    rows = read_events(evidence)
    assert [row["attempt"] for row in rows] == [1, 1, 2, 2]
    assert len({row["evidence_id"] for row in rows}) == 4


def test_original_failure_survives_evidence_write_error(tmp_path, monkeypatch):
    evidence = Evidence(tmp_path / "events.db", EXECUTION, DAY, 1, "extract")
    original_emit = Evidence.emit

    def broken_emit(self, layer, event, status, **kwargs):
        if status == "FAILED":
            raise sqlite3.OperationalError("disk full")
        original_emit(self, layer, event, status, **kwargs)

    monkeypatch.setattr(Evidence, "emit", broken_emit)
    with pytest.raises(ValueError, match="original failure"), evidence.stage("test", "stage"):
        raise ValueError("original failure")


def test_source_api_emits_correlated_request_log(caplog):
    import logging

    request_id = "00000000-0000-4000-8000-000000000002"
    with caplog.at_level(logging.INFO, logger="uvicorn.error"), TestClient(app) as client:
        response = client.get(
            "/health",
            headers={"X-Request-ID": request_id, "X-MEC360-Execution-ID": str(EXECUTION)},
        )
    assert response.headers["X-Request-ID"] == request_id
    event = json.loads(next(r.message for r in caplog.records if r.name == "uvicorn.error"))
    assert event["execution_id"] == str(EXECUTION)
    assert event["request_id"] == request_id
    assert event["http_status"] == 200
