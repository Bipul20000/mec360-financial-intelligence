import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import date
from uuid import UUID

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

from mec360 import batch
from mec360.api import app
from mec360.ingest import extract
from mec360.lineage import (
    KEYS,
    SourcePage,
    content_digest,
    record_extraction,
    record_stage,
    trace,
)
from mec360.observability import Evidence
from mec360.reconcile import QualityError, reconcile
from mec360.synthetic import generate

DAY = date(2026, 12, 28)
EXECUTION = UUID("00000000-0000-4000-8000-000000000007")
MISSING = "ORD-20261228-000037-1"
SPLIT = "ORD-20261228-000011-2"


def test_source_page_and_obligation_lineage(tmp_path):
    evidence = Evidence(tmp_path / "observability.db", EXECUTION, DAY, 1, "extract")
    with TestClient(app) as client:
        snapshot = extract(client, DAY, 250, 1, evidence=evidence)
    record_stage(evidence, "quality", snapshot, findings=reconcile(snapshot))
    missing = trace(evidence.database, EXECUTION, MISSING)
    assert missing["source_presence"]["invoices"]["status"] == "ABSENT_IN_VALIDATED_SNAPSHOT"
    assert missing["source_presence"]["ledger"]["matched_records"] == 0
    assert "MISSING_INVOICE" in missing["findings"][0]["codes"]
    assert {r["source"] for r in missing["source_records"]} == {"orders", "obligations"}
    assert all(p["source_total"] == p["records_received"] for p in missing["source_coverage"])
    split = trace(evidence.database, EXECUTION, SPLIT)
    assert len(split["source_records"]) == 4
    assert {r["obligation_id"] for r in split["source_records"]} == {None, SPLIT}
    with closing(sqlite3.connect(evidence.database)) as db:
        requests = {
            json.loads(row[0])["request_id"]
            for row in db.execute(
                "SELECT details_json FROM evidence WHERE event='http_request' AND status='SUCCESS'"
            )
        }
        all_record_requests = {
            row[0] for row in db.execute("SELECT request_id FROM lineage_records")
        }
        assert all_record_requests <= requests
        assert db.execute("SELECT MAX(page_offset) FROM lineage_records").fetchone()[0] >= 200


def test_late_revision_and_retry_trace_are_not_conflated(tmp_path):
    evidence = Evidence(tmp_path / "events.db", EXECUTION, DAY, 1, "extract")
    revised = replace(
        evidence, execution_id=UUID("00000000-0000-4000-8000-000000000008"), revision=2
    )
    with TestClient(app) as client:
        first = extract(client, DAY, 100, 1, evidence=evidence)
        extract(client, DAY, 100, 1, evidence=replace(evidence, attempt=2))
        second = extract(client, DAY, 100, 2, evidence=revised)
    assert content_digest(first) != content_digest(second)
    old = trace(evidence.database, EXECUTION, MISSING, source_attempt=1)
    retry = trace(evidence.database, EXECUTION, MISSING)
    new = trace(evidence.database, revised.execution_id, MISSING)
    assert old["source_attempt"] == 1
    assert retry["source_attempt"] == 2
    assert old["source_records"][0]["request_id"] != retry["source_records"][0]["request_id"]
    assert new["source_presence"]["invoices"]["status"] == "PRESENT"
    with pytest.raises(QualityError, match="execution identity or snapshot content changed"):
        record_stage(evidence, "silver", second)


def test_content_digest_matches_reordering_not_changed_data(tmp_path):
    snapshot = generate(DAY, 100, 1)
    reordered = snapshot.model_copy(update={"orders": tuple(reversed(snapshot.orders))})
    assert content_digest(snapshot) == content_digest(reordered)
    evidence = Evidence(tmp_path / "events.db", EXECUTION, DAY, 1, "silver")
    record_stage(evidence, "bronze", snapshot)
    record_stage(evidence, "silver", reordered)
    record_stage(evidence, "silver", reordered)  # exact retry of the checkpoint is idempotent
    with closing(sqlite3.connect(evidence.database)) as db:
        assert db.execute("SELECT COUNT(*) FROM lineage_stages").fetchone()[0] == 2


def test_failed_lineage_transaction_is_not_partially_visible(tmp_path):
    evidence = Evidence(tmp_path / "events.db", EXECUTION, DAY, 1, "extract")
    snapshot = generate(DAY, 40, 1)
    first = SourcePage("orders", 0, len(snapshot.orders), len(snapshot.orders), "batch", "request")
    with pytest.raises(QualityError, match="missing page lineage"):
        record_extraction(evidence, snapshot, [first])
    with closing(sqlite3.connect(evidence.database)) as db:
        assert db.execute("SELECT COUNT(*) FROM lineage_records").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM lineage_stages").fetchone()[0] == 0


def test_standalone_quality_does_not_claim_missing_source(tmp_path):
    evidence = Evidence(tmp_path / "events.db", EXECUTION, DAY, 1, "gold")
    snapshot = generate(DAY, 100, 1)
    record_stage(evidence, "quality", snapshot, findings=reconcile(snapshot))
    result = trace(evidence.database, EXECUTION, MISSING)
    assert result["source_attempt"] is None
    assert result["source_presence"]["invoices"]["status"] == "NOT_OBSERVED"


def test_batch_local_checkpoints_and_publication_guard(tmp_path, monkeypatch):
    root = tmp_path / "lake"
    database = tmp_path / "events.db"
    snapshot = generate(DAY, 100, 1)
    # Seed a pre-existing typed Silver artifact, to exercise actual replay verification
    # without starting a Spark JVM inside a deterministic unit test.
    silver = root / "silver" / str(DAY) / "revision-1"
    for source, key in KEYS.items():
        directory = silver / source
        directory.mkdir(parents=True)
        rows = sorted(getattr(snapshot, source), key=lambda item: getattr(item, key))
        pq.write_table(
            pa.Table.from_pylist([r.model_dump() for r in rows]), directory / "data.parquet"
        )

    args = [
        "--date",
        str(DAY),
        "--orders",
        "100",
        "--root",
        str(root),
        "--execution-id",
        str(EXECUTION),
        "--evidence-db",
        str(database),
        "--embedded",
    ]
    monkeypatch.setattr("sys.argv", ["batch", "local", *args])
    batch.main()
    result = trace(database, EXECUTION, MISSING)
    assert [s["stage"] for s in result["stage_checkpoints"]] == [
        "ingestion",
        "bronze",
        "silver",
        "quality",
        "gold",
    ]
    assert len({s["content_digest"] for s in result["stage_checkpoints"]}) == 1
    assert result["stage_checkpoints"][-1]["artifact_digest"]
    # Corrupt Gold and ensure even an attempted external publication is blocked.
    output = next((root / "gold").rglob("*.parquet"))
    output.write_bytes(b"corrupt")
    monkeypatch.setattr(
        batch, "publish_bigquery", lambda *a, **kw: pytest.fail("must not contact BigQuery")
    )
    monkeypatch.setattr("sys.argv", ["batch", "publish", *args])
    with pytest.raises(QualityError, match="immutable artifact"):
        batch.main()


def test_failed_ingestion_does_not_create_lineage(tmp_path):
    evidence = Evidence(tmp_path / "events.db", EXECUTION, DAY, 1, "extract")

    def handler(request):
        if request.url.path == "/health":
            return httpx.Response(200, json={"status": "ok"})
        return httpx.Response(400)

    with (
        httpx.Client(transport=httpx.MockTransport(handler), base_url="http://test") as client,
        pytest.raises(httpx.HTTPStatusError),
    ):
        extract(client, DAY, 100, 1, evidence=evidence)
    with closing(sqlite3.connect(evidence.database)) as db:
        assert db.execute("SELECT COUNT(*) FROM evidence WHERE status='FAILED'").fetchone()[0] == 1
        assert not db.execute(
            "SELECT name FROM sqlite_master WHERE name='lineage_records'"
        ).fetchone()
