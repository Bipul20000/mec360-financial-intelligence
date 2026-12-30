from datetime import UTC, date, datetime, timedelta
from uuid import uuid4

import pyarrow.parquet as pq
import pytest

from mec360.case_source import CaseSourceError, VerifiedSnapshot, read_verified
from mec360.cases import escalate, read_cases, sync, transition
from mec360.lake import digest_snapshot, gold
from mec360.lineage import file_digest, record_stage
from mec360.models import Finding
from mec360.observability import Evidence
from mec360.operations import save_publications
from mec360.reconcile import RULE_VERSION, reconcile
from mec360.synthetic import generate

DAY = date(2026, 12, 29)
NOW = datetime(2026, 12, 30, 5, tzinfo=UTC)


def finding(key="one", codes=("MISSING_INVOICE",), priority="HIGH"):
    return Finding(
        obligation_id=key,
        order_id="same-order",
        expected_paise=-1000,
        invoiced_paise=None if codes else -1000,
        posted_paise=None if codes else -1000,
        codes=codes,
        priority=priority,
    )


def snapshot(revision, *findings):
    return VerifiedSnapshot(DAY, revision, f"marker-{revision}", tuple(findings))


def publish_fixture(tmp_path, revision=1, committed=True):
    source = generate(DAY, 100, revision)
    findings = reconcile(source)
    db = tmp_path / "evidence.db"
    execution = uuid4()
    artifact = gold(tmp_path / "lake", DAY, revision, source, findings)
    evidence = Evidence(db, execution, DAY, revision, "publish")
    record_stage(
        evidence,
        "publish_input",
        source,
        artifact=str(artifact),
        artifact_digest=file_digest(artifact),
        findings=findings,
    )
    if committed:
        save_publications(
            db,
            [
                {
                    "table_suffix": f"{DAY:%Y%m%d}_r{revision}",
                    "business_date": str(DAY),
                    "revision": revision,
                    "execution_id": str(execution),
                    "rule_version": RULE_VERSION,
                    "input_digest": digest_snapshot(source),
                    "row_count": pq.read_metadata(artifact).num_rows,
                }
            ],
        )
    else:
        save_publications(db, [])
    return db, artifact, tuple(findings)


def test_verified_source_excludes_order_only_rows_and_is_read_only(tmp_path):
    db, artifact, findings = publish_fixture(tmp_path)
    before = db.read_bytes()
    observed = read_verified(db, tmp_path / "lake", DAY)
    assert observed.revision == 1
    assert set(observed.findings) == set(findings)
    assert len(observed.findings) < pq.read_metadata(artifact).num_rows
    assert db.read_bytes() == before
    artifact.write_bytes(b"changed")
    with pytest.raises(CaseSourceError, match="digest"):
        read_verified(db, tmp_path / "lake", DAY)


def test_missing_commit_rejects_unpublished_findings(tmp_path):
    db, _, _ = publish_fixture(tmp_path, committed=False)
    with pytest.raises(CaseSourceError, match="No retained verified publication"):
        read_verified(db, tmp_path / "lake", DAY)


def test_idempotent_case_creation_and_one_case_per_obligation(tmp_path):
    path = tmp_path / "cases.db"
    one = finding(codes=("MISSING_INVOICE", "INVALID_POSTING_REFERENCE"))
    two = finding("two")
    first = snapshot(1, one, two, finding("clean", (), "NONE"))
    assert sync(path, first, NOW)["events"] == {"CREATED": 2}
    rows = read_cases(path, DAY)
    assert len(rows) == 2 and len({r["case_id"] for r in rows}) == 2
    assert rows[0]["finding"]["expected_paise"] == -1000
    assert rows[0]["finding"]["currency"] == "INR"
    assert rows[0]["assigned_team"] == "FINANCE_REVIEW"
    assert sync(path, first, NOW + timedelta(hours=2))["replayed"]
    assert read_cases(path, DAY) == rows
    with pytest.raises(ValueError, match="older or changed"):
        sync(path, VerifiedSnapshot(DAY, 1, "changed", first.findings), NOW)


def test_closure_requires_present_clear_finding_and_explicit_operator(tmp_path):
    path = tmp_path / "cases.db"
    sync(path, snapshot(1, finding()), NOW)
    case = read_cases(path, DAY)[0]
    key = case["case_id"]
    with pytest.raises(ValueError, match="invalid case transition"):
        transition(path, DAY, key, 1, "close", "analyst", "review", NOW)
    started = transition(path, DAY, key, 1, "start", "analyst", "review", NOW)
    with pytest.raises(ValueError, match="version changed"):
        transition(path, DAY, key, 1, "submit", "analyst", "review", NOW)
    transition(path, DAY, key, started["version"], "submit", "analyst", "source check", NOW)
    sync(path, snapshot(2), NOW)
    absent = read_cases(path, DAY)[0]
    assert absent["evidence_state"] == "ABSENT" and absent["finding_revision"] == 1
    assert absent["state"] != "READY_TO_CLOSE"
    sync(path, snapshot(3, finding(codes=(), priority="NONE")), NOW)
    clear = read_cases(path, DAY)[0]
    assert clear["state"] == "READY_TO_CLOSE"
    closed = transition(path, DAY, key, clear["version"], "close", "analyst", "verified clean", NOW)
    assert closed["state"] == "CLOSED"
    sync(path, snapshot(4, finding()), NOW + timedelta(hours=2))
    reopened = read_cases(path, DAY)[0]
    assert reopened["state"] == "OPEN" and reopened["case_id"] == key
    assert reopened["deadline"] == (NOW + timedelta(hours=26)).isoformat()
    assert [ev["event"] for ev in read_cases(path, DAY, key)] == [
        "CREATED",
        "START",
        "SUBMIT",
        "OBLIGATION_ABSENT",
        "VERIFIED_CLEAR",
        "CLOSE",
        "REOPENED",
    ]


def test_sla_breach_dedup_and_manual_team_retained(tmp_path):
    path = tmp_path / "cases.db"
    sync(path, snapshot(1, finding(codes=("MISSING_POSTING",), priority="MEDIUM")), NOW)
    case = read_cases(path, DAY)[0]
    key = case["case_id"]
    transition(path, DAY, key, 1, "assign", "operator", "manual routing", NOW, "FINANCE_REVIEW")
    sync(path, snapshot(2, finding()), NOW + timedelta(hours=3))
    case = read_cases(path, DAY)[0]
    assert case["assigned_team"] == "FINANCE_REVIEW"
    assert case["deadline"] == (NOW + timedelta(hours=24)).isoformat()
    assert escalate(path, DAY, NOW + timedelta(hours=23)) == []
    assert escalate(path, DAY, NOW + timedelta(hours=24)) == [key]
    assert escalate(path, DAY, NOW + timedelta(hours=25)) == []
    with pytest.raises(ValueError, match="older or changed"):
        sync(path, snapshot(1, finding()), NOW)
