from uuid import uuid4

import pytest

from mec360 import rca
from mec360.config import Settings
from mec360.diagnostic_rules import triage
from mec360.operations import documents, transaction
from mec360.rca_routing import defer_model

DAY = "2026-12-29"


def incident_and_evidence(code="FileNotFoundError", log_status="COMPLETE", task_lookup="COMPLETE"):
    incident = {"kind": "TECHNICAL_FAILURE", "execution_id": "run", "business_date": DAY}
    run = {
        "execution_id": "run",
        "state": "FAILED",
        "task_lookup": task_lookup,
        "tasks": [{"task_id": "silver", "state": "failed", "try_number": 2, "map_index": -1}],
    }
    observation = {
        "observation_id": "obs",
        "pipeline_status": "FAILED",
        "airflow_health": "HEALTHY",
        "freshness": "STALE",
        "expected_business_date": DAY,
        "execution_id": "run",
        "runs": [run],
    }
    evidence = [
        {"type": "watchdog", "evidence_id": "obs", "data": observation},
        {
            "type": "airflow_task_diagnostic",
            "evidence_id": "log",
            "data": {
                "execution_id": "run",
                "task_id": "silver",
                "task_state": "failed",
                "attempt": 2,
                "map_index": -1,
                "log_status": log_status,
                "error_types": [code],
            },
        },
    ]
    return incident, observation, evidence


@pytest.mark.parametrize(
    "code,log_status,task_lookup,expected",
    [
        ("FileNotFoundError", "COMPLETE", "COMPLETE", True),
        ("FileNotFoundError", "PARTIAL", "COMPLETE", False),
        ("FileNotFoundError", "COMPLETE", "PARTIAL", False),
        ("RuntimeError", "COMPLETE", "COMPLETE", False),
        ("CalledProcessError", "COMPLETE", "COMPLETE", False),
    ],
)
def test_routing_requires_complete_specific_symptom(code, log_status, task_lookup, expected):
    incident, _, evidence = incident_and_evidence(code, log_status, task_lookup)
    assert defer_model(evidence, incident, triage(evidence, incident["kind"])) is expected


def test_multiple_or_conflicting_failures_keep_model_path():
    incident, obs, evidence = incident_and_evidence()
    obs["runs"][0]["tasks"].append({"task_id": "other", "state": "failed", "try_number": 1})
    assert not defer_model(evidence, incident, triage(evidence, incident["kind"]))
    obs["runs"][0]["tasks"].pop()
    evidence[1]["data"]["error_types"].append("RuntimeError")
    assert not defer_model(evidence, incident, triage(evidence, incident["kind"]))


@pytest.mark.parametrize(
    "codes,expected",
    [
        (["MISSING_INVOICE"], True),
        (["MISSING_INVOICE", "UNKNOWN_CODE"], False),
        (["INVOICE_AMOUNT_MISMATCH"], False),
    ],
)
def test_financial_routing_conservative(codes, expected):
    incident = {"kind": "FINANCIAL_EXCEPTION", "obligation_id": "one"}
    evidence = [
        {"type": "finding", "evidence_id": "fin", "data": {"obligation_id": "one", "codes": codes}}
    ]
    assert defer_model(evidence, incident, triage(evidence, incident["kind"])) is expected


def test_opt_in_skips_model_retains_pending_and_allows_later_ai(tmp_path, monkeypatch):
    incident, obs, evidence = incident_and_evidence()
    path = tmp_path / "ops.db"
    calls = []
    monkeypatch.setattr(rca, "candidates", lambda *_: [incident])
    monkeypatch.setattr(rca, "collect", lambda *_: evidence)

    def provider(items, kind):
        calls.append(kind)
        return "test-model", rca.Assessment(
            summary="Observed symptom",
            confidence="LOW",
            cause_status="UNKNOWN",
            findings=[rca.Finding(statement="Missing artifact signal", evidence_ids=["log"])],
            unknowns=["Cause unknown"],
            recommendations=[],
            remediation=[
                rca.Remediation(
                    target="silver",
                    location="UNKNOWN",
                    suggested_owner="DATA_ENGINEERING",
                    action="Inspect artifact",
                    validation="Verify expected digest",
                    evidence_ids=["log"],
                )
            ],
        )

    assert (
        rca.investigate(path, obs, enabled=True, rules_first=True, provider=provider, daily_limit=1)
        == 1
    )
    assert calls == []
    repeated = {**obs, "observation_id": str(uuid4())}
    assert rca.investigate(path, repeated, enabled=True, rules_first=True, provider=provider) == 0
    with transaction(path) as db:
        initial = documents(db, "rca_reports")[0]
    assert initial["status"] == "PENDING" and initial["model"] is None
    assert initial["routing_decision"] == "RULES_FIRST"
    assert initial["deterministic_triage"]["cause_status"] == "UNKNOWN"
    assert rca.investigate(path, obs, enabled=True, provider=provider, daily_limit=1) == 1
    assert calls == ["TECHNICAL_FAILURE"]
    with transaction(path) as db:
        reports = documents(db, "rca_reports")
    assert {report["status"] for report in reports} == {"PENDING", "COMPLETE"}
    assert reports[0] == initial


def test_unknown_routes_to_existing_provider(tmp_path, monkeypatch):
    incident, obs, evidence = incident_and_evidence("RuntimeError")
    monkeypatch.setattr(rca, "candidates", lambda *_: [incident])
    monkeypatch.setattr(rca, "collect", lambda *_: evidence)
    calls = []

    def provider(*_):
        calls.append(True)
        raise ValueError("synthetic provider failure")

    assert (
        rca.investigate(tmp_path / "ops.db", obs, enabled=True, rules_first=True, provider=provider)
        == 1
    )
    assert calls == [True]


def test_config_opt_in_only(tmp_path):
    path = tmp_path / ".env"
    assert not Settings.load(path, environ={}).rca_rules_first
    settings = Settings.load(path, environ={"MEC360_RCA_RULES_FIRST": "true"})
    assert settings.rca_rules_first and settings.status()["rca_rules_first"]
    with pytest.raises(ValueError):
        Settings.load(path, environ={"MEC360_RCA_RULES_FIRST": "maybe"})
