from datetime import UTC, date, datetime

import pytest
from fastapi.testclient import TestClient

from mec360 import cases, product, product_data
from mec360.case_source import VerifiedSnapshot
from mec360.models import Finding
from mec360.operations import save_observation

DAY = date(2026, 12, 29)
NOW = datetime(2026, 12, 30, 5, tzinfo=UTC)


@pytest.fixture
def lab(tmp_path, monkeypatch):
    evidence = tmp_path / "observability.db"
    save_observation(
        evidence,
        {
            "observation_id": "obs",
            "expected_business_date": str(DAY),
            "observed_at": NOW.isoformat(),
            "pipeline_status": "SUCCESS",
        },
    )
    # Local synthetic fixture; no remote calls or real data edits.
    from mec360.operations import save_publications

    save_publications(evidence, [{"table_suffix": "fixture", "business_date": str(DAY)}])
    issue = Finding(
        obligation_id="OB-1",
        order_id="order",
        expected_paise=100,
        invoiced_paise=None,
        posted_paise=None,
        codes=("MISSING_INVOICE",),
        priority="HIGH",
    )
    clear = Finding(
        obligation_id="OB-1",
        order_id="order",
        expected_paise=100,
        invoiced_paise=100,
        posted_paise=100,
        codes=(),
        priority="NONE",
    )
    version = [VerifiedSnapshot(DAY, 1, "pub1", (issue,))]
    monkeypatch.setattr(product, "read_verified", lambda *_: version[0])
    monkeypatch.setattr(product_data, "read_verified", lambda *_: version[0])
    app = product.create_app(tmp_path, test_host=True)
    creds = dict(
        line.split(": ", 1)
        for line in (tmp_path / "product/initial-credentials.txt").read_text().splitlines()[1:]
    )
    return tmp_path, app, creds, version, clear


def login(app, creds, role):
    client = TestClient(app)
    result = client.post("/api/login", json={"username": role, "password": creds[role]})
    assert result.status_code == 200
    client.headers["X-MEC360-CSRF"] = result.json()["csrf"]
    return client


def action(client, case, action_name, **extra):
    return client.post(
        f"/api/cases/{case['case_id']}/actions",
        json={
            "business_date": str(DAY),
            "action": action_name,
            "version": case["version"],
            "note": "Synthetic investigation note",
            **extra,
        },
    )


def test_authentication_and_csrf(lab):
    _, app, creds, _, _ = lab
    client = TestClient(app)
    assert client.get("/").status_code == 200
    assert client.get("/assets/app.js").status_code == 200
    assert client.get("/api/context").status_code == 401
    c = login(app, creds, "analyst")
    assert c.get("/api/context").json()["dates"] == [str(DAY)]
    assert (
        c.post(
            "/api/import", json={"business_date": str(DAY)}, headers={"X-MEC360-CSRF": "invalid"}
        ).status_code
        == 403
    )
    assert (
        c.post(
            "/api/import",
            json={"business_date": str(DAY)},
            headers={"Origin": "https://outside.example"},
        ).status_code
        == 403
    )
    assert c.post("/api/logout", json={}).status_code == 200
    assert c.get("/api/context").status_code == 401


def test_complete_independent_review(lab):
    data, app, creds, revision, clear = lab
    analyst = login(app, creds, "analyst")
    reviewer = login(app, creds, "reviewer")
    manager = login(app, creds, "manager")
    engineer = login(app, creds, "engineer")
    assert analyst.post("/api/import", json={"business_date": str(DAY)}).status_code == 200
    initial = analyst.get(f"/api/worklist?business_date={DAY}").json()
    assert initial["counts"]["open"] == 1
    case = initial["cases"][0]
    assert action(engineer, case, "start").status_code == 403
    assert action(reviewer, case, "close").status_code == 409
    started = action(analyst, case, "start")
    assert started.status_code == 200
    assert action(analyst, case, "start").status_code == 409
    case = started.json()
    case = action(analyst, case, "submit").json()
    assert case["state"] == "AWAITING_VERIFICATION"
    revision[0] = VerifiedSnapshot(DAY, 2, "pub2", (clear,))
    assert analyst.post("/api/import", json={"business_date": str(DAY)}).status_code == 200
    case = analyst.get(f"/api/worklist?business_date={DAY}").json()["cases"][0]
    assert case["state"] == "READY_TO_CLOSE"
    assert action(reviewer, case, "close").status_code == 409
    case = action(manager, case, "request_review").json()
    assert action(manager, case, "close").status_code == 409
    rejected = action(reviewer, case, "reject_review")
    assert rejected.status_code == 200
    case = rejected.json()
    assert action(reviewer, case, "close").status_code == 409
    case = action(analyst, case, "request_review").json()
    closed = action(reviewer, case, "close")
    assert closed.status_code == 200 and closed.json()["state"] == "CLOSED"
    history = cases.read_cases(data / "financial_cases.db", DAY, case["case_id"])
    assert history[-1]["actor"] == "product:reviewer"
    assert history[-1]["event"] == "CLOSE"


def test_case_evidence_and_assistant(lab):
    _, app, creds, _, _ = lab
    c = login(app, creds, "analyst")
    assert not c.get(f"/api/worklist?business_date={DAY}").json()["synchronized"]
    assert (
        "not synchronized"
        in c.post(
            "/api/assistant", json={"business_date": str(DAY), "question": "How many open cases?"}
        ).json()["answer"]
    )
    assert c.post("/api/import", json={"business_date": str(DAY)}).status_code == 200
    row = c.get(f"/api/worklist?business_date={DAY}").json()["cases"][0]
    detail = c.get(f"/api/cases/{row['case_id']}?business_date={DAY}").json()
    assert detail["rules"][0]["code"] == "MISSING_INVOICE"
    assert detail["case"]["finding"]["invoiced_paise"] is None
    answer = c.post(
        "/api/assistant",
        json={
            "business_date": str(DAY),
            "question": "Explain this case",
            "case_id": row["case_id"],
        },
    ).json()
    assert "Missing" in answer["answer"] and "not confirmed cause" in answer["answer"]
    assert (
        c.post(
            "/api/assistant",
            json={
                "business_date": str(DAY),
                "question": "How many high priority cases?",
                "case_id": row["case_id"],
            },
        )
        .json()["answer"]
        .startswith("1 open")
    )


def test_auth_files_private_and_replay(lab):
    data, _, creds, _, _ = lab
    product.create_app(data, test_host=True)
    for name in ("auth.db", "initial-credentials.txt"):
        path = data / "product" / name
        assert path.stat().st_mode & 0o777 == 0o600
    assert creds["analyst"] not in (data / "product" / "auth.db").read_bytes().decode(
        errors="ignore"
    )
