"""Tests for analyst dashboard layout, query scope and in-place provisioning."""

import json
import runpy
from itertools import combinations
from pathlib import Path

import httpx
import pytest

dashboard = runpy.run_path(str(Path(__file__).parents[1] / "scripts" / "build_dashboard.py"))


def test_layout_and_filter_scope():
    questions = dashboard["questions"]()
    assert len({q.name for q in questions}) == len(questions)
    assert {q.tab for q in questions} == set(dashboard["TABS"])
    for q in questions:
        assert 0 <= q.col < 24 and q.col + q.width <= 24 and q.height > 0
        if q.tab == "Operations & RCA" or q.name.startswith("Latest pipeline health"):
            assert "{{business_date}}" not in q.query
    for a, b in combinations(questions, 2):
        if a.tab == b.tab:
            assert (
                a.row + a.height <= b.row
                or b.row + b.height <= a.row
                or a.col + a.width <= b.col
                or b.col + b.width <= a.col
            ), (a.name, b.name)
    revision = next(q for q in questions if q.name == "Exception resolution across revisions")
    assert revision.settings["graph.dimensions"] == ["revision_label"]
    assert revision.settings["graph.metrics"] == ["exception_obligations"]
    report = next(q for q in questions if q.name == "Latest completed financial RCA")
    assert "{{rca_obligation}}" in report.query
    assert "status='COMPLETE'" in report.query
    assert "assessment.recommendations" in report.query
    assert "assessment.findings" in report.query
    assert report.settings["column_settings"]['["name","detail"]']["text_wrapping"]


def test_upgrade_existing_dashboard_in_place(monkeypatch):
    questions = dashboard["questions"]()
    card_ids = {q.name: index for index, q in enumerate(questions, 10)}
    existing_card_id = card_ids["Total orders"]
    previous = {
        "id": 500,
        "card_id": existing_card_id,
        "row": 20,
        "col": 0,
        "size_x": 6,
        "size_y": 3,
    }
    extra = {"id": 501, "card_id": 999, "row": 0, "col": 0, "size_x": 3, "size_y": 3}
    state = {"dashcards": [previous, extra], "parameters": [], "tabs": []}
    updates = {}
    provision = dashboard["provision"]
    namespace = provision.__globals__

    def fake_find(_client, path, name, payload, scope=None):
        if path == "/api/collection":
            return {"id": 1}
        if path == "/api/dashboard":
            return {"id": 2}
        assert scope == 1
        # Both POST and PUT must satisfy the API's optional description contract.
        assert payload["description"] is None or payload["description"].strip()
        return {"id": card_ids[name]}

    def fake_request(_client, method, path, **kwargs):
        if path == "/api/database/2":
            return {"name": "MEC360 Data Warehouse", "engine": "bigquery-cloud-sdk"}
        if method == "GET":
            return state
        assert method == "PUT"
        if path.startswith("/api/card/"):
            updates[path] = kwargs["json"]
            return {}
        assert path == "/api/dashboard/2"
        result = kwargs["json"]
        tab_map = {t["id"]: i for i, t in enumerate(result["tabs"], 100)}
        state.update(result)
        state["tabs"] = [{**t, "id": tab_map[t["id"]]} for t in result["tabs"]]
        state["dashcards"] = [
            {
                **c,
                "id": c["id"] if c["id"] > 0 else 600 - c["id"],
                "dashboard_tab_id": tab_map[c["dashboard_tab_id"]],
            }
            for c in result["dashcards"]
        ]
        return state

    monkeypatch.setitem(namespace, "find_or_create", fake_find)
    monkeypatch.setitem(namespace, "request", fake_request)
    assert provision(None).endswith("/dashboard/2")
    assert [t["name"] for t in state["tabs"]] == list(dashboard["TABS"])
    assert len(updates) == len(questions)
    high = updates[f"/api/card/{card_ids['Open high-priority obligations']}"]
    assert high["description"] is None
    assert len(state["dashcards"]) == len(questions) + 1
    total = next(c for c in state["dashcards"] if c["card_id"] == existing_card_id)
    assert total["id"] == 500 and total["row"] == 8
    assert any(c["card_id"] == 999 for c in state["dashcards"])
    ids_before = {c["card_id"]: c["id"] for c in state["dashcards"]}
    provision(None)
    assert {c["card_id"]: c["id"] for c in state["dashcards"]} == ids_before


def test_create_card_with_blank_description_and_report_validation_fields():
    request = dashboard["request"]

    def handler(req):
        payload = json.loads(req.content)
        if payload.get("description") == "":
            return httpx.Response(400, json={"errors": {"description": "private server detail"}})
        return httpx.Response(200, json={"id": 42})

    with httpx.Client(base_url="http://test", transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(RuntimeError, match="HTTP 400; validation fields: description") as exc:
            request(client, "POST", "/api/card", json={"description": ""})
        assert "private server detail" not in str(exc.value)
        assert request(client, "POST", "/api/card", json={"description": None}) == {"id": 42}


def test_session_failure_does_not_expose_response_body():
    def handler(req):
        return httpx.Response(400, json={"errors": {"password": "private password"}})

    with httpx.Client(base_url="http://test", transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(RuntimeError, match="HTTP 400") as exc:
            dashboard["request"](client, "POST", "/api/session", json={"password": "secret"})
        assert "password" not in str(exc.value)
        assert "secret" not in str(exc.value)


def test_query_preflight_expands_optional_parameters_and_renders_empty_report():
    render = dashboard["render_dry_run"]
    questions = dashboard["questions"]()
    report = next(q for q in questions if q.name == "Latest completed financial RCA")
    default, params = render(report.query, filters=False)
    assert not params and "[[" not in default and "{{" not in default
    assert "FROM UNNEST([1]) AS singleton WHERE NOT EXISTS" in default
    assert "SELECT r.section AS section, r.detail AS detail FROM report_rows AS r" in default
    filtered, params = render(report.query, filters=True)
    assert "@business_date" in filtered and "@rca_obligation" in filtered
    assert {p.name for p in params} == {"business_date", "rca_obligation"}
    for q in questions:
        for mode in (False, True):
            sql, _ = render(q.query, filters=mode)
            assert "[[" not in sql and "{{" not in sql
    tracker = next(q for q in questions if q.name == "Exception investigation tracker")
    assert "invoice_gap_inr" in tracker.query and "posting_gap_inr" in tracker.query
    assert "invoiced_inr" in tracker.query
    timing = next(q for q in questions if q.name == "Airflow task states")
    assert "INVALID_SOURCE_TIMING" in timing.query and "TIMING_MISMATCH" in timing.query
    assert "reported_seconds" in timing.query and "elapsed_seconds" in timing.query
    assert any(q.name.startswith("AI insights") for q in questions)


def test_current_technical_insight_matches_monitor_not_financial_date():
    card = next(
        q for q in dashboard["questions"]() if q.name == "AI insights — current pipeline incident"
    )
    assert card.tab == "Overview" and card.row == 3
    assert "{{business_date}}" not in card.query
    assert "r.business_date=h.expected_business_date" in card.query
    assert "r.execution_id IS NOT DISTINCT FROM h.execution_id" in card.query
    assert "r.kind!='FINANCIAL_EXCEPTION'" in card.query
    assert "NO ACTIVE INCIDENT" in card.query and "AWAITING RCA" in card.query
    assert "MONITOR UNKNOWN" in card.query
    assert "$.assessment.remediation[0].location" in card.query
    assert "$.assessment.remediation[0].action" in card.query


def test_technical_detail_preserves_completed_assessment_after_closure():
    query = dashboard["rca_detail_query"](False)
    assert "kind!='FINANCIAL_EXCEPTION' AND status='COMPLETE'" in query
    assert "latest_attempt AS" in query
    assert "'Latest incident / attempt state'" in query
    assert "a.latest_state" in query
    overview = next(
        q for q in dashboard["questions"]() if q.name.startswith("AI insights — completed")
    )
    assert "WHERE NOT EXISTS (SELECT 1 FROM completed)" in overview.query
    assert "No completed AI assessment" in overview.query
    queue = next(q for q in dashboard["questions"]() if q.name == "Financial RCA queue")
    assert "$.pending_reason" in queue.query
