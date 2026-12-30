import importlib
import json
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from mec360 import analyst_bridge, cases
from mec360.case_source import VerifiedSnapshot
from mec360.models import Finding

DAY = date(2026, 12, 29)
NOW = datetime(2026, 12, 30, 5, tzinfo=UTC)


@pytest.fixture
def workspace(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[1] / "scripts"))
    return importlib.import_module("build_analyst_workspace")


@pytest.fixture
def case(tmp_path):
    finding = Finding(
        obligation_id="ob",
        order_id="order",
        expected_paise=100,
        invoiced_paise=None,
        posted_paise=None,
        codes=("MISSING_INVOICE",),
        priority="HIGH",
    )
    cases.sync(tmp_path / "financial_cases.db", VerifiedSnapshot(DAY, 1, "pub", (finding,)), NOW)
    return cases.read_cases(tmp_path / "financial_cases.db", DAY)[0]


def test_snapshot_missing_is_unknown_and_history_minimized(tmp_path, case):
    snapshot = analyst_bridge.snapshot(tmp_path, NOW)
    assert len(snapshot["cases"]) == 1
    assert snapshot["samples"] is None
    assert snapshot["case_events"][0]["case_id"] == case["case_id"]
    assert "note" not in snapshot["case_events"][0]
    assert "before" not in snapshot["case_events"][0]


def test_case_request_replayed_once(tmp_path, case):
    item = {
        "business_date": str(DAY),
        "case_id": case["case_id"],
        "version": 1,
        "request_id": "00000000-0000-0000-0000-000000000001",
        "action": "start",
        "actor": "analyst",
        "note": "investigate",
        "team": None,
    }
    assert analyst_bridge.process_request(tmp_path, item, NOW) == "APPLIED"
    assert analyst_bridge.process_request(tmp_path, item, NOW) == "APPLIED"
    result = cases.read_cases(tmp_path / "financial_cases.db", DAY)[0]
    assert result["state"] == "IN_PROGRESS"
    assert result["version"] == 2
    with pytest.raises(ValueError, match="version changed"):
        analyst_bridge.process_request(tmp_path, {**item, "request_id": "different"}, NOW)


def test_closed_request_requires_verified_evidence(tmp_path, case, monkeypatch):
    def missing(*_):
        raise ValueError("no publication")

    monkeypatch.setattr(analyst_bridge, "read_verified", missing)
    item = {
        "business_date": str(DAY),
        "case_id": case["case_id"],
        "version": 1,
        "request_id": "id",
        "action": "close",
        "actor": "analyst",
        "note": "review",
    }
    with pytest.raises(ValueError, match="no publication"):
        analyst_bridge.process_request(tmp_path, item, NOW)
    assert cases.read_cases(tmp_path / "financial_cases.db", DAY)[0]["state"] == "OPEN"


def test_literal_does_not_interpolate_raw_values():
    data = {"note": "'; DROP TABLE case_requests; --"}
    assert data["note"] not in analyst_bridge.literal(data)


def test_catalog_filters_models_and_drill_contract(workspace):
    catalog = workspace.catalog(900)
    assert len(catalog) == 7
    specs = [card for _, _, cards in catalog for card in cards]
    assert len(specs) == 39
    assert len([card for card in specs if card["type"] == "model"]) == 6
    assert all(
        card["dataset_query"]["native"]["query"].strip().upper().startswith(("SELECT", "WITH"))
        for card in specs
    )
    settings = workspace.drill_settings({}, 12, "obligation_id", workspace.OBLIGATION)
    behavior = settings["column_settings"]['["name","obligation_id"]']["click_behavior"]
    assert behavior["targetId"] == 12
    assert workspace.DATE in behavior["parameterMapping"]


def test_provision_replay_preserves_original_and_user_content(workspace, monkeypatch):
    state = {"/api/collection": [], "/api/dashboard": [], "/api/card": []}
    next_id = 10

    def api(_client, method, path, **kwargs):
        nonlocal next_id
        if path == "/api/database/2":
            return {"name": "MEC360 Data Warehouse", "engine": "bigquery"}
        if method == "GET" and path in state:
            return state[path]
        if method == "POST":
            result = {**kwargs["json"], "id": next_id}
            next_id += 1
            state[path].append(result)
            if path == "/api/dashboard":
                result["dashcards"] = []
            return result
        route, identifier = path.rsplit("/", 1)
        result = next(r for r in state[route] if r["id"] == int(identifier))
        if method == "PUT":
            result.update(json.loads(json.dumps(kwargs["json"])))
            for card in result.get("dashcards", []):
                if card["id"] < 0:
                    card["id"] = next_id
                    next_id += 1
        return result

    monkeypatch.setattr(workspace, "request", api)
    monkeypatch.setattr(workspace, "operational_database", lambda _: 900)
    original = {"id": 3, "name": "Existing dashboard", "dashcards": []}
    state["/api/dashboard"].append(original)
    workspace.provision(None)
    first = next(d for d in state["/api/dashboard"] if "Financial overview" in d["name"])
    extra = {"id": 999, "card_id": 998, "row": 100, "col": 0, "size_x": 24, "size_y": 2}
    first["dashcards"].append(extra)
    count = len(state["/api/card"])
    workspace.provision(None)
    assert len(state["/api/card"]) == count
    assert original == {"id": 3, "name": "Existing dashboard", "dashcards": []}
    assert sum(c["id"] == 999 for c in first["dashcards"]) == 1
    assert sum(c.get("card_id") is None for c in first["dashcards"]) == 1
