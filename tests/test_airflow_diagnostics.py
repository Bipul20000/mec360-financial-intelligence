import json

import httpx
import pytest

from mec360 import airflow_diagnostics as diagnostics
from mec360 import rca


def test_native_log_diagnostics_never_retain_secret_values():
    content = [
        'File "/Users/local/project/src/mec360/ingest.py", line 42, in extract',
        "ConnectError: connection refused; password=secret-example",
        {"event": "ModuleNotFoundError: No module named example; token=sample-private"},
        {
            "exception": [
                {
                    "frames": [
                        {
                            "filename": "/tmp/project/dags/mec360_daily.py",
                            "lineno": 60,
                            "locals": {"key": "secret-example"},
                        }
                    ]
                }
            ]
        },
    ]
    result = diagnostics.safe_diagnostics(content)
    assert "ConnectError" in result["error_types"]
    assert "CONNECTION_REFUSED" in result["signals"]
    assert "MISSING_MODULE" in result["signals"]
    assert {f["location"] for f in result["project_frames"]} == {
        "src/mec360/ingest.py:42",
        "dags/mec360_daily.py:60",
    }
    exported = json.dumps(result)
    assert "secret-example" not in exported and "sample-private" not in exported
    assert "/Users/" not in exported and "/tmp/" not in exported


def test_task_states_retry_logs_pagination_and_auth():
    requests = []

    def handler(request):
        requests.append(request)
        if request.url.path.endswith("taskInstances"):
            return httpx.Response(
                200,
                json={
                    "total_entries": 3,
                    "task_instances": [
                        {"task_id": "extract_bronze", "state": "success", "try_number": 2},
                        {"task_id": "spark_silver", "state": "up_for_retry", "try_number": 1},
                        {"task_id": "publish_bigquery", "state": "queued", "try_number": 0},
                    ],
                },
            )
        if "spark_silver" in request.url.path:
            return httpx.Response(403)
        if request.url.params.get("token"):
            return httpx.Response(
                200, json={"content": ["TimeoutError: timed out"], "continuation_token": None}
            )
        return httpx.Response(
            200,
            json={
                "content": ["ConnectError: connection refused"],
                "continuation_token": "opaque-secret",
            },
        )

    with httpx.Client(base_url="http://test", transport=httpx.MockTransport(handler)) as client:
        result, budget = diagnostics.fetch_tasks(client, "dag", "manual:1", 3)
    assert result["task_lookup"] == "COMPLETE"
    assert len(result["tasks"]) == 3
    assert budget == 1
    entry = result["tasks"][0]["diagnostics"][0]
    assert entry["attempt"] == 1 and entry["log_status"] == "COMPLETE"
    assert entry["error_types"] == ["ConnectError", "TimeoutError"]
    assert result["tasks"][1]["diagnostics"][0]["log_status"] == "AUTH_REQUIRED"
    assert not result["tasks"][2]["diagnostics"]
    assert "opaque-secret" not in json.dumps(result)
    assert len(requests) == 4


def test_task_log_budget_deferred_and_partial():
    def handler(request):
        if request.url.path.endswith("taskInstances"):
            return httpx.Response(
                200,
                json={
                    "task_instances": [{"task_id": "silver", "state": "failed", "try_number": 3}],
                    "total_entries": 1,
                },
            )
        return httpx.Response(
            200, json={"content": ["ValueError: bad input"], "continuation_token": "next"}
        )

    with httpx.Client(base_url="http://test", transport=httpx.MockTransport(handler)) as client:
        result, budget = diagnostics.fetch_tasks(client, "dag", "run", 1)
    attempts = result["tasks"][0]["diagnostics"]
    assert budget == 0
    assert [a["log_status"] for a in attempts] == ["PARTIAL", "DEFERRED", "DEFERRED"]


def test_rca_rejects_unobserved_remediation_target():
    evidence = [
        {
            "evidence_id": "1",
            "data": {"task_id": "spark_silver", "location": "src/mec360/silver.py:42"},
        }
    ]
    assessment = rca.Assessment(
        summary="Task failed",
        confidence="MEDIUM",
        cause_status="SUSPECTED",
        findings=[rca.Finding(statement="Observed failure", evidence_ids=["1"])],
        unknowns=[],
        recommendations=[],
        remediation=[
            rca.Remediation(
                target="spark_silver",
                location="src/mec360/silver.py:42",
                suggested_owner="DATA_ENGINEERING",
                action="Inspect stage",
                validation="Verify retry",
                evidence_ids=["1"],
            )
        ],
    )
    assert rca.validate_assessment(assessment.model_dump_json(), evidence) == assessment
    assessment.remediation[0].location = "src/mec360/silver.py:999"
    with pytest.raises(ValueError, match="reference"):
        rca.validate_assessment(assessment.model_dump_json(), evidence)


def test_verified_impact_integer_paise_and_unknown():
    result = rca.measured_impact(
        {
            "obligation_id": "x",
            "finding": {
                "expected_paise": 12001,
                "posted_paise": 11000,
                "invoiced_paise": None,
                "codes": ["MISSING_INVOICE"],
            },
        }
    )
    assert result["posting_gap_paise"] == 1001
    assert result["invoice_gap_paise"] is None
    assert rca.measured_impact({})["status"] == "UNKNOWN"


def test_regression_fault_signal():
    result = diagnostics.safe_diagnostics(["AirflowFailException: MEC360_REGRESSION_FAULT_SILVER"])
    assert result["error_types"] == ["AirflowFailException"]
    assert result["signals"] == ["REGRESSION_FAULT_SILVER"]
