from datetime import date

import pytest

from mec360.diagnose import diagnose_day
from mec360.diagnostic_rules import FINANCIAL_RULES, triage
from mec360.operations import save_report

DAY = date(2026, 12, 29)


def task_evidence(attempt=3, state="failed", status="COMPLETE"):
    return [
        {
            "type": "watchdog",
            "evidence_id": "observe",
            "data": {
                "runs": [
                    {
                        "execution_id": "run",
                        "tasks": [
                            {"task_id": "silver", "state": state, "try_number": 3, "map_index": -1}
                        ],
                    }
                ]
            },
        },
        {
            "type": "airflow_task_diagnostic",
            "evidence_id": "log",
            "data": {
                "execution_id": "run",
                "task_id": "silver",
                "task_state": state,
                "attempt": attempt,
                "log_status": status,
                "error_types": ["FileNotFoundError"],
            },
        },
    ]


def test_known_failure_is_evidence_backed_not_proven_cause():
    evidence = task_evidence()
    result = triage(evidence, "TECHNICAL_FAILURE")
    assert result == triage(evidence, "TECHNICAL_FAILURE")
    assert result["status"] == "MATCHED"
    assert result["cause_status"] == "UNKNOWN"
    assert result["human_review_required"] is True
    assert result["findings"][0]["evidence_id"] == "log"
    assert result["findings"][0]["target"] == "silver"


@pytest.mark.parametrize(
    "attempt,state,status",
    [(2, "failed", "COMPLETE"), (3, "success", "COMPLETE"), (3, "failed", "UNAVAILABLE")],
)
def test_old_successful_or_unavailable_attempt_not_diagnosed(attempt, state, status):
    result = triage(task_evidence(attempt, state, status), "TECHNICAL_FAILURE")
    assert result["status"] == "NO_KNOWN_RULE"


def test_all_financial_codes_preserved_and_no_invented_amounts():
    item = {
        "type": "finding",
        "evidence_id": "finding",
        "data": {
            "obligation_id": "obligation-1",
            "codes": list(FINANCIAL_RULES),
            "expected_paise": 12345,
        },
    }
    result = triage([item], "FINANCIAL_EXCEPTION")
    assert {finding["code"] for finding in result["findings"]} == set(FINANCIAL_RULES)
    assert all(finding["target"] == "obligation-1" for finding in result["findings"])
    assert result["cause_status"] == "UNKNOWN"
    assert triage([item], "TECHNICAL_FAILURE")["findings"] == []


def test_incomplete_lookup_never_reports_missed_or_unverified_publication():
    item = {
        "type": "watchdog",
        "evidence_id": "obs",
        "data": {
            "pipeline_status": "MISSED",
            "run_lookup_complete": False,
            "overdue": True,
            "publication_observed": False,
            "freshness": "STALE",
        },
    }
    assert triage([item], "SCHEDULE_OR_PUBLICATION_INCIDENT")["findings"] == []
    item["data"]["run_lookup_complete"] = True
    item["data"]["publication_observed"] = True
    result = triage([item], "SCHEDULE_OR_PUBLICATION_INCIDENT")
    assert {finding["code"] for finding in result["findings"]} == {
        "MISSED",
        "PUBLICATION_NOT_CURRENT",
    }


def test_historical_reader_is_date_specific_read_only_and_model_free(tmp_path):
    path = tmp_path / "evidence.db"
    for report_id, day in [("1", str(DAY)), ("2", "2026-12-28")]:
        save_report(
            path,
            {
                "report_id": report_id,
                "business_date": day,
                "kind": "TECHNICAL_FAILURE",
                "status": "FAILED",
                "evidence_bundle": task_evidence(),
            },
        )
    before = path.read_bytes()
    result = diagnose_day(path, DAY)
    assert len(result) == 1
    assert result[0]["report_id"] == "1"
    assert result[0]["diagnostic"]["status"] == "MATCHED"
    assert path.read_bytes() == before
    assert diagnose_day(path, date(2026, 12, 30)) == []


def test_missing_database_not_created(tmp_path):
    import sqlite3

    missing = tmp_path / "missing.db"
    with pytest.raises(sqlite3.OperationalError):
        diagnose_day(missing, DAY)
    assert not missing.exists()
