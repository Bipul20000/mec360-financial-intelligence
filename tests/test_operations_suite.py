from datetime import UTC, date, datetime, timedelta

import pytest

from mec360 import operations_suite as suite
from mec360.case_source import VerifiedSnapshot
from mec360.config import Settings
from mec360.models import Finding
from mec360.operations import save_observation
from mec360.ops_dashboard import render

DAY = date(2026, 12, 29)
NOW = datetime(2026, 12, 30, 5, tzinfo=UTC)


@pytest.fixture
def cycle(tmp_path, monkeypatch):
    evidence = tmp_path / "evidence.db"
    save_observation(
        evidence,
        {
            "observation_id": "obs",
            "observed_at": NOW.isoformat(),
            "expected_business_date": DAY.isoformat(),
            "published_business_date": DAY.isoformat(),
            "published_revision": 1,
            "publication_observed": True,
            "freshness": "CURRENT",
            "pipeline_status": "SUCCESS",
        },
    )
    original = suite.telemetry.collect

    def sample(database, day, now):
        return original(database, day, now, host=lambda _: {"cpu_percent": 1})

    monkeypatch.setattr(suite.telemetry, "collect", sample)
    finding = Finding(
        obligation_id="one",
        order_id="order",
        expected_paise=100,
        invoiced_paise=None,
        posted_paise=None,
        codes=("MISSING_INVOICE",),
        priority="HIGH",
    )
    snapshot = VerifiedSnapshot(DAY, 1, "publication", (finding,))
    monkeypatch.setattr(suite, "read_verified", lambda *_: snapshot)
    monkeypatch.setattr(
        suite.anomalies,
        "analyze",
        lambda *_: {
            "publication_id": "publication",
            "report_id": "report",
            "business_date": str(DAY),
            "metrics": {},
            "summary": {},
        },
    )

    def run(now=NOW, **kwargs):
        return suite.run_cycle(evidence, tmp_path / "lake", tmp_path, DAY, now, **kwargs)

    return run


def test_preview_is_read_only(cycle, tmp_path):
    report = cycle(preview=True, historical=True)
    assert report["financial"]["obligations"] == 1
    assert not (tmp_path / "financial_cases.db").exists()
    assert not (tmp_path / "enterprise_telemetry.db").exists()
    assert not (tmp_path / "anomaly_reports.db").exists()
    assert (
        tmp_path / "operations" / f"{DAY}-historical-preview.html"
    ).stat().st_mode & 0o777 == 0o600


def test_stale_observation_does_not_open_cases(cycle, tmp_path):
    report = cycle(NOW + timedelta(days=1))
    assert report["pipeline"] == "UNKNOWN"
    assert report["stages"]["Verified publication"].startswith("SKIPPED")
    assert not (tmp_path / "financial_cases.db").exists()


def test_case_sync_is_replay_safe(cycle, tmp_path):
    first = cycle(historical=True)
    second = cycle(historical=True)
    assert first["cases"]["open"] == second["cases"]["open"] == 1
    assert first["stages"]["Case synchronization"] == "COMPLETE"
    assert (tmp_path / "financial_cases.db").stat().st_mode & 0o777 == 0o600
    assert first["stages"]["Statistical analysis"] == "COMPLETE"
    assert second["stages"]["Statistical analysis"] == "COMPLETE"


def test_failure_isolated(cycle, monkeypatch):
    def failed(*_):
        raise ValueError("private details")

    monkeypatch.setattr(suite, "read_verified", failed)
    report = cycle(historical=True)
    assert report["stages"]["Verified publication"] == "FAILED (ValueError)"
    assert report["stages"]["Case summary"] == "COMPLETE"
    assert "private details" not in str(report)


def test_lock_and_escape(tmp_path):
    directory = tmp_path / "operations"
    with (
        suite.cycle_lock(directory),
        pytest.raises(RuntimeError, match="already running"),
        suite.cycle_lock(directory),
    ):
        pass
    assert "<script>" not in render({"pipeline": "<script>"})


def test_operations_opt_in(tmp_path):
    path = tmp_path / "missing.env"
    assert not Settings.load(path, environ={}).enable_operations
    assert Settings.load(path, environ={"MEC360_ENABLE_OPERATIONS": "true"}).enable_operations


def test_live_cycle_enables_only_verified_date(cycle, tmp_path):
    report = cycle()
    assert report["pipeline"] == "SUCCESS"
    assert report["cases"]["open"] == 1
    assert report["stages"]["Telemetry persistence"] == "COMPLETE"
    assert report["stages"]["SLA escalation"] == "COMPLETE"
    assert report["stages"]["Statistical analysis"] == "COMPLETE"
    assert (tmp_path / "operations" / f"{DAY}.html").is_file()


def test_changed_revision_blocks_live_sync(cycle, tmp_path, monkeypatch):
    monkeypatch.setattr(suite, "read_verified", lambda *_: VerifiedSnapshot(DAY, 2, "changed", ()))
    report = cycle()
    assert report["stages"]["Verified publication"] == "FAILED (ValueError)"
    assert not (tmp_path / "financial_cases.db").exists()
