from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest

from mec360.observability import Evidence
from mec360.operations import save_observation
from mec360.telemetry import collect, observation_metrics, persist
from mec360.telemetry_gcp import export_sample, payloads

DAY = date(2026, 12, 29)
NOW = datetime(2026, 12, 30, 3, tzinfo=UTC)


def observation(execution=None, **overrides):
    return {
        "observation_id": "obs",
        "observed_at": NOW.isoformat(),
        "expected_business_date": DAY.isoformat(),
        "execution_id": execution,
        "pipeline_status": "FAILED",
        "airflow_health": "HEALTHY",
        "freshness": "STALE",
        "publication_observed": True,
        "overdue": True,
        **overrides,
    }


def sample(identifier, **metrics):
    return {
        "sample_id": identifier,
        "observed_at": NOW.isoformat(),
        "business_date": str(DAY),
        "metrics": metrics,
    }


def test_collect_uses_business_date_and_execution_and_does_not_write(tmp_path):
    database = tmp_path / "ops.db"
    execution = uuid4()
    evidence = Evidence(database, execution, DAY, 1, "extract")
    evidence.emit("ingestion", "http_request", "SUCCESS", duration_ms=20)
    evidence.emit("ingestion", "http_request", "RETRYING", duration_ms=40)
    Evidence(database, uuid4(), DAY, 1, "extract").emit("ingestion", "http_request", "FAILED")
    save_observation(database, observation(str(execution)))
    save_observation(
        database, observation(observation_id="other", expected_business_date="2026-12-28")
    )
    before = database.read_bytes()
    record = collect(database, DAY, NOW, host=lambda _: {"host_cpu_percent": 1.0})
    assert record["observation_id"] == "obs"
    assert record["metrics"]["ingestion_requests"] == 2
    assert record["metrics"]["ingestion_retries"] == 1
    assert record["metrics"]["ingestion_errors"] == 0
    assert record["metrics"]["ingestion_mean_latency_ms"] == 30
    assert database.read_bytes() == before


def test_stale_or_missing_evidence_cannot_claim_healthy():
    assert observation_metrics(None, NOW) == {"watchdog_current": 0}
    stale = observation_metrics(observation(), NOW + timedelta(minutes=16))
    assert stale["watchdog_current"] == 0
    assert "pipeline_failed" not in stale
    assert "publication_stale" not in stale
    assert "publication_stale" not in observation_metrics(
        observation(publication_observed=False), NOW
    )


def test_alert_transitions_deduplicate_and_unknown_does_not_recover(tmp_path):
    path = tmp_path / "telemetry.db"
    first = sample("1", pipeline_failed=1, watchdog_current=1, host_memory_percent=90)
    opened = persist(path, first)
    assert {event["code"] for event in opened} == {"PIPELINE_FAILED", "HOST_MEMORY_HIGH"}
    assert persist(path, first) == []
    assert persist(path, sample("2", pipeline_failed=1, watchdog_current=1)) == []
    unknown = persist(path, sample("3", watchdog_current=0))
    assert [event["code"] for event in unknown] == ["WATCHDOG_NOT_CURRENT"]
    recovered = persist(
        path, sample("4", pipeline_failed=0, watchdog_current=1, host_memory_percent=30)
    )
    assert {event["code"] for event in recovered} == {
        "PIPELINE_FAILED",
        "WATCHDOG_NOT_CURRENT",
        "HOST_MEMORY_HIGH",
    }
    assert all(event["state"] == "RESOLVED" for event in recovered)
    with pytest.raises(ValueError, match="identity reused"):
        persist(path, sample("1", pipeline_failed=0))


def test_gcp_payload_allowlists_metrics_and_uses_fixed_resource():
    record = sample("abc", host_cpu_percent=2, password="not exported")
    metrics, logs = payloads("sample-project", "worker-1", record, [])
    assert len(metrics["timeSeries"]) == 1
    assert "password" not in str(logs)
    assert metrics["timeSeries"][0]["metric"]["labels"] == {"instance": "worker-1"}
    assert logs["entries"][0]["insertId"] == "abc"
    with pytest.raises(ValueError):
        payloads("bad/project", "worker-1", record, [])


def test_gcp_adapter_partial_failure_without_real_network():
    class FakeSession:
        def post(self, url, **_kwargs):
            if "monitoring.googleapis.com" in url:
                return SimpleNamespace(ok=False, status_code=403)
            return SimpleNamespace(ok=True, status_code=200)

    result = export_sample(
        "sample-project", "worker", sample("a", host_cpu_percent=2), [], session=FakeSession()
    )
    assert result == {"metrics": "HTTP_403", "logs": "SUCCESS"}
