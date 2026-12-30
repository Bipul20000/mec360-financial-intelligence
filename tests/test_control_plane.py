import json
from datetime import UTC, date, datetime
from types import SimpleNamespace
from uuid import UUID, uuid4

import httpx
import pyarrow.parquet as pq
import pytest

from mec360 import cloud, monitoring_cloud, rca, watchdog
from mec360.lake import gold
from mec360.observability import Evidence
from mec360.operations import (
    documents,
    finish_export,
    reserve_export,
    save_observation,
    transaction,
)
from mec360.reconcile import QualityError, reconcile
from mec360.synthetic import generate

DAY = date(2026, 12, 28)
NOW = datetime(2026, 12, 29, 1, 30, tzinfo=UTC)
EXECUTION = UUID("00000000-0000-4000-8000-000000000007")


class FakeWarehouse:
    """BigQuery adapter test double: no network or credentials."""

    def __init__(self):
        self.tables = {}
        self.rows = {}
        self.loads = []
        self.fail_next_load = False
        self.load_configs = []

    def create_dataset(self, dataset, **kwargs):
        return dataset

    def get_dataset(self, dataset):
        return SimpleNamespace(location=cloud.LOCATION)

    def create_table(self, table, **kwargs):
        key = f"{table.project}.{table.dataset_id}.{table.table_id}"
        if key not in self.tables:
            self.tables[key] = SimpleNamespace(
                num_rows=0, table_id=table.table_id, view_query=table.view_query
            )
            self.rows[key] = []
        return self.tables[key]

    def get_table(self, key):
        from google.api_core.exceptions import NotFound

        if key not in self.tables:
            raise NotFound("missing table")
        return self.tables[key]

    def list_rows(self, table):
        return iter(self.rows[f"{cloud.PREFIX}.{table.table_id}"])

    def list_tables(self, dataset):
        return self.tables.values()

    def _load(self, rows, key):
        self.loads.append(key)
        if self.fail_next_load:
            self.fail_next_load = False
            raise RuntimeError("simulated network interruption")
        self.rows[key] = rows
        self.tables[key] = SimpleNamespace(
            num_rows=len(rows), table_id=key.split(".")[-1], view_query=None
        )
        return SimpleNamespace(result=lambda **kw: None, job_id="job-1", output_rows=len(rows))

    def load_table_from_file(self, source, key, **kwargs):
        return self._load(pq.read_table(source).to_pylist(), key)

    def load_table_from_json(self, rows, key, **kwargs):
        self.load_configs.append(kwargs["job_config"])
        return self._load(rows, key)


def test_verified_publication_commits_once_and_replay(tmp_path, monkeypatch):
    warehouse = FakeWarehouse()
    monkeypatch.setattr(cloud, "connect", lambda: warehouse)
    snapshot = generate(DAY, 50, 1)
    artifact = gold(tmp_path, DAY, 1, snapshot, reconcile(snapshot))
    evidence = Evidence(tmp_path / "ops.db", EXECUTION, DAY, 1, "publish")
    result = cloud.publish_bigquery(artifact, DAY, 1, evidence=evidence)
    assert result.endswith("snapshot_20261228_r1")
    assert cloud.publish_bigquery(artifact, DAY, 1, evidence=evidence) == result
    assert len(warehouse.loads) == 2  # snapshot and one marker
    snapshot_config = warehouse.load_configs[0]
    codes = next(f for f in snapshot_config.schema if f.name == "exception_codes")
    assert (codes.field_type, codes.mode) == ("STRING", "REPEATED")
    assert snapshot_config.write_disposition == "WRITE_EMPTY"
    assert snapshot_config.source_format == "NEWLINE_DELIMITED_JSON"
    marker = cloud.read_commits(warehouse)[0]
    assert marker["execution_id"] == str(EXECUTION)
    assert marker["row_count"] == pq.read_table(artifact).num_rows
    with transaction(evidence.database) as db:
        assert len(documents(db, "publications")) == 1
    assert (
        "publication_history" in warehouse.tables[f"{cloud.PREFIX}.verified_revisions"].view_query
    )


def test_corrupt_remote_row_never_commits(tmp_path, monkeypatch):
    warehouse = FakeWarehouse()
    monkeypatch.setattr(cloud, "connect", lambda: warehouse)
    snapshot = generate(DAY, 50, 1)
    path = gold(tmp_path, DAY, 1, snapshot, reconcile(snapshot))
    key = f"{cloud.PREFIX}.snapshot_20261228_r1"
    rows = pq.read_table(path).to_pylist()
    rows[0]["expected_paise"] = 123
    warehouse._load(rows, key)
    with pytest.raises(QualityError, match="remote rows differ"):
        cloud.publish_bigquery(path, DAY, 1)
    assert not any("publication_commit_20261228" in name for name in warehouse.tables)


def test_export_outbox_reserves_exact_batch_until_ack(tmp_path):
    path = tmp_path / "ops.db"
    save_observation(path, {"observation_id": "first", "status": "FAILED"})
    reserved = reserve_export(path)
    assert reserved
    save_observation(path, {"observation_id": "second", "status": "SUCCESS"})
    assert reserve_export(path) == reserved
    finish_export(path, reserved[0])
    second = reserve_export(path)
    assert second and second[0] != reserved[0]
    finish_export(path, second[0])
    assert reserve_export(path) is None


def test_interrupted_cloud_export_replays_without_duplicate(tmp_path):
    path = tmp_path / "ops.db"
    save_observation(path, {"observation_id": "a"})
    fake = FakeWarehouse()
    fake.fail_next_load = True
    with pytest.raises(RuntimeError, match="network interruption"):
        monitoring_cloud.export(path, client=fake)
    pending = reserve_export(path)
    assert pending
    assert monitoring_cloud.export(path, client=fake) == 1
    assert monitoring_cloud.export(path, client=fake) == 0
    assert fake.loads[0] == fake.loads[1]
    assert fake.rows[f"{cloud.PREFIX}.monitor_shard_{pending[0]}"] == pending[1]


def _airflow(state="failed", *, runs=True, healthy=True):
    def handler(request):
        if request.url.path.endswith("/monitor/health"):
            health = "healthy" if healthy else "unhealthy"
            return httpx.Response(
                200, json={"scheduler": {"status": health}, "metadatabase": {"status": "healthy"}}
            )
        if request.url.path.endswith("/taskInstances"):
            return httpx.Response(
                200,
                json={
                    "task_instances": [
                        {"task_id": "spark_silver", "state": "failed", "try_number": 3}
                    ]
                },
            )
        entries = (
            [
                {
                    "dag_run_id": "scheduled__2026-12-28",
                    "state": state,
                    "conf": {"business_date": str(DAY)},
                    "start_date": NOW.isoformat(),
                }
            ]
            if runs
            else []
        )
        return httpx.Response(200, json={"dag_runs": entries, "total_entries": len(entries)})

    return httpx.Client(base_url="http://test", transport=httpx.MockTransport(handler))


def _observation(state="failed"):
    with _airflow(state) as client:
        source = watchdog.airflow_observation(client, DAY)
    day, slot = watchdog.expected_slot(NOW)
    return watchdog.classify(
        NOW,
        day,
        slot,
        60,
        source,
        [{"business_date": "2026-12-27", "revision": 1}],
        publication_observed=True,
    )


def test_watchdog_failure_separate_from_financial_freshness():
    row = _observation()
    assert row["pipeline_status"] == "FAILED"
    assert row["freshness"] == "STALE"
    assert row["published_business_date"] == "2026-12-27"
    assert row["runs"][0]["tasks"][0]["task_id"] == "spark_silver"


def test_missed_run_vs_unreachable_vs_pending():
    day, slot = watchdog.expected_slot(NOW)
    with _airflow(runs=False) as client:
        state = watchdog.airflow_observation(client, day)
    assert (
        watchdog.classify(NOW, day, slot, 60, state, [], publication_observed=True)[
            "pipeline_status"
        ]
        == "MISSED"
    )
    assert (
        watchdog.classify(slot, day, slot, 60, state, [], publication_observed=True)[
            "pipeline_status"
        ]
        == "PENDING"
    )

    def fail(request):
        raise httpx.ConnectError("offline", request=request)

    with httpx.Client(base_url="http://test", transport=httpx.MockTransport(fail)) as client:
        source = watchdog.airflow_observation(client, day)
    status = watchdog.classify(NOW, day, slot, 60, source, [], publication_observed=False)
    assert status["pipeline_status"] == "AIRFLOW_UNAVAILABLE"
    assert status["freshness"] == "UNKNOWN"


def test_rca_grounding_and_dedup(tmp_path):
    path = tmp_path / "ops.db"
    observation = _observation()
    calls = []

    def provider(evidence, kind):
        calls.append(kind)
        return "test-model", rca.Assessment(
            summary="Silver task failed",
            confidence="HIGH",
            findings=[
                rca.Finding(
                    statement="Airflow indicates failure", evidence_ids=[evidence[0]["evidence_id"]]
                )
            ],
            unknowns=["Underlying Spark exception unknown"],
            recommendations=["Inspect Spark logs"],
            cause_status="OBSERVED",
            remediation=[
                rca.Remediation(
                    target="spark_silver",
                    location="UNKNOWN",
                    suggested_owner="DATA_ENGINEERING",
                    action="Inspect failed task logs",
                    validation="Re-run and verify task success",
                    evidence_ids=[evidence[0]["evidence_id"]],
                )
            ],
        )

    assert rca.investigate(path, observation, enabled=True, provider=provider) == 1
    repeated = {**observation, "observation_id": str(uuid4())}
    assert rca.investigate(path, repeated, enabled=True, provider=provider) == 0
    assert calls == ["TECHNICAL_FAILURE"]
    with transaction(path) as db:
        report = documents(db, "rca_reports")[0]
    assert report["status"] == "COMPLETE"
    assert report["evidence_bundle"][0]["evidence_id"] in report["evidence_ids"]
    assert observation["pipeline_status"] == "FAILED"


def test_reject_hallucinated_citations(tmp_path):
    path = tmp_path / "ops.db"
    row = _observation()

    def bad_provider(evidence, kind):
        return "test", rca.Assessment(
            summary="Unsupported",
            confidence="HIGH",
            findings=[rca.Finding(statement="Guess", evidence_ids=["nonexistent"])],
            recommendations=[],
            cause_status="UNKNOWN",
            remediation=[
                rca.Remediation(
                    target="UNKNOWN",
                    location="UNKNOWN",
                    suggested_owner="UNKNOWN",
                    action="Investigate",
                    validation="Collect evidence",
                    evidence_ids=["nonexistent"],
                )
            ],
            unknowns=[],
        )

    assert rca.investigate(path, row, enabled=True, provider=bad_provider) == 1
    with transaction(path) as db:
        assert documents(db, "rca_reports")[0]["status"] == "FAILED"
    assert row["pipeline_status"] == "FAILED"


def test_gemini_api_is_explicit_and_structured(monkeypatch):
    monkeypatch.setenv("GEMINI_API_KEY", "synthetic-test-key")
    monkeypatch.setenv("MEC360_GEMINI_MODEL", "test-model")
    evidence = [{"evidence_id": "ev1", "data": {"status": "FAILED"}}]
    assessment = rca.Assessment(
        summary="Task failed",
        confidence="MEDIUM",
        findings=[rca.Finding(statement="Observed failure", evidence_ids=["ev1"])],
        unknowns=["Cause"],
        recommendations=["Inspect task logs"],
        cause_status="UNKNOWN",
        remediation=[
            rca.Remediation(
                target="UNKNOWN",
                location="UNKNOWN",
                suggested_owner="PLATFORM",
                action="Inspect failed task logs",
                validation="Verify task completion",
                evidence_ids=["ev1"],
            )
        ],
    )

    def handler(request):
        assert request.headers["x-goog-api-key"] == "synthetic-test-key"
        assert "synthetic-test-key" not in str(request.url)
        assert (
            json.loads(request.content)["generationConfig"]["responseMimeType"]
            == "application/json"
        )
        return httpx.Response(
            200,
            json={
                "candidates": [
                    {
                        "finishReason": "STOP",
                        "content": {"parts": [{"text": assessment.model_dump_json()}]},
                    }
                ]
            },
        )

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        model, result = rca.gemini_assessment(evidence, "TECHNICAL_FAILURE", client=client)
    assert model == "test-model" and result == assessment


def test_watchdog_ticks_independently_when_cloud_off(tmp_path):
    with _airflow() as client:
        row = watchdog.tick(tmp_path / "ops.db", client, NOW)
    assert row["pipeline_status"] == "FAILED"
    assert row["freshness"] == "UNKNOWN"
    with transaction(tmp_path / "ops.db") as db:
        assert len(documents(db, "monitoring_observations")) == 1
        assert documents(db, "rca_reports")[0]["status"] == "PENDING"


def test_monitor_unavailable_does_not_prevent_local_incident(tmp_path, monkeypatch):
    def unavailable():
        raise RuntimeError("billing could not be verified")

    monkeypatch.setattr(cloud, "connect", unavailable)
    with _airflow() as client:
        row = watchdog.tick(tmp_path / "ops.db", client, NOW, cloud_enabled=True)
    assert row["warehouse_error"] == "RuntimeError"
    assert row["freshness"] == "UNKNOWN"
    with transaction(tmp_path / "ops.db") as db:
        assert documents(db, "rca_reports")[0]["status"] == "PENDING"


def test_first_run_failure_unavailable_not_zero():
    with _airflow() as client:
        source = watchdog.airflow_observation(client, DAY)
    day, slot = watchdog.expected_slot(NOW)
    row = watchdog.classify(NOW, day, slot, 60, source, [], publication_observed=True)
    assert row["freshness"] == "UNAVAILABLE"
    assert row["published_business_date"] is None


def test_recovered_incident_retains_history(tmp_path):
    path = tmp_path / "ops.db"
    failed = _observation()
    rca.investigate(path, failed, enabled=False)
    successful = {
        **failed,
        "observation_id": str(uuid4()),
        "pipeline_status": "SUCCESS",
        "freshness": "CURRENT",
        "published_business_date": str(DAY),
    }
    rca.investigate(path, successful, enabled=False)
    with transaction(path) as db:
        reports = documents(db, "rca_reports")
    assert {r["status"] for r in reports} == {"PENDING", "SUPERSEDED"}
    rca.investigate(path, successful, enabled=False)
    with transaction(path) as db:
        assert len(documents(db, "rca_reports")) == 2


def test_named_quality_checks(tmp_path):
    from mec360.quality import validate

    snapshot = generate(DAY, 100, 1)
    evidence = Evidence(tmp_path / "ops.db", EXECUTION, DAY, 1, "gold")
    assert validate(snapshot, evidence) == reconcile(snapshot)
    invalid = snapshot.model_copy(update={"orders": (*snapshot.orders, snapshot.orders[0])})
    with pytest.raises(QualityError, match="duplicate"):
        validate(invalid, evidence)
    with transaction(evidence.database) as db:
        events = [dict(r) for r in db.execute("SELECT status,details_json FROM evidence")]
    assert len([e for e in events if e["status"] == "SUCCESS"]) == 7
    assert json.loads(events[-1]["details_json"])["check_id"] == "SOURCE_IDENTITY"
    assert events[-1]["status"] == "FAILED"


def test_monitor_view_uses_input_digest_not_aggregate_alias():
    fake = FakeWarehouse()
    monitoring_cloud.ensure_monitoring_views(fake)
    query = fake.tables[f"{cloud.PREFIX}.monitoring_records"].view_query
    assert "COUNT(DISTINCT shard.payload_digest) AS digest_count" in query
    assert "WHERE digest_count=1" in query
    assert "HAVING COUNT(DISTINCT payload_digest)" not in query


def test_repair_uncommitted_list_encoding_is_exact_and_preserves_history(tmp_path):
    warehouse = FakeWarehouse()
    snapshot = generate(DAY, 100, 1)
    artifact = gold(tmp_path, DAY, 1, snapshot, reconcile(snapshot))
    rows = pq.read_table(artifact).to_pylist()
    key = f"{cloud.PREFIX}.snapshot_20261228_r1"
    malformed = [
        {**row, "exception_codes": {"list": [{"element": c} for c in row["exception_codes"]]}}
        for row in rows
    ]
    assert any(r["exception_codes"]["list"] for r in malformed)
    warehouse._load(malformed, key)
    prior_key = f"{cloud.PREFIX}.snapshot_20261227_r1"
    warehouse._load([{"historical": True}], prior_key)
    cloud.repair_uncommitted_snapshot(warehouse, artifact, DAY, 1)
    assert cloud.canonical_rows(warehouse.rows[key]) == cloud.canonical_rows(rows)
    assert warehouse.load_configs[-1].write_disposition == "WRITE_TRUNCATE"
    assert warehouse.rows[prior_key] == [{"historical": True}]
    assert not any("publication_commit_20261228" in name for name in warehouse.tables)


def test_repair_refuses_committed_or_financially_different_snapshot(tmp_path):
    warehouse = FakeWarehouse()
    snapshot = generate(DAY, 50, 1)
    artifact = gold(tmp_path, DAY, 1, snapshot, reconcile(snapshot))
    rows = pq.read_table(artifact).to_pylist()
    key = f"{cloud.PREFIX}.snapshot_20261228_r1"
    malformed = [
        {**row, "exception_codes": {"list": [{"element": c} for c in row["exception_codes"]]}}
        for row in rows
    ]
    malformed[0]["expected_paise"] += 1
    warehouse._load(malformed, key)
    with pytest.raises(QualityError, match="differ beyond"):
        cloud.repair_uncommitted_snapshot(warehouse, artifact, DAY, 1)
    assert not warehouse.load_configs
    warehouse._load([], f"{cloud.PREFIX}.publication_commit_20261228_r1")
    with pytest.raises(QualityError, match="commit marker"):
        cloud.repair_uncommitted_snapshot(warehouse, artifact, DAY, 1)
    assert not warehouse.load_configs


def test_rca_pending_reason_is_explicit_when_budget_exhausted(tmp_path):
    path = tmp_path / "ops.db"
    row = _observation()

    def provider(*_args):
        pytest.fail("local budget exhausted: provider must not be called")

    assert rca.investigate(path, row, enabled=True, provider=provider, daily_limit=0) == 1
    with transaction(path) as db:
        reports = documents(db, "rca_reports")
    assert reports[0]["status"] == "PENDING"
    assert reports[0]["pending_reason"] == "Local daily attempt limit reached"
