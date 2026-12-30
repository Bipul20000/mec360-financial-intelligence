from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

import httpx
import pytest

from mec360.operations import reserve_export, save_observation, transaction
from mec360.recovery_actions import batch_snapshot, probe, replay_batch
from mec360.remediation import approve, execute, history, plan_action

DAY = date(2026, 12, 29)
NOW = datetime(2026, 12, 30, 5, tzinfo=UTC)


def pending(tmp_path):
    path = tmp_path / "evidence.db"
    save_observation(path, {"observation_id": "sample", "pipeline_status": "FAILED"})
    batch, rows = reserve_export(path)
    return path, batch, rows


def test_probe_bounded_retry_and_verification():
    requests = []
    waits = []

    def handler(request):
        requests.append(request.url)
        return (
            httpx.Response(503) if len(requests) < 3 else httpx.Response(200, json={"status": "ok"})
        )

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        result = probe("CHECK_METABASE", client=client, pause=waits.append)
    assert result["verified"] and result["attempts"] == ["HTTP_503", "HTTP_503", "HEALTHY"]
    assert waits == [1, 2]
    assert all(str(url) == "http://127.0.0.1:3001/api/health" for url in requests)


def test_auth_denial_not_retried_and_unknown_action_rejected():
    with httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(401))) as client:
        result = probe(
            "CHECK_AIRFLOW", client=client, pause=lambda _: pytest.fail("unexpected retry")
        )
    assert result["attempts"] == ["AUTH_REQUIRED"] and not result["verified"]
    with pytest.raises(ValueError):
        probe("RUN_SHELL")


def test_exact_outbox_replay_and_ack_idempotent(tmp_path):
    path, batch, rows = pending(tmp_path)
    writes = []

    def loader(client, table, values, schema):
        writes.append((table, values))
        assert values == rows
        assert table.endswith("monitor_shard_" + batch)

    result = replay_batch(path, batch, connector=lambda: SimpleNamespace(), loader=loader)
    assert result["verified"] and batch_snapshot(path, batch)[1]
    with transaction(path) as db:
        assert db.execute("SELECT count(*) FROM exported_records").fetchone()[0] == len(rows)
    second = replay_batch(path, batch, connector=lambda: pytest.fail("already acknowledged"))
    assert second["scope"] == "LOCAL_ACK_ALREADY_PRESENT" and len(writes) == 1


def test_failed_remote_verification_never_acknowledges_batch(tmp_path):
    path, batch, _ = pending(tmp_path)

    def fail(*_):
        raise ValueError("remote mismatch")

    with pytest.raises(ValueError):
        replay_batch(path, batch, connector=lambda: SimpleNamespace(), loader=fail)
    assert not batch_snapshot(path, batch)[1]
    with transaction(path) as db:
        assert db.execute("SELECT count(*) FROM exported_records").fetchone()[0] == 0
        db.execute("UPDATE export_batches SET payload='[]' WHERE batch_id=?", (batch,))
    with pytest.raises(ValueError, match="digest"):
        batch_snapshot(path, batch)


def test_approval_gates_expiry_and_single_execution(tmp_path):
    evidence, batch, _ = pending(tmp_path)
    store = tmp_path / "recovery.db"
    plan = plan_action(
        store, evidence, DAY, "REPLAY_MONITOR_BATCH", "engineer", NOW, batch_id=batch
    )
    key = plan["plan_id"]
    calls = []

    def run(p):
        calls.append(p["batch_id"])
        return {"verified": True, "scope": "test"}

    with pytest.raises(ValueError, match="approval"):
        execute(store, key, "engineer", NOW, runner=run)
    with pytest.raises(ValueError, match="own"):
        approve(store, key, "ENGINEER", NOW)
    approve(store, key, "reviewer", NOW)
    with pytest.raises(ValueError, match="expired"):
        execute(store, key, "engineer", NOW + timedelta(minutes=30), runner=run)
    with pytest.raises(ValueError, match="requesting"):
        execute(store, key, "reviewer", NOW, runner=run)
    assert (
        execute(store, key, "engineer", NOW, runner=run, clock=lambda: NOW)["status"] == "SUCCEEDED"
    )
    assert execute(store, key, "engineer", NOW, runner=run)["status"] == "SUCCEEDED"
    assert calls == [batch]
    assert [e["event"] for e in history(store, key)] == [
        "PLANNED",
        "APPROVED",
        "RUNNING",
        "SUCCEEDED",
    ]


def test_failure_and_interruption_are_not_silently_retried(tmp_path):
    store = tmp_path / "recovery.db"
    evidence = tmp_path / "evidence.db"
    plan = plan_action(store, evidence, DAY, "CHECK_AIRFLOW", "engineer", NOW)
    assert (
        plan_action(store, evidence, DAY, "CHECK_AIRFLOW", "engineer", NOW + timedelta(hours=1))
        == plan
    )

    def fail(_):
        raise RuntimeError("secret detail not persisted")

    result = execute(store, plan["plan_id"], "engineer", NOW, runner=fail, clock=lambda: NOW)
    assert result["status"] == "FAILED" and result["result"] == {
        "verified": False,
        "error_type": "RuntimeError",
    }
    second = plan_action(store, evidence, DAY, "CHECK_AIRFLOW", "engineer", NOW, request_id="retry")

    def crash(_):
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        execute(store, second["plan_id"], "engineer", NOW, runner=crash)
    with pytest.raises(ValueError, match="crash review"):
        execute(
            store, second["plan_id"], "engineer", NOW, runner=lambda _: pytest.fail("not allowed")
        )
    assert history(store, second["plan_id"])[-1]["event"] == "RUNNING"
