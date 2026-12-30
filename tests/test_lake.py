from datetime import date
from subprocess import CompletedProcess

import pyarrow.parquet as pq
import pytest

from mec360 import cloud
from mec360.lake import bronze, gold
from mec360.reconcile import QualityError, reconcile
from mec360.synthetic import generate

DAY = date(2026, 12, 28)


def test_immutable_bronze_and_gold(tmp_path):
    snapshot = generate(DAY, 100, 1)
    raw = bronze(tmp_path, DAY, 1, snapshot)
    assert bronze(tmp_path, DAY, 1, snapshot) == raw
    findings = reconcile(snapshot)
    output = gold(tmp_path, DAY, 1, snapshot, findings)
    assert gold(tmp_path, DAY, 1, snapshot, findings) == output
    rows = pq.read_table(output).to_pylist()
    assert len({r["order_id"] for r in rows}) == 100
    assert sum(r["expected_paise"] or 0 for r in rows) == sum(
        o.expected_paise for o in snapshot.obligations
    )
    with pytest.raises(QualityError, match="immutable artifact"):
        bronze(tmp_path, DAY, 1, generate(DAY, 100, 2))


@pytest.mark.parametrize("status,output", [(0, "True\n"), (1, ""), (0, "unknown")])
def test_cloud_billing_guard_fails_closed(monkeypatch, status, output):
    monkeypatch.setattr(cloud, "PROJECT", "mec360-test-project")
    monkeypatch.setattr(
        cloud.subprocess, "run", lambda *a, **kw: CompletedProcess([], status, output, "")
    )
    with pytest.raises(RuntimeError, match="No BigQuery writes"):
        cloud.ensure_billing_disabled()


def test_cloud_billing_guard_accepts_explicit_false(monkeypatch):
    monkeypatch.setattr(cloud, "PROJECT", "mec360-test-project")
    monkeypatch.setattr(
        cloud.subprocess, "run", lambda *a, **kw: CompletedProcess([], 0, "False\n", "")
    )
    cloud.ensure_billing_disabled()


def test_cloud_billing_guard_requires_explicit_project(monkeypatch):
    monkeypatch.setattr(cloud, "PROJECT", cloud.WarehouseSettings.EXAMPLE_PROJECT)

    def unexpected(*args, **kwargs):
        pytest.fail("Missing project must fail before running gcloud")

    monkeypatch.setattr(cloud.subprocess, "run", unexpected)
    with pytest.raises(RuntimeError, match="MEC360_GCP_PROJECT"):
        cloud.ensure_billing_disabled()
