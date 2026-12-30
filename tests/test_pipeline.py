import sqlite3
from contextlib import closing
from datetime import date

import httpx
import pytest
from fastapi.testclient import TestClient

from mec360.api import app
from mec360.ingest import SourceError, extract
from mec360.models import Invoice, Obligation, Order, Posting, Snapshot
from mec360.reconcile import QualityError, reconcile
from mec360.synthetic import generate
from mec360.warehouse import publish

DAY = date(2026, 12, 28)


def test_realistic_snapshot_and_revision():
    with TestClient(app) as client:
        first = extract(client, DAY, 1000, 1)
        second = extract(client, DAY, 1000, 2)
    results = reconcile(first)
    fixed = reconcile(second)
    assert len(first.orders) == 1000
    assert len(first.obligations) > 1000
    assert any(o.kind == "REFUND" for o in first.obligations)
    assert any(o.status == "CANCELLED" for o in first.orders)
    assert any(not f.codes for f in results)
    assert any("DUPLICATE_INVOICE" in f.codes for f in results)
    assert any("MISSING_IRN" in f.codes for f in results)
    assert any("MISSING_POSTING" in f.codes for f in results)
    assert any("INVOICE_AMOUNT_MISMATCH" in f.codes for f in results)
    assert sum("MISSING_INVOICE" in f.codes for f in results) > 0
    assert not any("MISSING_INVOICE" in f.codes for f in fixed)


def test_replay_and_late_arrival(tmp_path):
    path = tmp_path / "mec.db"
    a = generate(DAY, 100, 1)
    b = generate(DAY, 100, 2)
    run1 = publish(path, DAY, 1, a, reconcile(a))
    assert publish(path, DAY, 1, a, reconcile(a)) == run1
    run2 = publish(path, DAY, 2, b, reconcile(b))
    assert run1 != run2
    publish(path, DAY, 1, a, reconcile(a))
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 2
        assert db.execute("SELECT run_id FROM latest").fetchone()[0] == run2
        assert db.execute("SELECT COUNT(*) FROM current_orders").fetchone()[0] == 100
        assert db.execute("SELECT COUNT(*) FROM current_findings").fetchone()[0] == len(
            reconcile(b)
        )


def test_duplicate_source_identity_is_technical_failure():
    original = generate(DAY, 5, 1)
    corrupted = original.model_copy(update={"orders": original.orders + (original.orders[0],)})
    with pytest.raises(QualityError, match="duplicate source identity"):
        reconcile(corrupted)


def test_split_and_credit_and_multiple_accounting_components():
    order = Order(order_id="A", status="CONFIRMED")
    obligations = tuple(
        Obligation(
            obligation_id=key,
            order_id="A",
            kind="REFUND" if amount < 0 else "SALE",
            expected_paise=amount,
            irn_required=False,
        )
        for key, amount in [("shipment-1", 100), ("shipment-2", 200), ("refund-1", -100)]
    )
    invoices = tuple(
        Invoice(
            invoice_id=f"inv-{o.obligation_id}",
            obligation_id=o.obligation_id,
            amount_paise=o.expected_paise,
        )
        for o in obligations
    )
    ledger = tuple(
        Posting(
            posting_id=f"p-{i.invoice_id}",
            invoice_id=i.invoice_id,
            obligation_id=i.obligation_id,
            amount_paise=i.amount_paise,
        )
        for i in invoices
    )
    ledger = ledger[1:] + (
        Posting(
            posting_id="p1a",
            invoice_id="inv-shipment-1",
            obligation_id="shipment-1",
            amount_paise=60,
        ),
        Posting(
            posting_id="p1b",
            invoice_id="inv-shipment-1",
            obligation_id="shipment-1",
            amount_paise=40,
        ),
    )
    assert all(
        not f.codes
        for f in reconcile(
            Snapshot(orders=(order,), obligations=obligations, invoices=invoices, ledger=ledger)
        )
    )


def test_orphan_posting_is_visible():
    snapshot = Snapshot(
        orders=(),
        obligations=(),
        invoices=(),
        ledger=(
            Posting(posting_id="P", obligation_id="unknown", invoice_id="I", amount_paise=100),
        ),
    )
    finding = reconcile(snapshot)[0]
    assert set(finding.codes) == {"ORPHAN_OBLIGATION", "INVALID_POSTING_REFERENCE"}
    assert finding.priority == "HIGH"


def test_incomplete_page_is_rejected():
    def handler(request):
        if request.url.path == "/health":
            return httpx.Response(200, json={"status": "ok"})
        return httpx.Response(
            200,
            json={
                "snapshot_id": f"v1:{DAY}:10:1",
                "total": 10,
                "offset": 0,
                "next_offset": None,
                "items": [],
            },
        )

    with (
        httpx.Client(transport=httpx.MockTransport(handler), base_url="http://test") as client,
        pytest.raises(SourceError, match="incomplete snapshot"),
    ):
        extract(client, DAY, 10, 1)


def test_changed_snapshot_does_not_replace_previous(tmp_path):
    path = tmp_path / "mec.db"
    snapshot = generate(DAY, 5, 1)
    original = publish(path, DAY, 1, snapshot, reconcile(snapshot))
    changed = snapshot.model_copy(update={"invoices": snapshot.invoices[1:]})
    with pytest.raises(QualityError, match="immutable source snapshot"):
        publish(path, DAY, 1, changed, reconcile(changed))
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT run_id FROM latest").fetchone()[0] == original
        assert db.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 1
