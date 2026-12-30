from datetime import date, timedelta
from fractions import Fraction

import pytest

from mec360.anomalies import analyze, assess, median, metrics, persist
from mec360.case_source import VerifiedSnapshot
from mec360.models import Finding

DAY = date(2026, 12, 29)


def sample(day, exception_count=10, size=100, rule="1.0.0", revision=1):
    findings = tuple(
        Finding(
            obligation_id=f"ob-{i}",
            order_id=f"ord-{i}",
            expected_paise=-100 if i == 0 else 100,
            invoiced_paise=None if i < exception_count else 100,
            posted_paise=None if i < exception_count else 100,
            codes=("MISSING_INVOICE",) if i < exception_count else (),
            priority="HIGH" if i < exception_count else "NONE",
        )
        for i in range(size)
    )
    return VerifiedSnapshot(day, revision, f"{day}-{revision}", findings, rule)


def historical(count=7):
    return [sample(DAY - timedelta(days=i)) for i in range(1, count + 1)]


def test_sparse_history_not_anomaly_or_healthy():
    report = assess(sample(DAY, 50), historical(2))
    assert report["summary"] == {"INSUFFICIENT_HISTORY": 10}
    assert report["metrics"]["exception_rate_bps"]["value"] == 5000


def test_flat_baseline_detects_large_spike_but_not_small_change():
    spike = assess(sample(DAY, 30), historical())
    exception = spike["metrics"]["exception_rate_bps"]
    assert exception["status"] == "ANOMALY"
    assert exception["baseline_median"] == 1000
    assert exception["median_absolute_deviation"] == 0
    assert spike["metrics"]["posting_comparable_rate_bps"]["status"] == "ANOMALY"
    near = assess(sample(DAY, 11), historical())
    assert near["metrics"]["exception_rate_bps"]["status"] == "WITHIN_POLICY"
    improved = assess(sample(DAY, 1), historical())
    assert improved["metrics"]["exception_rate_bps"]["status"] == "WITHIN_POLICY"


def test_mad_resists_single_historical_outlier():
    history = historical()
    history[0] = sample(history[0].day, 90)
    result = assess(sample(DAY, 30), history)["metrics"]["exception_rate_bps"]
    assert result["baseline_median"] == 1000 and result["status"] == "ANOMALY"


def test_missing_is_not_zero_and_amounts_remain_exact_paise():
    negative = Finding(
        obligation_id="refund",
        order_id="o",
        expected_paise=-1000,
        invoiced_paise=-900,
        posted_paise=-1100,
        codes=("POSTING_AMOUNT_MISMATCH",),
        priority="HIGH",
    )
    missing = Finding(
        obligation_id="missing",
        order_id="o",
        expected_paise=5000,
        invoiced_paise=None,
        posted_paise=None,
        codes=("MISSING_INVOICE",),
        priority="HIGH",
    )
    data = metrics(VerifiedSnapshot(DAY, 1, "p", (negative, missing), "1.0.0"))
    assert data["absolute_posting_gap_paise"] == 100
    assert data["absolute_invoice_gap_paise"] == 100
    assert data["refund_rate_bps"] == 5000
    assert data["posting_comparable_rate_bps"] == 5000
    assert (
        metrics(VerifiedSnapshot(DAY, 1, "p", (missing,), "1.0.0"))["absolute_posting_gap_paise"]
        is None
    )
    huge = 10**18 + 1
    assert median([huge, huge + 1]) == Fraction(2 * huge + 1, 2)


@pytest.mark.parametrize(
    "history",
    [
        [sample(DAY)],
        [sample(DAY + timedelta(days=1))],
        [sample(DAY - timedelta(days=1)), sample(DAY - timedelta(days=1), revision=2)],
        [sample(DAY - timedelta(days=1), rule="2.0.0")],
    ],
)
def test_reject_future_duplicate_or_incompatible_history(history):
    with pytest.raises(ValueError):
        assess(sample(DAY), history)


def test_analyze_excludes_invalid_and_missing_history_and_is_stable(tmp_path, monkeypatch):
    from mec360.operations import save_publications

    db = tmp_path / "source.db"
    days = [DAY - timedelta(days=i) for i in range(1, 9)]
    save_publications(db, [{"table_suffix": str(d), "business_date": str(d)} for d in [DAY, *days]])
    before = db.read_bytes()

    def read(_db, _lake, day):
        if day == days[0]:
            raise ValueError("invalid lineage")
        if day == days[1]:
            return sample(day, rule="2.0.0")
        return sample(day, 30 if day == DAY else 10)

    monkeypatch.setattr("mec360.anomalies.read_verified", read)
    report = analyze(db, tmp_path, DAY, 14)
    assert len(report["history"]) == 6
    assert len(report["excluded_dates"]) == 2
    assert len(report["missing_publication_dates"]) == 6
    assert report["summary"] == {"INSUFFICIENT_HISTORY": 10}
    assert report == analyze(db, tmp_path, DAY, 14)
    assert db.read_bytes() == before
    store = tmp_path / "anomaly.db"
    assert persist(store, report)
    assert not persist(store, report)
    with pytest.raises(ValueError, match="identity reused"):
        persist(store, {**report, "summary": {}})
