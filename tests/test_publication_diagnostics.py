import runpy
from datetime import date
from pathlib import Path

compare = runpy.run_path(str(Path(__file__).parents[1] / "scripts" / "diagnose_publication.py"))[
    "compare"
]


def test_compare_reports_exact_mismatch_without_mutating_rows():
    base = {
        "order_id": "ORD-1",
        "obligation_id": "OB-1",
        "business_date": date(2026, 12, 29),
        "expected_paise": 100,
        "exception_codes": ["A", "B"],
    }
    remote = {**base, "expected_paise": 200}
    result = compare([base], [remote])
    assert not result["exact_match"]
    assert result["unmatched_gold_rows"] == 1
    assert result["differing_fields"] == {"expected_paise": 1}
    assert result["sample_differences"][0]["differences"]["expected_paise"] == {
        "gold": 100,
        "bigquery": 200,
    }
    assert base["expected_paise"] == 100


def test_compare_preserves_duplicate_detection_and_row_order_independence():
    a = {"order_id": "a", "obligation_id": None}
    b = {"order_id": "b", "obligation_id": "b-1"}
    assert compare([a, b], [b, a])["exact_match"]
    result = compare([a, b], [a, a])
    assert result["unmatched_gold_rows"] == result["unmatched_bigquery_rows"] == 1
    assert result["gold_only_keys"] == result["bigquery_only_keys"] == 1
