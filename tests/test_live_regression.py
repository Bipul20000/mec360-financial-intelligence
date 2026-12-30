"""Safety checks for the live fault/recovery driver."""

import runpy
from datetime import date
from pathlib import Path

import pytest

driver = runpy.run_path(str(Path(__file__).parents[1] / "scripts" / "live_regression.py"))


def test_only_next_historical_unpublished_date_allowed():
    baseline = [{"business_date": "2026-12-28"}]
    validate = driver["validate_baseline"]
    validate("2026-12-29", baseline, date(2026, 12, 30))
    for day in ("2026-12-28", "2026-12-30", "2027-01-01"):
        with pytest.raises(RuntimeError):
            validate(day, baseline, date(2026, 12, 30))
    with pytest.raises(RuntimeError):
        validate("2026-12-29", [], date(2026, 12, 30))


def test_failure_retains_markers_and_recovery_requires_exact_execution():
    original = {"table_suffix": "20261228_r2", "business_date": "2026-12-28", "revision": 2}
    baseline = [original]
    check = driver["check_publications"]
    day = "2026-12-29"
    new = {
        "table_suffix": "20261229_r1",
        "business_date": day,
        "revision": 1,
        "execution_id": driver["execution_id"](day, True),
    }
    check(day, baseline, baseline, False)
    check(day, baseline, [original, new], True)
    with pytest.raises(RuntimeError):
        check(day, baseline, [original, new], False)
    with pytest.raises(RuntimeError):
        check(day, baseline, [new], True)
    with pytest.raises(RuntimeError):
        check(day, baseline, [original, {**new, "execution_id": "other"}], True)
