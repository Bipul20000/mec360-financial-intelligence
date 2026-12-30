"""Offline statistical anomaly detection over verified daily financial snapshots."""

import argparse
import json
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import date, timedelta
from fractions import Fraction
from pathlib import Path

from mec360.anomaly_policy import MAD_MULTIPLIER, MIN_HISTORY, POLICIES, POLICY_VERSION
from mec360.case_source import VerifiedSnapshot, read_verified
from mec360.operations import digest, encode


def _bps(count: int, total: int) -> int | None:
    # Explicit nearest-basis-point rounding; no floating-point monetary arithmetic.
    return (count * 20_000 + total) // (2 * total) if total else None


def metrics(snapshot: VerifiedSnapshot) -> dict:
    findings = snapshot.findings
    total = len(findings)
    codes = Counter(code for finding in findings for code in finding.codes)
    expected = [f for f in findings if f.expected_paise is not None]
    comparable_posting = [f for f in expected if f.posted_paise is not None]
    comparable_invoice = [f for f in expected if f.invoiced_paise is not None]
    return {
        "obligations": total,
        "exception_rate_bps": _bps(sum(bool(f.codes) for f in findings), total),
        "high_priority_rate_bps": _bps(sum(f.priority == "HIGH" for f in findings), total),
        "missing_invoice_rate_bps": _bps(codes["MISSING_INVOICE"], total),
        "missing_posting_rate_bps": _bps(codes["MISSING_POSTING"], total),
        "refund_rate_bps": _bps(sum(f.expected_paise < 0 for f in expected), len(expected)),
        "posting_comparable_rate_bps": _bps(len(comparable_posting), total),
        "invoice_comparable_rate_bps": _bps(len(comparable_invoice), total),
        "absolute_posting_gap_paise": sum(
            abs(f.expected_paise - f.posted_paise) for f in comparable_posting
        )
        if comparable_posting
        else None,
        "absolute_invoice_gap_paise": sum(
            abs(f.expected_paise - f.invoiced_paise) for f in comparable_invoice
        )
        if comparable_invoice
        else None,
    }


def median(values: list[int | Fraction]) -> Fraction:
    ordered = sorted(values)
    index = len(ordered) // 2
    if len(ordered) % 2:
        return Fraction(ordered[index])
    return (Fraction(ordered[index - 1]) + Fraction(ordered[index])) / 2


def _exact(value: Fraction) -> int | dict:
    return (
        value.numerator
        if value.denominator == 1
        else {"numerator": value.numerator, "denominator": value.denominator}
    )


def assess(target: VerifiedSnapshot, history: list[VerifiedSnapshot]) -> dict:
    """Use prior comparable dates only; one latest verified revision per date."""
    if not target.rule_version:
        raise ValueError("target reconciliation policy version is required")
    dates = {item.day for item in history}
    if len(dates) != len(history) or any(item.day >= target.day for item in history):
        raise ValueError("history must contain unique dates strictly before target")
    if any(item.rule_version != target.rule_version for item in history):
        raise ValueError("historical reconciliation rule versions must match target")
    history = sorted(history, key=lambda item: item.day)
    current = metrics(target)
    past = [metrics(item) for item in history]
    assessments = {}
    for name, policy in POLICIES.items():
        observed = current[name]
        values = [row[name] for row in past if row[name] is not None]
        result = {
            "value": observed,
            "unit": policy.unit,
            "direction_policy": policy.direction,
            "baseline_samples": len(values),
            "status": "INSUFFICIENT_HISTORY",
        }
        if observed is None:
            result["status"] = "UNAVAILABLE"
        elif len(values) >= MIN_HISTORY:
            center = median(values)
            mad = median([abs(Fraction(value) - center) for value in values])
            # Minimum absolute AND relative movement avoids spurious alerts on flat/noisy data.
            threshold = max(Fraction(policy.minimum_change), abs(center) / 10, MAD_MULTIPLIER * mad)
            change = Fraction(observed) - center
            direction = "HIGH" if change > 0 else "LOW" if change < 0 else "UNCHANGED"
            outside = abs(change) > threshold and (
                policy.direction == "both" or direction.lower() == policy.direction
            )
            result.update(
                status="ANOMALY" if outside else "WITHIN_POLICY",
                baseline_median=_exact(center),
                median_absolute_deviation=_exact(mad),
                deviation=_exact(change),
                threshold=_exact(threshold),
                direction=direction,
            )
        assessments[name] = result
    statuses = Counter(item["status"] for item in assessments.values())
    return {
        "business_date": target.day.isoformat(),
        "revision": target.revision,
        "publication_id": target.publication_id,
        "reconciliation_rule_version": target.rule_version,
        "anomaly_policy_version": POLICY_VERSION,
        "currency": "INR",
        "history": [
            {
                "business_date": item.day.isoformat(),
                "revision": item.revision,
                "publication_id": item.publication_id,
            }
            for item in history
        ],
        "metrics": assessments,
        "summary": dict(statuses),
        "human_review_required": True,
        "note": "Statistical signals only; not a financial exception or proof of root cause.",
    }


def analyze(database: Path, lake: Path, day: date, lookback_days: int = 28) -> dict:
    if not MIN_HISTORY <= lookback_days <= 90:
        raise ValueError("lookback must be 7–90 days")
    target = read_verified(database, lake, day)
    start = day - timedelta(days=lookback_days)
    with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        dates = {
            date.fromisoformat(row[0])
            for row in db.execute(
                """SELECT DISTINCT json_extract(payload,'$.business_date') FROM publications
               WHERE json_extract(payload,'$.business_date') >= ?
               AND json_extract(payload,'$.business_date') < ?""",
                (start.isoformat(), day.isoformat()),
            )
        }
    history = []
    exclusions = []
    for candidate in sorted(dates):
        try:
            item = read_verified(database, lake, candidate)
        except (OSError, ValueError, sqlite3.Error) as exc:
            exclusions.append(
                {
                    "business_date": candidate.isoformat(),
                    "reason": "UNVERIFIABLE_LOCAL_EVIDENCE",
                    "error_type": type(exc).__name__,
                }
            )
            continue
        if item.rule_version != target.rule_version:
            exclusions.append(
                {"business_date": candidate.isoformat(), "reason": "DIFFERENT_RULE_VERSION"}
            )
            continue
        history.append(item)
    report = assess(target, history)
    report.update(
        lookback_days=lookback_days,
        minimum_history=MIN_HISTORY,
        missing_publication_dates=[
            (start + timedelta(days=offset)).isoformat()
            for offset in range(lookback_days)
            if start + timedelta(days=offset) not in dates
        ],
        excluded_dates=exclusions,
    )
    report["report_id"] = digest(report)
    return report


def persist(path: Path, report: dict) -> bool:
    """Separate immutable local reports; identical replay does not create extra rows."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path, timeout=15)) as db, db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS anomaly_reports "
            "(report_id TEXT PRIMARY KEY, payload TEXT NOT NULL)"
        )
        db.execute("BEGIN IMMEDIATE")
        encoded = encode(report)
        inserted = db.execute(
            "INSERT OR IGNORE INTO anomaly_reports VALUES (?,?)", (report["report_id"], encoded)
        )
        if not inserted.rowcount:
            prior = db.execute(
                "SELECT payload FROM anomaly_reports WHERE report_id=?", (report["report_id"],)
            ).fetchone()
            if prior[0] != encoded:
                raise ValueError("anomaly report identity reused with different content")
        return bool(inserted.rowcount)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--evidence-db", type=Path, default=Path("data/observability.db"))
    parser.add_argument("--lake", type=Path, default=Path("data/lake"))
    parser.add_argument("--lookback-days", type=int, default=28)
    parser.add_argument("--persist", action="store_true")
    parser.add_argument("--store", type=Path, default=Path("data/anomaly_reports.db"))
    args = parser.parse_args()
    if args.store.resolve() == args.evidence_db.resolve():
        parser.error("anomaly store must be separate from evidence database")
    try:
        report = analyze(args.evidence_db, args.lake, args.date, args.lookback_days)
        if args.persist:
            report = {**report, "persisted_new": persist(args.store, report)}
    except (OSError, ValueError, sqlite3.Error) as exc:
        parser.exit(1, f"Anomaly analysis rejected: {type(exc).__name__}: {exc}\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
