"""Telemetry adapter for named deterministic validation checks."""

import sqlite3

from mec360.models import Finding, Snapshot
from mec360.observability import Evidence
from mec360.reconcile import QualityError, reconcile


def validate(snapshot: Snapshot, evidence: Evidence) -> list[Finding]:
    try:
        findings = reconcile(snapshot)
    except QualityError as exc:
        try:
            evidence.emit(
                "quality",
                "validation_check",
                "FAILED",
                details={"check_id": exc.check_id},
                error_type=type(exc).__name__,
            )
        except (OSError, sqlite3.Error) as evidence_error:
            exc.add_note(f"Unable to persist quality check: {type(evidence_error).__name__}")
        raise
    checks = {
        "SOURCE_IDENTITY": {
            "orders": len(snapshot.orders),
            "invoices": len(snapshot.invoices),
            "ledger": len(snapshot.ledger),
            "obligations": len(snapshot.obligations),
        },
        "OBLIGATION_REFERENCE": {},
        "OBLIGATION_SIGN": {},
        "CONFIRMED_ORDER_OBLIGATION": {},
        "EXPECTED_CONTROL_TOTAL": {
            "source_paise": sum(o.expected_paise for o in snapshot.obligations),
            "output_paise": sum(f.expected_paise or 0 for f in findings),
        },
        "INVOICE_CONTROL_TOTAL": {
            "source_paise": sum(i.amount_paise for i in snapshot.invoices),
            "output_paise": sum(f.invoiced_paise or 0 for f in findings),
        },
        "LEDGER_CONTROL_TOTAL": {
            "source_paise": sum(p.amount_paise for p in snapshot.ledger),
            "output_paise": sum(f.posted_paise or 0 for f in findings),
        },
    }
    for check_id, metrics in checks.items():
        evidence.emit(
            "quality", "validation_check", "SUCCESS", details={"check_id": check_id, **metrics}
        )
    return findings
