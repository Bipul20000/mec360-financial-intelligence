"""Illustrative internal case workflow policy, separate from reconciliation."""

from mec360.models import Finding

POLICY_VERSION = "1.0.0"
SLA_HOURS = {"HIGH": 24, "MEDIUM": 48}
ROUTING = {
    "MISSING_INVOICE": "BILLING_OPERATIONS",
    "DUPLICATE_INVOICE": "BILLING_OPERATIONS",
    "MISSING_IRN": "BILLING_OPERATIONS",
    "INVOICE_AMOUNT_MISMATCH": "BILLING_OPERATIONS",
    "MISSING_POSTING": "FINANCE_ACCOUNTING",
    "POSTING_AMOUNT_MISMATCH": "FINANCE_ACCOUNTING",
    "INVALID_POSTING_REFERENCE": "FINANCE_ACCOUNTING",
    "ORPHAN_OBLIGATION": "SOURCE_OPERATIONS",
    "INVOICE_LEDGER_MISMATCH": "FINANCE_REVIEW",
    "INVOICE_POSTING_MISMATCH": "FINANCE_ACCOUNTING",
}
TEAMS = sorted(set(ROUTING.values()))


def owner(finding: Finding) -> str:
    teams = {ROUTING.get(code, "FINANCE_REVIEW") for code in finding.codes}
    return next(iter(teams)) if len(teams) == 1 else "FINANCE_REVIEW"
