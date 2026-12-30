from collections import defaultdict

from mec360.models import Finding, Snapshot

RULE_VERSION = "1.0.0"
MEDIUM_CODES = frozenset({"MISSING_IRN", "MISSING_POSTING"})


class QualityError(ValueError):
    """Invalid source or reconciliation output; publication must not proceed."""

    def __init__(self, message: str, *, check_id: str = "UNSPECIFIED") -> None:
        super().__init__(message)
        self.check_id = check_id


def unique_index(records, attribute):
    index = {}
    for record in records:
        key = getattr(record, attribute)
        if key in index:
            raise QualityError(
                f"duplicate source identity: {attribute}={key}", check_id="SOURCE_IDENTITY"
            )
        index[key] = record
    return index


def reconcile(snapshot: Snapshot) -> list[Finding]:
    orders = unique_index(snapshot.orders, "order_id")
    obligations = unique_index(snapshot.obligations, "obligation_id")
    invoice_index = unique_index(snapshot.invoices, "invoice_id")
    unique_index(snapshot.ledger, "posting_id")
    invoice_groups, posting_groups = defaultdict(list), defaultdict(list)
    expected_orders = set()
    for obligation in obligations.values():
        if obligation.order_id not in orders:
            raise QualityError(
                "obligation references an unknown order", check_id="OBLIGATION_REFERENCE"
            )
        if (obligation.kind == "SALE" and obligation.expected_paise <= 0) or (
            obligation.kind == "REFUND" and obligation.expected_paise >= 0
        ):
            raise QualityError("invalid signed obligation amount", check_id="OBLIGATION_SIGN")
        expected_orders.add(obligation.order_id)
    if any(o.status == "CONFIRMED" and o.order_id not in expected_orders for o in orders.values()):
        raise QualityError(
            "confirmed order has no financial obligation", check_id="CONFIRMED_ORDER_OBLIGATION"
        )
    for invoice in snapshot.invoices:
        invoice_groups[invoice.obligation_id].append(invoice)
    for posting in snapshot.ledger:
        posting_groups[posting.obligation_id].append(posting)

    findings = []
    keys = obligations.keys() | invoice_groups.keys() | posting_groups.keys()
    for key in sorted(keys):
        obligation = obligations.get(key)
        invoices = invoice_groups[key]
        postings = posting_groups[key]
        expected = obligation.expected_paise if obligation else None
        invoiced = sum(i.amount_paise for i in invoices) if invoices else None
        posted = sum(p.amount_paise for p in postings) if postings else None
        codes = []
        if obligation is None:
            codes.append("ORPHAN_OBLIGATION")
        else:
            if not invoices:
                codes.append("MISSING_INVOICE")
            if len(invoices) > 1:
                codes.append("DUPLICATE_INVOICE")
            if obligation.irn_required and any(not (i.irn or "").strip() for i in invoices):
                codes.append("MISSING_IRN")
            if invoices and invoiced != expected:
                codes.append("INVOICE_AMOUNT_MISMATCH")
            if not postings and invoices:
                codes.append("MISSING_POSTING")
            if postings and posted != expected:
                codes.append("POSTING_AMOUNT_MISMATCH")
        if any(
            p.invoice_id not in invoice_index or invoice_index[p.invoice_id].obligation_id != key
            for p in postings
        ):
            codes.append("INVALID_POSTING_REFERENCE")
        if invoices and postings and invoiced != posted:
            codes.append("INVOICE_LEDGER_MISMATCH")
        if invoices and postings:
            by_invoice = defaultdict(int)
            for posting in postings:
                by_invoice[posting.invoice_id] += posting.amount_paise
            if any(
                i.invoice_id not in by_invoice or by_invoice[i.invoice_id] != i.amount_paise
                for i in invoices
            ):
                codes.append("INVOICE_POSTING_MISMATCH")
        priority = "HIGH" if set(codes) - MEDIUM_CODES else "MEDIUM" if codes else "NONE"
        findings.append(
            Finding(
                obligation_id=key,
                order_id=obligation.order_id if obligation else None,
                expected_paise=expected,
                invoiced_paise=invoiced,
                posted_paise=posted,
                codes=tuple(codes),
                priority=priority,
            )
        )
    if len(findings) != len(keys) or sum(f.expected_paise or 0 for f in findings) != sum(
        o.expected_paise for o in obligations.values()
    ):
        raise QualityError(
            "output cardinality or expected control total is incorrect",
            check_id="EXPECTED_CONTROL_TOTAL",
        )
    if sum(f.invoiced_paise or 0 for f in findings) != sum(
        i.amount_paise for i in snapshot.invoices
    ):
        raise QualityError("invoice control total mismatch", check_id="INVOICE_CONTROL_TOTAL")
    if sum(f.posted_paise or 0 for f in findings) != sum(p.amount_paise for p in snapshot.ledger):
        raise QualityError("ledger control total mismatch", check_id="LEDGER_CONTROL_TOTAL")
    return findings
