from datetime import date
from functools import lru_cache
from random import Random

from mec360.models import Invoice, Obligation, Order, Posting, Snapshot


@lru_cache(maxsize=2)
def generate(business_date: date, count: int, revision: int) -> Snapshot:
    """Generate deterministic records; revision 2 repairs late missing invoices."""
    if not 1 <= count <= 100_000 or revision not in (1, 2):
        raise ValueError("count must be 1–100,000 and revision must be 1 or 2")
    rng = Random(business_date.toordinal())
    orders, obligations, invoices, ledger = [], [], [], []
    for i in range(1, count + 1):
        order_id = f"ORD-{business_date:%Y%m%d}-{i:06d}"
        cancelled = i % 31 == 0
        orders.append(Order(order_id=order_id, status="CANCELLED" if cancelled else "CONFIRMED"))
        if cancelled:
            continue
        amounts = [rng.randint(10000, 500000)]
        if i % 11 == 0:
            amounts.append(rng.randint(10000, 100000))
        if i % 13 == 0:
            amounts.append(-amounts[0])
        for j, amount in enumerate(amounts, 1):
            oid = f"{order_id}-{j}"
            inv = f"INV-{oid}"
            needs_irn = i % 3 != 0
            obligations.append(
                Obligation(
                    obligation_id=oid,
                    order_id=order_id,
                    kind="SALE" if amount > 0 else "REFUND",
                    expected_paise=amount,
                    irn_required=needs_irn,
                )
            )
            if i % 37 == 0 and j == 1 and revision == 1:
                continue
            invoice_amount = amount + 100 if i % 41 == 0 and j == 1 else amount
            missing_irn = i % 43 == 0 and j == 1
            irn = f"SYNTH-{inv}" if needs_irn and not missing_irn else None
            invoices.append(
                Invoice(invoice_id=inv, obligation_id=oid, amount_paise=invoice_amount, irn=irn)
            )
            if i % 47 == 0 and j == 1:
                invoices.append(
                    Invoice(
                        invoice_id=f"DUP-{inv}",
                        obligation_id=oid,
                        amount_paise=invoice_amount,
                        irn=irn,
                    )
                )
            if i % 53 == 0 and j == 1:
                continue
            ledger.append(
                Posting(
                    posting_id=f"POST-{oid}", obligation_id=oid, invoice_id=inv, amount_paise=amount
                )
            )
    return Snapshot(
        orders=tuple(orders),
        obligations=tuple(obligations),
        invoices=tuple(invoices),
        ledger=tuple(ledger),
    )
