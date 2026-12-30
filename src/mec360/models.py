from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

Money = Annotated[int, Field(strict=True, ge=-(10**12), le=10**12)]
Identity = Annotated[str, Field(min_length=1, max_length=128)]


class Record(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Order(Record):
    order_id: Identity
    status: Literal["CONFIRMED", "CANCELLED"]


class Obligation(Record):
    obligation_id: Identity
    order_id: Identity
    kind: Literal["SALE", "REFUND"]
    expected_paise: Money
    currency: Literal["INR"] = "INR"
    irn_required: bool


class Invoice(Record):
    invoice_id: Identity
    obligation_id: Identity
    amount_paise: Money
    currency: Literal["INR"] = "INR"
    irn: str | None = None


class Posting(Record):
    posting_id: Identity
    obligation_id: Identity
    invoice_id: Identity
    amount_paise: Money
    currency: Literal["INR"] = "INR"


class Snapshot(Record):
    orders: tuple[Order, ...]
    obligations: tuple[Obligation, ...]
    invoices: tuple[Invoice, ...]
    ledger: tuple[Posting, ...]


class Finding(Record):
    obligation_id: Identity
    order_id: str | None
    expected_paise: Money | None
    invoiced_paise: int | None
    posted_paise: int | None
    codes: tuple[str, ...]
    priority: Literal["NONE", "MEDIUM", "HIGH"]
