"""Illustrative statistical rules, independent of reconciliation decisions."""

from dataclasses import dataclass
from fractions import Fraction
from typing import Literal

POLICY_VERSION = "1.0.0"
MIN_HISTORY = 7
MAD_MULTIPLIER = Fraction(44478, 10000)  # 3 times the normal-consistent MAD scale.


@dataclass(frozen=True, slots=True)
class MetricPolicy:
    unit: Literal["count", "bps", "paise"]
    direction: Literal["both", "high", "low"]
    minimum_change: int


POLICIES = {
    "obligations": MetricPolicy("count", "both", 10),
    "exception_rate_bps": MetricPolicy("bps", "high", 100),
    "high_priority_rate_bps": MetricPolicy("bps", "high", 100),
    "missing_invoice_rate_bps": MetricPolicy("bps", "high", 50),
    "missing_posting_rate_bps": MetricPolicy("bps", "high", 50),
    "refund_rate_bps": MetricPolicy("bps", "both", 50),
    "posting_comparable_rate_bps": MetricPolicy("bps", "low", 100),
    "invoice_comparable_rate_bps": MetricPolicy("bps", "low", 100),
    "absolute_posting_gap_paise": MetricPolicy("paise", "high", 100_000),
    "absolute_invoice_gap_paise": MetricPolicy("paise", "high", 100_000),
}
