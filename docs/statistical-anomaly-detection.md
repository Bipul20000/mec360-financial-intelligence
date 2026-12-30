# Statistical anomaly detection — additive local analysis

The anomaly detector identifies unusual daily reconciliation behaviour independently
from Gemini, case management and the technical watchdog. It does not change any
reconciliation rule, financial exception, publication, dashboard or existing case.
It produces statistical investigation signals, never accounting corrections.

## Verified inputs and baseline

`anomalies.py` reuses the read-only `case_source.py` adapter to validate the target
and historical Gold artifacts against local publication markers and complete lineage.
Only one latest retained verified revision per historical business date is selected.
Target day and any later date are excluded from the baseline. Dates with missing
publications are reported; dates with invalid local evidence or a different financial
rule version are explicitly excluded. An unverifiable target fails closed. There is
no Cloud API call or assertion of remote warehouse freshness.

Default window: the previous 28 calendar days. At least seven distinct usable dates
per metric are required; `--lookback-days` can select 7–90 calendar days. Sparse
history is `INSUFFICIENT_HISTORY`, not normal. No synthetic history is fabricated.

## Metrics and method

- Obligation volume.
- Overall and high-priority exception rates.
- Missing invoice and posting exception rates.
- Refund obligation rate (negative expected amount; denominator is known expectations).
- Invoice and posting comparable-amount coverage rates.
- Absolute invoice and posting amount gaps for comparable obligations only.

The rate metrics use integer basis points (100 bps = 1 percentage point), rounded to
the nearest basis point. Rates are obligation-grain; the code-specific rates count
obligations carrying the specified code, divided by all obligations. Exception codes
can overlap, so these rates must not be added to derive the overall rate. Financial
sums are integer INR paise. Missing amounts are never treated as zero; gap totals are
unavailable if no comparable obligations exist. The coverage metrics contextualize
these gap totals, which are not net exposure or proven financial loss.

The versioned illustrative policy in `anomaly_policy.py` uses median and median
absolute deviation (MAD) rather than a mean and standard deviation susceptible to
extreme values. For a metric, the movement threshold is the maximum of its absolute
floor, 10% of the absolute median, and `3 × 1.4826 × MAD`. A signal occurs only if the
absolute change exceeds the threshold in a configured direction. Volume and refund
rate are two-sided; worsening exception rates and gap totals are upper-sided; coverage
is lower-sided. Flat historical values still require a meaningful movement. Baseline
calculations use exact rational arithmetic, including half-paise medians; fractional
results are encoded as numerator/denominator objects rather than floating point.

This is a deterministic heuristic, not a calibrated statistical significance test,
trained ML model or a company policy. Gap totals are volume-sensitive and cannot by
themselves distinguish business volume changes from a rise in per-obligation gaps.
Seasonality, trends, normalization and threshold calibration require more history.

## Commands

```sh
# Read-only (default), use explicit logical business date.
.venv/bin/python -m mec360.anomalies --date 2026-12-29
# Choose a wider prior-history window.
.venv/bin/python -m mec360.anomalies --date 2026-12-29 --lookback-days 60
# Explicitly save a report to its separate local database.
.venv/bin/python -m mec360.anomalies --date 2026-12-29 --persist
```

Persistence defaults to `data/anomaly_reports.db`. Equal target, baseline and policy
produce the same immutable report identity; a changed revision or baseline creates a
different report. The original evidence database is never written by this command.
The output distinguishes `ANOMALY`, `WITHIN_POLICY`, `INSUFFICIENT_HISTORY` and
`UNAVAILABLE`. Human review remains mandatory; even WITHIN_POLICY is not a guarantee
of correctness. Scheduled detection, Metabase integration, model-based methods,
external notifications and automatic financial case creation are intentionally not
included yet. Existing startup commands remain unchanged.
