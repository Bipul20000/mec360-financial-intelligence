# Additive upgrade: deterministic diagnostics and operational runbooks

## Purpose and boundaries

MEC360 already uses deterministic financial reconciliation, quality checks, scheduling,
publishing, and incident detection. This upgrade adds a separate, versioned rule registry
for investigation triage; it does not replace or alter those components. All suggested
owners are illustrative roles, not approved real-company assignments.

A known error name or exception code is a symptom, not proof of the underlying cause.
Every match includes the exact saved evidence ID, target, suggested owner, human action,
and verification step. Unmatched evidence is explicitly `NO_KNOWN_RULE`. All reports
retain `cause_status: UNKNOWN` and require human review. No script executes the proposed
action, modifies financial records, creates a commit, restarts a service, or approves a
financial correction.

## New functionality

- `src/mec360/diagnostic_rules.py`: pure rule registry and triage engine. Includes all ten
  existing financial exception codes, fifteen technical exception categories, and four
  schedule/publication symptoms. Financial and technical incidents remain separate.
- `src/mec360/diagnose.py`: read-only command-line tool for previously persisted incident
  evidence, using an explicit business date and a parameterized SQLite query. No external
  service or credentials are required. Historical reports are never rewritten.
- `src/mec360/rca.py`: additive `deterministic_triage` field on newly created RCA records,
  before the model executes, so the same information survives model errors, disabled
  Gemini or quota exhaustion. The existing outbox exports the additional JSON field as
  part of the report; no warehouse schema migration is required.

Existing report IDs, deduplication, report status, model configuration, daily limits,
financial rules, and Metabase views are unchanged. A historical report can be inspected
with the command below even if it has no stored `deterministic_triage` field. Existing
Gemini-enabled runs continue to request the model under their existing policy by default.
An optional conservative rules-first routing policy is documented below; the offline
script provides a separate no-model investigation path. The current dashboard still
shows the original Gemini assessment, not the new triage as a dedicated visual card.

## How to use it

From the project root:

```sh
.venv/bin/python -m mec360.diagnose --date 2026-12-29
```

The command returns JSON containing report IDs, existing report statuses, matched
rules, and runbook suggestions. An empty list means no retained RCA report matched the
requested date, not that the pipeline was healthy. The default limit is 20 report
attempts, newest first; use `--limit 100` for a larger bounded selection. It reads
historical attempts including superseded incidents, not a current incident queue.

To use another local evidence store:

```sh
.venv/bin/python -m mec360.diagnose --date 2026-12-29 --database data/observability.db
```

## Verification

Unit tests cover same-input replay, current-vs-previous failed task attempts, missing
log evidence, all known financial codes, incomplete scheduler lookup, observed versus
unverified publication, date filtering, and read-only historical queries. Run the
standard repository checks before any deployment. Testing the new live report export
requires a future normal watchdog tick with newly created incident evidence; avoid
manufacturing incidents in the operating stack for this upgrade.

## Optional rules-first provider routing

The private `.env` defaults to the existing Gemini workflow. Add the following setting
and restart the monitor normally at a safe time to opt into model deferral:

```dotenv
MEC360_RCA_RULES_FIRST=true
```

The conservative policy (`rca_routing.py`, version 1.0.0) defers the model for exactly one
recognized, routine symptom with complete supporting evidence. Technical incidents
require a single failed task, complete task lookup, a unique current-attempt complete
log and exactly one specific allowlisted exception. Generic errors, partial logs,
multiple task failures and conflicting error types keep the model path. Financial
incidents require a single matched missing-document or missing-posting code from a
verified finding for the same obligation; amount mismatches, multiple codes, and
unknown codes keep the model path. Schedule incidents continue through the existing
model path. Rule deferral saves a distinct immutable `PENDING` report, with
`routing_decision=RULES_FIRST`, a human-review reason and the deterministic runbook.
It consumes no daily model attempt and repeated observations do not duplicate it.

This is not proof of root cause or closure. A person must review the incident. These
reports are not counted as completed Gemini assessments. The offline diagnostic
command also returns an eligibility preview on historical evidence; it neither changes
report status nor calls AI. To request normal model evaluation again, disable the flag
and let the active incident be evaluated under its original quota and retry safeguards.
A previous rule deferral does not block the existing model path; previously completed
AI reports remain untouched. Dashboard layouts and saved questions are unchanged.

## Future work (not implemented)

Automated remediation with explicit approvals,
a dedicated investigation UI, finance case/SLA management, statistical anomaly detection,
and production cloud-native monitoring. Those are independent follow-on changes rather
than prerequisites for this upgrade.
