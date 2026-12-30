# Financial exception case management — additive local workflow

The existing reconciliation pipeline detects and publishes exceptions; this module
tracks investigation work without editing any order, invoice, posting, financial
snapshot, existing dashboard, or evidence store. This is a synthetic local workflow,
not a deployed finance approval system or actual company policy.

## Source integrity

`case_source.py` reads the latest **locally retained verified publication marker** for
an explicitly selected business date, using a read-only SQLite transaction. It requires
matching execution identity, publish-input checkpoint, exact input digest and policy
version; reads the corresponding local Gold Parquet artifact and compares its SHA-256
and row count; and cross-checks every obligation finding against complete lineage. It
excludes order-only summary rows. If the marker, artifact or evidence is missing or
mismatched, case import fails closed. It does not call BigQuery or claim that the remote
warehouse is currently available. Missing obligations in a newer revision are not
proof of resolution.

## Case lifecycle

- One stable case per `(business_date, obligation_id)` (not order ID or exception code).
  All exception codes, signed integer INR paise amounts, revision and publication
  identity are retained in the case and its history.
- `OPEN` → `IN_PROGRESS` → `AWAITING_VERIFICATION`: operator-driven investigation.
- A newer verified revision showing the **same obligation** with no exceptions changes
  an unclosed case to `READY_TO_CLOSE`; only an explicit operator action closes it.
- If a later revision reports an exception again, a closed case reopens using the same
  case identity. If an obligation is absent, the last known finding remains labeled
  with its own finding revision, and an absent row cannot enable closure.
- Writes are a single transaction in `data/financial_cases.db`, separate from operational
  evidence. Replaying the same revision is a no-op; older revisions and changes under
  the same publication identity are rejected. Case changes increment an optimistic
  concurrency version and append before/after audit records with actor, time and note.

## Illustrative routing and SLA policy

`case_policy.py` version 1.0.0 maps exception codes to suggested teams. Multi-team and
unknown-code cases route to `FINANCE_REVIEW`; manual assignments survive later imports.
High priority cases have a 24-hour deadline; medium priority cases have 48 hours. Time
starts at first local case creation (not the order date). Priority increases tighten the
original deadline; priority decreases do not extend it. A genuinely reopened closed
case gets a new deadline. The explicit `escalate` command records an SLA breach once
per open lifecycle; it does not send an external notification or change financial data.

## Commands

Run from the repository root. No credentials are needed and imports are local only.

```sh
# Read-only summary of what would be imported; no case DB creation.
.venv/bin/python -m mec360.cases preview --date 2026-12-29
# Create/update cases in the dedicated local store.
.venv/bin/python -m mec360.cases sync --date 2026-12-29
# View current cases, including IDs and optimistic concurrency versions.
.venv/bin/python -m mec360.cases list --date 2026-12-29
# Record newly breached SLAs; safe to replay.
.venv/bin/python -m mec360.cases escalate --date 2026-12-29
```

Human actions require `--case-id`, the case's current `--version`, `--actor`, and a
short `--note`. Use only synthetic notes; never enter credentials or personal data.

```sh
.venv/bin/python -m mec360.cases start --date 2026-12-29 \
  --case-id CASE_ID --version 1 --actor analyst --note 'Started source investigation'
.venv/bin/python -m mec360.cases assign --date 2026-12-29 \
  --case-id CASE_ID --version 2 --actor analyst --note 'Routed for review' --team FINANCE_REVIEW
.venv/bin/python -m mec360.cases history --date 2026-12-29 --case-id CASE_ID
```

`submit` moves an in-progress case to awaiting verification. `close` first re-imports
the latest locally available verified revision, then requires the refreshed case version
and `READY_TO_CLOSE` state. A newly imported revision can invalidate the caller's
version; refresh and review before retrying. Neither action corrects accounting data.

The CLI operates on a single local database; actor names are self-identified local
labels, not authenticated user identities. The audit log is append-only through this
application, not tamper-proof against a filesystem/database administrator. A production
implementation requires separate authenticated roles, maker-checker authorization,
retention, durable remote sync and a proper case UI. Automated scheduling, email/Slack
notifications, external source correction, and Metabase case cards are not implemented.
Existing `make start`, dashboards and `.env` are deliberately unchanged.
