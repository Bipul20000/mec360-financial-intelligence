# MEC360 Finance Operations — employee workspace

## Why two interfaces?

MEC360 is a hybrid internal finance operations product. The employee workspace
is for acting on individual exceptions; Metabase remains the business analytics
and SQL exploration interface. Airflow owns execution and engineering recovery.
The product does not duplicate the reconciliation engine, create new financial
facts, or change the existing Metabase dashboard.

## Launch the local showcase

In the project directory, with the existing Python environment set up:

```sh
make start
make status
```

Use another terminal:

```sh
make product-credentials
make product
```

Open http://127.0.0.1:8095. The product is intentionally bound to loopback only.
The initial credentials command prints a **path**, not passwords. On this
local lab, open the private credentials file in a trusted session:

```sh
open data/product/initial-credentials.txt
```

The first initialization generates independent passwords for analyst, reviewer,
manager, and engineer. The credentials file and hashed authentication database
are private to the local filesystem account. Do not commit or screen-share them.
Restarting the product retains its users, sessions and case history. Use
Ctrl-C in the product terminal to stop only the product; use `make stop` (in
another terminal) for the existing stack. The product is not managed by the
existing supervisor, by design; this prevents a change to its lifecycle.

For a historical showcase, the product can operate on retained verified local
data when Airflow and Metabase are offline. The analytics link requires Metabase
to be running. An unavailable or stale watchdog does not establish health.

## Employee roles

| Role | Actions |
| --- | --- |
| Analyst | Investigate, assign a team, add notes, submit for verification, request review, sync verified cases |
| Reviewer | Inspect evidence, add notes, approve or reject independent review |
| Manager | Analyst and reviewer capabilities, subject to independent review restriction |
| Engineer | Read-only evidence, operational status and links to existing analytical/engineering tools |

Sign in separately as analyst and reviewer (or use separate browser profiles).
All roles can read the synthetic lab evidence. Portal authorization is checked
server-side, not merely by hiding buttons.

## Daily workflow

1. Pick the explicit business date. The status strip reports the retained
   verified publication, its revision and watchdog status. Unknown is not healthy.
2. Sync verified cases if the date has not yet been imported. This operation
   uses the existing verified publication and case sync logic, not a new financial
   reconciliation. A repeat is safe. Existing automation may already sync cases.
3. Filter the worklist by priority, team, state or obligation ID. Select an
   obligation to open its evidence, amounts, exception codes, deterministic
   checks and available Gemini RCA. Missing values are not zero.
4. Start investigation. Record what was checked, who owns the source problem,
   and evidence references in an audit note. Assign the correct team.
5. Submit for verification. Source correction and a new verified publication
   occur through the existing controlled pipeline, not through this portal.
6. When a subsequent verified revision clears the finding, synchronize that
   revision. The case becomes ready to close. Request independent review.
7. A different reviewer or eligible manager can approve or reject the request.
   Rejection requires a note; an analyst can request review again after review of
   the evidence. A changed case version invalidates a stale request.
8. Check the audit history for actor, timestamp, event and note. The case cannot
   be closed by an analyst using the product and closing does not alter ledger,
   invoice or order data.

Do not simulate a financial correction on the retained showcase data unless a
separate intentionally synthetic demo run is planned.

## Analyst assistant and Metabase

The assistant answers supported questions using deterministic local queries:
open cases, high priority, overdue, ownership, review readiness and selected
case evidence. It states the source of its answer and does not invent a cause.
Completed Gemini RCA is shown from the existing evidence store; this assistant
does not invoke a separate LLM or generate arbitrary SQL. Use Metabase to build
charts, query the warehouse, explore trends and investigate broader business
questions. Use the existing `make analyst-sync` to refresh the analyst mirror
when necessary. The product uses the authoritative local case store directly.

## Architecture

- `product_auth.py`: local user account store, password hashing, sessions,
  expiry and login throttling.
- `product.py`: FastAPI application, role enforcement, CSRF and trusted-host
  checks, explicit business date and versioned case actions.
- `product_data.py`: read-only retained financial and monitoring evidence,
  worklist, case detail and deterministic assistant.
- `product_web/`: native HTML/CSS/JS employee interface; no extra frontend
  runtime or external web assets.
- `cases.py`: existing case state machine with additive audit note and
  independent review events for product calls.
- `tests/test_product.py`: authenticated lifecycle, independent review,
  stale writes, source evidence, assistant and credential persistence tests.

Financial source data, Gold snapshots, warehouse publications and Metabase
questions remain unchanged. All monetary computations retain integer paise.
Cases are versioned and tied to stable financial obligation identities.

## Local versus production

This is a functional local lab product, not an externally hosted multi-tenant
finance platform. Portal roles do not replace the local administrator trust
boundary or permissions on existing CLI/Metabase workflows. Deployment requires
company SSO, centralized identity provisioning and password rotation, TLS,
network controls, role/team-level data access policies, database concurrency
and availability testing, backups, managed secrets, audited access across all
interfaces and external notification delivery. The initial credential file is
a local bootstrap convenience, not a production password-distribution process.
The product supports audit notes, not binary attachments or direct financial
adjustments. Source-system changes continue to belong to the source owners.

Run `make test` to validate the Python suite and
`node --check src/mec360/product_web/app.js` for frontend syntax.
