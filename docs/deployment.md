# MEC360 2.0 — host deployment and verification

This is a synthetic lab. No deployment step should link a billing account,
open a service publicly, or use real transaction data. The application uses
native Python, the existing Spark/Airflow environments and the BigQuery Sandbox.
Run the financial pipeline first and start services one at a time on the M3/8 GB host.

## What is implemented

- Immutable financial snapshot upload, full remote row comparison, durable verified
  publication marker and commit-gated `verified_revisions`, `verified_findings`
  and `verified_orders` views. Existing legacy `current_*` views/dashboards are
  left intact for migration; **use the new verified views**, not the legacy ones.
- Independent local SQLite evidence and lineage, named reconciliation quality checks,
  and a resumable monitoring outbox. Completed exports are acknowledged only after
  the immutable shard's remote rows are verified.
- Sandbox-compatible monitoring shards and views (`task_logs`, `record_lineage`,
  `pipeline_runs` for observations, `airflow_run_history` for observed executions,
  `data_quality_results`, `lineage_checkpoints`, `monitoring_health`,
  and `ai_rca_reports`). Export is batched, not streaming/DML.
- Host-side watchdog outside Airflow, with actual Airflow health/run-state lookup,
  task-state evidence on failure, independent publication freshness, and bounded
  monitoring export. The expected business date is T-1 from the 04:00 Asia/Kolkata
  schedule, with a configurable deadline (default one hour).
- Technical and high-priority financial RCA candidates, bounded local evidence
  plus parameterized BigQuery event lookup when available, explicit Gemini REST
  adapter, structured validated citations, persisted evidence bundles, deduplication
  and retry/daily limits. Reports are advisory; human review is mandatory.
- A new separately provisioned Metabase V2 dashboard with commit-gated financial
  results, independent latest monitoring observation and RCA reports.

## 0. Prepare a fresh checkout

Install Python 3.13, JDK 17, Docker with Compose, and the Google Cloud CLI
for the full lab. The local-only path needs just Python.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -e '.[dev,cloud,spark]' -c requirements-lab.lock
cp -n .env.example .env
chmod 600 .env
```

Set `MEC360_GCP_PROJECT` to your own billing-disabled Sandbox project ID in
the private root `.env`. Set `MEC360_BQ_DATASET` and `MEC360_BQ_LOCATION`
if using a different dataset/location; defaults are `mec360` and `US`.
Environment variables override the file. Without a configured project, cloud
access fails before invoking gcloud. The SQL files are reference examples:
replace `YOUR_GCP_PROJECT` and the dataset name before running them.

Authenticate locally using `gcloud auth application-default login` and
configure appropriate access to the Sandbox project. Do not create or commit
service-account private keys; if a Metabase connector requires a credential,
store it privately outside version control. The original lab's data and
credentials are deliberately not shipped.

Start Airflow manually once using step 3 to create its independent pinned
environment and initial local credentials. Start Metabase using step 6,
finish its local setup, add a read-only BigQuery connection named
`MEC360 Data Warehouse`, and set `MEC360_METABASE_DATABASE_ID` to its numeric
ID (default 2). Configure Airflow authentication in the private env before
using the managed supervisor. Stop foreground processes before switching to
`make start`.

## 1. Local verification

```sh
.venv/bin/python -m ruff check .
.venv/bin/python -m ruff format --check .
.venv/bin/python -m pytest
```

For a cloud-free financial run (no Airflow service required):

```sh
.venv/bin/python -m mec360.cli --embedded --date 2026-12-28 --orders 100 \
  --database data/observability-demo-financial.db
```

For a local watchdog tick (no BigQuery or Gemini calls):

```sh
.venv/bin/python -m mec360.watchdog --date 2026-12-28
```

An unavailable Airflow server produces a local observation, not a false success.
The watchdog stores an RCA candidate with status PENDING if Gemini is off.
Local-only financial runs are not treated as BigQuery publications.

## 2. Verify cloud prerequisites and migrate existing snapshots

In the host Terminal, with your existing authenticated gcloud/ADC setup:

```sh
.venv/bin/python -c 'from mec360.cloud import ensure_billing_disabled; ensure_billing_disabled(); print("Billing verified disabled")'
```

If this fails, stop cloud publication. Do not enable billing. The guard was
unable to verify billing from the restricted agent environment, so live BigQuery
writes have **not** been attempted during this implementation.

For the demonstration dates, re-run the existing lab pipeline one revision at a time:

```sh
bash scripts/run_lab.sh 2026-12-28 1
bash scripts/run_lab.sh 2026-12-28 2
```

Existing matching BigQuery snapshots are fully compared against local Gold and
receive a commit marker only after verification. Existing data is not overwritten.
If you need a previous business date in the new dashboard, re-verify that date
similarly. If a snapshot differs, stop; do not replace committed data or manufacture a marker. The explicit uncommitted LIST repair in the validation record is the narrow tested exception.
The new dashboard intentionally excludes older unverified snapshots.

BigQuery Sandbox tables/views expire automatically; immutable local artifacts and
evidence remain the retention source. The monitoring outbox exports new records
only and does not recreate acknowledged, expired shards automatically. For a fresh
Sandbox, plan a deliberate controlled re-export/reseed rather than repeatedly
duplicating historical data; the Sandbox storage and query limits apply.

## Managed local startup

For the already configured lab, follow [local operations](local-operations.md)
for the new `make start` / `make stop` workflow. The manual scripts below remain
useful for first-time setup and troubleshooting.

## 3. Start Airflow

In one Terminal:

```sh
bash scripts/start_airflow.sh
```

Open http://127.0.0.1:8088 and manually trigger the existing
`mec360_daily_reconciliation` DAG with a suitable business date and revision,
or enable its scheduled run after verifying the lab. Do not simultaneously
start many Spark jobs; monitor memory.

## 4. Start the independent monitoring process

In a **different Terminal** (not launched by Airflow):

```sh
bash scripts/start_monitor.sh --airflow-login
```

### Private modular configuration

Runtime settings are read by `mec360.config.Settings` from a private project
`.env` file; `.env.example` documents the supported variables. The file is
ignored by Git. If starting from a fresh checkout, create it once:

```sh
cp -n .env.example .env
chmod 600 .env
open -e .env
```

Fill the model ID and existing Gemini API key locally. Optional Airflow password
storage allows unattended login and refresh after token expiry or Airflow recovery;
leave it empty and use `--airflow-login` for a hidden interactive prompt instead.
A pre-existing bearer token can also be configured. Credentials are never printed
by the readiness command or embedded into evidence; explicit shell environment
values override the file. Custom env files are supported with `--env-file`.

```sh
.venv/bin/python -m mec360.config
```

The default poll is every five minutes; monitoring observations older than
15 minutes are stale in the dashboard. The lookup is bounded to the latest
100 DAG runs: when the response is incomplete, the watchdog will not assert
a missed run solely from absence. The watchdog monitors the selected/expected
date, not arbitrary historical backfills. It has no automatic financial repairs or
restart actions. Supervise one watchdog instance per local evidence database.

## 5. Enable Gemini only when ready

Set `GEMINI_API_KEY` and `MEC360_GEMINI_MODEL` in the private .env. Choose an
approved model available to your key after confirming the Gemini project's
quota/pricing. The BigQuery billing guard does **not** guarantee that Gemini
usage is free. Do not enable paid billing for this lab. Set
`MEC360_ENABLE_GEMINI=true` in the file (or explicitly pass `--gemini`) to enable
requests. The default is false.

```sh
bash scripts/start_monitor.sh
```

If you left the Airflow password/token blank, use
`bash scripts/start_monitor.sh --airflow-login` instead. Stop the earlier watchdog
before starting this one. Defaults are two new RCA attempts per poll, ten
attempted reports per UTC day, and three failed attempts per evidence version.
The model receives bounded synthetic evidence, not credentials or complete data
dumps. Its response is advisory: citation IDs are validated, but an existing
citation does not prove that a model's natural-language causal inference is correct.

### Actionable RCA and native Airflow diagnostics

The independent watchdog reads task-instance metadata for up to ten recent
runs of the monitored business date, plus up to six attempt-log investigations
per polling cycle (at most two bounded pages each). It covers failed and
retrying attempts and prior attempts of recovered tasks. Task lookup and log
retrieval completeness are explicit; deferred, partial or unavailable logs
are never evidence of absence. The Airflow REST API is the source.

Raw native logs, arbitrary error text, absolute paths, continuation tokens
and stack locals are never persisted or sent to Gemini. The adapter extracts
allowlisted exception classes, fixed diagnostic summaries, recognized signals,
and project-relative code frames. Native diagnostic evidence is persisted
within immutable monitoring observations and projected through the new
`airflow_task_observations` and `airflow_attempt_diagnostics` BigQuery views.

RCA prompt version 2 adds observed/suspected/unknown cause certainty, cited
fix targets and exact locations (or UNKNOWN), suggested owner roles, actions
and validation checks. Target and location references must match locator fields
in the cited evidence. Financial impact comes directly from the verified
obligation finding in integer paise; missing amounts remain unknown.
Old report versions are preserved, while the new prompt version allows bounded
re-investigation. Neither the model nor the watchdog performs automatic repairs.

Upgrade an active lab by restarting only the monitor, waiting for a successful
cloud cycle to provision new views, then rerunning the dashboard builder.

## 6. Provision the V2 Metabase dashboard

After verified financial views and monitoring views exist, start Metabase:

```sh
bash scripts/start_metabase.sh
```

In another Terminal, dry-run the BigQuery SQL (default and filtered variants) before provisioning:

```sh
.venv/bin/python scripts/build_dashboard.py --validate-sql
.venv/bin/python scripts/build_dashboard.py
```

The dry run validates SQL without executing the queries. After provisioning,
open each tab to verify that Metabase renders the live results. The overview
includes completed AI insights; Financial RCA exposes full details and the
latest attempt state. The operations task table preserves Airflow-reported
duration and compares it with elapsed time derived from start/end timestamps.

Authenticate with the existing local Metabase account. The provisioner expects
the BigQuery connection named MEC360 Data Warehouse (ID configured via
`MEC360_METABASE_DATABASE_ID`, default 2).
It creates a **new** MEC360 2.0 collection/dashboard instead of overwriting
the older financial dashboard. Re-running upgrades the existing V2 dashboard
and managed card IDs in place, preserving user-created cards. The four tabs
are Overview, Exception workbench, Financial RCA, and Operations & RCA.
Business date filters the verified financial questions, while live monitoring
and technical RCA remain independent. The RCA obligation filter selects a
completed financial assessment by exact obligation ID; the queue exposes
latest attempt states, including failures and pending investigations. Ensure the read-only Metabase service account
can read the dataset and run SELECT queries. Do not link billing.

## 7. Live acceptance checklist

See [validation record](validation.md) for the completed live scenarios and outstanding host checks.

1. Publish revision 1 and confirm the expected business date and last verified
   publication in the V2 dashboard.
2. Run a controlled failed Airflow execution (e.g. a test source unavailable)
   without corrupting existing financial artifacts. Confirm the old validated
   financial results remain visible, the latest attempt fails, and the
   watchdog produces a technical incident.
3. Confirm a Gemini report is grounded in the failed attempt and that its
   success does not alter the Airflow run status.
4. Stop Airflow while leaving the watchdog running: confirm it detects
   unavailability independently. Restart and confirm health recovery.
5. Confirm monitoring export retries an interrupted cloud upload and preserves
   its pending batch. Verify the dashboard reports stale/unknown if no new
   cloud observations are arriving.
6. Publish a valid later revision; verify separate financial exception RCA,
   historical reports and successful recovery.

The mocked control-plane tests validate these adapters' core behavior and
several failure/recovery scenarios, not all host integration or platform
quota/authentication behaviors. Fresh Spark executor metrics and ingestion of
server-side raw logs remain enhancements; the existing application ID,
stage telemetry and named quality checks are available. Cloud, live Gemini,
Airflow and Metabase deployment must be confirmed on the user's host before
claiming end-to-end completion.
