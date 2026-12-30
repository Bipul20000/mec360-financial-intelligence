# MEC360 analyst workspace (Metabase only)

The original MEC360 2.0 dashboard, financial DAG, BigQuery data and source
business rules are retained. No new frontend service or exposed port.

## Initial setup on the Mac

With the existing stack running and Docker Desktop available:

\`\`\`sh
make analyst-plan
make analyst-preview
make analyst-setup
\`\`\`

The first two commands are offline. Setup creates a separate PostgreSQL
database and restricted connection inside the existing MEC360 PostgreSQL
container, then provisions a new Metabase collection and seven dashboards.
It requests the existing Metabase administrator login interactively; never
put credentials in shell history. Existing BigQuery billing guard is unchanged.
The generated connection credential is stored privately under data/analyst,
not in source. No existing Metabase application tables are changed directly.

After setup, open the printed Financial Overview dashboard. Set an explicit
business date and follow the guide at the top of each dashboard. Do not use
the historical dashboard as evidence that the live watchdog is currently healthy.

\`\`\`sh
make analyst-sync
\`\`\`

Refreshes the isolated PostgreSQL operational mirror and processes the bounded
queue of case requests through existing SQLite case operations. The mirror
contains local case, event, anomaly, alert, telemetry and recovery summaries.
It never copies raw logs or free-text case notes. Missing stores are labeled
NOT AVAILABLE. It is a lab snapshot, not a full-scale warehouse design.

After successful bootstrap, the existing optional operations watchdog also
refreshes this mirror on its normal poll (restart the stack normally to load
the changed watchdog, and keep MEC360_ENABLE_OPERATIONS=true). No separate
daemon is created. Stop/restart preserves all stores.

## Analyst daily routine

1. **Financial overview:** choose the business date, check verified publication,
   and review order match rate, exception counts, control totals and trends.
2. **Exception workbench:** filter priority and inspect high-priority obligations.
   Click the obligation to open its verified evidence and investigations.
3. **Case management:** review case assignment, deadline, state and case version.
   A case is not closed solely because its RCA is complete.
4. **Financial investigations:** inspect deterministic triage and a completed
   assessment if one exists. Pending means investigation incomplete.
5. **Self-service analytics:** use models and saved questions or Query Builder.
   Guided Ask MEC360 is a fixed SQL question, not a general LLM chatbot. Try
   total orders, orders with exceptions, or match rate.
6. **Engineering operations:** review alert history, telemetry, anomaly results
   and recovery plans. Only engineers should use the separate Airflow controls.
7. **Help and definitions:** use the in-product workflow and metric definitions.

Order count and financial obligation count have distinct grains. A single
order may include several obligations. Rates and amounts are not interchangeable.
The control variance includes absent amounts as zero only for control totals;
comparable-only statistical gaps exclude absent values. Neither measures
confirmed loss. Historical anomaly reports require seven usable baseline dates.
No history is fabricated.

## Controlled case actions

Enable model actions only for the new MEC360 Analyst Operations data source
in Metabase Admin > Databases, never for the financial warehouse. Run:

\`\`\`sh
make analyst-actions
\`\`\`

This attempts to provision a native queue-only custom model action and a
dashboard button. The installed version's API must support this operation.
If the API differs, use the model Actions editor with sql/analyst_case_action.sql
and attach it using the dashboard action button editor. Do not publish a public
action link.

The action takes an explicit business date, case ID, displayed version, action
(start, assign, submit, close), operator label, note, and team for assign.
Team values: BILLING_OPERATIONS, FINANCE_ACCOUNTING, FINANCE_REVIEW,
SOURCE_OPERATIONS. Refresh cases after submitting. QUEUED means not yet
applied. APPLIED means the existing worker accepted the request. REJECTED
means invalid state/version/evidence; review the case before attempting again.
No button can mutate source records, financial results, or DAG execution.
Closure rechecks verified publication evidence. Request identifiers prevent
repeating a previously applied transition after an interrupted acknowledgement.

## Roles and chatbot

The collection layout separates business and engineering content, but is not
itself an authorization boundary. In a designated lab, create analyst, manager
and engineering groups in Metabase and grant access to the appropriate new
collections and data sources. Review All Users inherited permissions; do not
change permissions on the existing dashboard or other collections. Do not
enable model actions for a group that is supposed to be read-only. The
PostgreSQL connection can only select curated views and insert request columns;
it cannot acknowledge requests or change the authoritative SQLite cases.
Local actor strings are not authenticated reviewer identities.

Native Metabot is optional. Check Admin > AI on the installed version and
supported providers first; the existing Google AI Studio key is not assumed
compatible with Gemini Enterprise authentication. Do not add billing or a new
provider without authorization. Restrict any configured assistant to curated
read-only models, never action execution or raw credentials. The guided query
fallback works without an additional model provider.

## Verification and limitations

Run make release-check. Provisioning has mocked API/replay tests and the queue
worker has deterministic case tests. Real Metabase API, PostgreSQL schema,
action UI, SQL query execution and native Metabot eligibility must be checked
on the Mac's running stack. The sandbox could not connect to Docker or localhost
and could not initialize a disposable PostgreSQL server (shared memory denied).
No claim of live provisioning, authenticated role enforcement, or chatbot
provider setup is made until verified.
