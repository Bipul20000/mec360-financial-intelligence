# MEC360 2.0 — End-to-end demonstration guide

## Objective

Show both business value (financial reconciliation) and engineering value
(failure isolation, auditable data publication and evidence-grounded AI).

## 1. Start the already configured stack

```sh
make start
make status
```

Open Airflow at http://127.0.0.1:8088 and the MEC360 2.0 Metabase dashboard at
http://127.0.0.1:3001/dashboard/3. Confirm current monitor heartbeat. The
expected date normally follows 04:00 IST T-1; use the dashboard date filter
for historical demonstrations.

## 2. Demonstrate financial reconciliation

Select 28 December 2026 (revision 2). The recorded demonstration showed:

- 1,000 total orders; 889 matched active orders; 79 orders with exceptions.
- 91.84% match rate (889 / 968 active orders).
- 45 high-priority exception obligations.
- ₹38,698.66 absolute posting variance; same net gap in this snapshot.
- 106 exception obligations in revision 1, 79 in revision 2 (net reduction 27;
  not proof every missing obligation was resolved).

Explain the source-to-Gold chain in Airflow. Show the workbench's invoice vs
posting gaps, then select a completed financial RCA by obligation ID.
For example `ORD-20261228-000082-1` was invoiced ₹3,432.02 against expected
and posted ₹3,431.02: ₹1 over-invoicing, zero posting gap. Show the fix target,
source evidence, suggested owner and validation; do not imply Gemini can
confirm the inaccessible upstream billing root cause.

## 3. Explain the live fault demonstration already performed

The completed regression used business date 29 December 2026 and a guarded
manual Silver failure. In Airflow, open run:
`manual__mec360_regression_2026-12-29_failure`.

Show Bronze success, Silver failure and downstream blocked tasks. In the
Operations & RCA tab, show recorded native attempt diagnostics (explicit
AirflowFailException / regression fault) and historical technical incident.
During that failure Metabase showed FAILED / STALE with last verified
business date 28 December, revision 2, while the monitoring heartbeat was
current. The original completed Gemini report cited
`dags/mec360_daily.py:47` (line number at the time of the test), with
data-engineering ownership and a subsequent successful Silver validation.
It correctly located the injected orchestration fault; its suggested deeper
Spark investigation was less precise because Spark itself had not run.

## 4. Demonstrate recovery and the real bug caught during testing

Open `manual__mec360_regression_2026-12-29_recovery`.
Silver and Gold succeeded, but initial BigQuery publication failed exact
remote verification: all 1,162 records loaded, but BigQuery inferred
exception_codes as a nested LIST record rather than a repeated STRING.
The quality gate blocked the marker. Explicit schema JSON loading was
implemented. A guarded paused/idle repair proved exact underlying content
and repaired only the uncommitted snapshot. The same run's publish task
then succeeded on retry.

Show 29 December revision 1 in the dashboard. The recovery check confirmed
SUCCESS / CURRENT, all tasks successful, old markers preserved and new
marker committed by the recovery execution. Both technical incidents were
superseded and their cloud export acknowledged. One Gemini retry had HTTP
503; this did not alter the financial state.

To repeat a live failure/recovery test, **choose a genuinely next unpublished
already-ended business date**, avoid the 04:00 schedule, and follow
[controlled regression instructions](observability.md#controlled-live-regression-synthetic-data-only).
Do not repeat the historical failure command for an already committed date.
The managed monitor follows the normal slot; a date-pinned test requires
temporarily stopping the managed stack and using the documented independent
manual monitor, with no duplicate watchdog.

## 5. Close with the business outcome

A pipeline failure does not turn a partially loaded warehouse snapshot into
financial truth. The independent monitor tells analysts what is stale and
gives engineers cited diagnostic context. The model is advisory and cannot
repair or mutate source records. Human review and deterministic validation
are the authority. This remains a local/cloud synthetic lab, not an
always-on production environment.

## Optional demonstration commands

```sh
make logs SERVICE=monitor
make test
make config
```

Do not display .env, credential files, passwords, or private native logs
in a presentation. Do not start a second Airflow stack or run a new batch
just to show old dashboard data.
