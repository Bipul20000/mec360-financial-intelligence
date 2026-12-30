# Integrated operations and release readiness

This is an additive local operations layer. It does not change the financial
reconciliation rules, source data, Airflow DAG, BigQuery schema, or Metabase
dashboard. It does not send metrics to GCP, call an LLM, or execute recovery
actions. Existing cloud and Gemini configuration continues to apply independently.

## Workflow

On each existing watchdog poll, when `MEC360_ENABLE_OPERATIONS=true`, the
watchdog invokes `operations_suite.run_cycle` using the **same logical business
date** as the observation. The default is disabled, preserving the previous
runtime behavior. No additional daemon or service port is required.

1. Read the watchdog evidence and host measurements; persist a local telemetry
   sample and evaluate alert transitions.
2. Require a current watchdog observation with exact business date, current
   publication freshness and matching revision. Verify the retained artifact
   against the publication evidence before doing financial operations.
3. Synchronize exception cases using stable obligation IDs and versioned policies.
   Independently analyze the verified publication against available history.
4. Check SLA escalation for existing cases through the logical business date.
   A stale publication cannot create or resolve cases; existing cases can still
   become overdue.
5. Summarize telemetry, case counts, anomaly assessments, RCA attempts, recovery
   plans and the first 20 pending monitor-export batches.
6. Write aggregate JSON and a self-contained HTML report. Each stage records its
   own outcome; a failed analysis does not fail the financial DAG. Missing data
   is not evidence of good health.

A nonblocking local lock prevents concurrent coordinator cycles. The operations
directory is private (0700), generated reports and coordinator-managed SQLite
stores are private (0600). Reports are replaced atomically per file, not as a
two-file transaction; the generated timestamp identifies each snapshot.
The report contains no raw records, credentials, obligation identifiers or
external scripts. This is not a substitute for server-side role-based access
control; the local user and filesystem administrator are the trust boundary.

## Run safely

From the repository root:

```sh
make ops-preview DATE=2026-12-29
open data/operations/2026-12-29-historical-preview.html
```

Preview reads the retained financial snapshot and only writes the report and
lock files. It does not synchronize cases, persist telemetry/anomaly reports,
or escalate SLAs. Historical mode explicitly permits inspecting a retained
publication when no current watchdog heartbeat exists. It cannot certify live
health. Historical and preview filenames are separate from the normal live
report. Normal live cycles require exact-date evidence and write
`data/operations/YYYY-MM-DD.html`.

To opt in at the next normal stack start, set
`MEC360_ENABLE_OPERATIONS=true` in the private `.env`; retain current settings
and use `make start`. Disabling the flag stops future integrated cycles, not
existing financial operations or stored reports. The older individual commands
remain available. The recovery planner still requires explicit operator action;
the coordinator never executes a plan or triggers a DAG.

## Release gate

```sh
make release-check
```

Runs the existing lint, format and deterministic tests, compares the installed
MEC360 dependency closure to `requirements-lab.lock`. Dashboard SQL tests run
in the deterministic suite; the separate BigQuery dry-run validator requires
cloud access and billing safety verification, so it is not part of this offline gate. The lock is an observed platform-specific
snapshot of the direct and transitive dependencies for base, cloud, Spark and
development extras, not a fresh dependency resolution or hashed supply-chain
lock. Airflow is deliberately separate. Regenerate only after reviewing
dependency changes:

```sh
.venv/bin/python scripts/lock_runtime.py
```

## Before actual business deployment

- Build clean, isolated runtime and Airflow environments with reviewed,
  hash-verified platform-specific lockfiles and vulnerability scans.
- Configure separate service identities, least-privilege IAM, managed secrets,
  TLS, authenticated dashboards, and independently enforced approval roles.
- Establish alert recipients and escalation schedules outside this host;
  independently monitor the watchdog itself.
- Establish RPO/RTO, backup schedules, tested restores, retention policies,
  capacity benchmarks and a staged deployment/rollback pipeline.
- Validate real GCP monitoring/export and the full live Airflow–BigQuery–Metabase
  path in a designated non-production environment; complete load and recovery
  drills before enabling production financial workloads.

This release is a local lab implementation, not a claim that these external
production services have been provisioned or validated.
