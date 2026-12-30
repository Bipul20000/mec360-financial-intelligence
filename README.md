# MEC360 2.0 — Pipeline & Financial Intelligence

A production-inspired, synthetic financial reconciliation and observability lab.
MEC360 detects mismatches between expected financial obligations, invoices/credit
notes and ledger postings, publishes verified results to BigQuery, and provides
evidence-grounded Gemini RCA for financial and technical incidents.

**Scope:** not an implementation of Flipkart's actual systems, business rules,
data, or GST compliance. No real financial or personal data is used.

## What it does

- Generates deterministic, paginated source snapshots with split shipments,
  refunds, cancellations, missing/duplicate documents and late corrections.
- Executes a date-aware Airflow DAG through Bronze JSON, Spark Silver Parquet,
  Gold reconciliation and verified BigQuery publication.
- Retains immutable revisions; validates exact remote row content before creating
  a publication commit marker. Business exceptions remain results, not failed jobs.
- Independently monitors Airflow tasks, retries, native log diagnostics, publication
  freshness and monitoring heartbeat. Persists evidence and lineage in SQLite and
  exports it to BigQuery through an independently retryable outbox.
- Produces structured Gemini investigations with cited evidence, fix locations,
  suggested owners, actions, validation criteria and uncertainty. Advice only;
  the model cannot modify financial records, code or Airflow state.
- Serves a Metabase dashboard and a dedicated employee workspace with case investigation, evidence, independent review, and deterministic analyst assistance.

## Quick start — clone and run offline

No Google Cloud account, API key, Java, Docker or Airflow is required for the
offline reconciliation demonstration and test suite. Use Python 3.13 (the lab
was tested on 3.13; Python 3.12+ is declared in the package metadata).

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -e '.[dev,cloud]' -c requirements-lab.lock
make test
.venv/bin/python -m mec360.cli --embedded --date 2026-12-28 --orders 100
```

The last command creates synthetic orders, obligations, invoices and ledger
postings, reconciles them and persists the findings in local SQLite under
`data/`. It deliberately does not claim to be a verified BigQuery publication.
Run again with `--revision 2` to see late corrections.

For the complete Spark/Airflow/BigQuery/Metabase lab, follow
[the first-time setup guide](docs/deployment.md). For the employee portal,
see [the product workspace](docs/product-workspace.md); it can start offline,
but its case list requires retained verified publication evidence.

## Quick start (already configured lab)

Leave Docker Desktop running. Stop any previously foreground-launched Airflow or
monitor process before switching to the supervisor.

```sh
make start
make status
make logs SERVICE=monitor
make stop
```

- Employee workspace: http://127.0.0.1:8095 (run `make product` in another terminal; see [product guide](docs/product-workspace.md)).
- Airflow: http://127.0.0.1:8088
- Metabase: http://127.0.0.1:3001 (open MEC360 2.0 dashboard)
- `make test`: lint, format check and deterministic tests.
- `make dashboard`: dry-run dashboard SQL and upgrade saved questions in place.
- `make config`: redacted runtime settings.
- `make restart`: stop then restart, retaining all persistent data.

The unpaused DAG schedules T-1 at 04:00 Asia/Kolkata; keep the host awake and the
services running. The local supervisor restarts exited processes; unhealthy
running components are reported rather than forcibly restarted. It does not
auto-launch after laptop reboot or login.

## First-time setup

Follow [deployment](docs/deployment.md) for Python 3.12+ (tested 3.13), JDK 17,
PySpark, Airflow 3.2.1, Docker Desktop, Metabase v0.65.10, Google Cloud ADC and
your own billing-disabled BigQuery Sandbox project. Direct dependencies are pinned
in `pyproject.toml`, and `requirements-lab.lock` records the installed Darwin ARM64
dependency closure (not a universal or hashed production lock). Copy `.env.example` to a private `.env` (mode 0600) only if missing.
Configure your BigQuery project ID, Airflow credentials, Metabase connection ID
and optional Gemini key/model locally. Never put these in source or SQL examples.

**Never link billing for the lab.** The BigQuery adapter refuses writes when
billing is enabled or unverifiable; Gemini usage is separately constrained by
the configured model, API plan and local daily budget. Never share secrets.

The existing bootstrap is explicit and does not run as part of `make start`:

```sh
bash scripts/run_lab.sh 2026-12-28 1
bash scripts/run_lab.sh 2026-12-28 2
```

Use explicit business dates and revisions. Do not overwrite existing committed
snapshots. New Gold data is stored in Parquet locally, then uploaded using
explicit BigQuery JSON load schema to preserve repeated exception-code fields.

## Automated quality checks

`make test` runs Ruff lint, formatting and Pytest. GitHub Actions runs the
same offline checks, dependency consistency, frontend/shell syntax and a
synthetic reconciliation smoke test on pushes and pull requests. It does not
deploy anything, access cloud accounts or use production data.

On the original complete lab environment, `make release-check` also compares
the installed dependency snapshot; its platform header is intentionally
specific to that environment. See [repository release checklist](docs/github-release.md)
for secret checks, excluded artifacts and initial Git setup.

## Repository map

| Path | Responsibility |
| --- | --- |
| `src/mec360/synthetic.py`, `api.py`, `ingest.py` | Source simulation and reliable extraction |
| `models.py`, `reconcile.py`, `quality.py` | Typed contracts and versioned business policy |
| `silver.py`, `lake.py`, `batch.py`, `cloud.py` | Medallion pipeline and verified cloud serving |
| `observability.py`, `lineage.py`, `operations.py` | Evidence, record lineage, local outbox |
| `watchdog.py`, `airflow_diagnostics.py`, `monitoring_cloud.py` | Independent monitoring and export |
| `rca.py`, `config.py` | Validated Gemini reports and private configuration |
| `dags/mec360_daily.py` | Daily Airflow DAG and guarded fault injection |
| `scripts/build_dashboard.py` | Managed Metabase questions and layout |
| `scripts/live_regression.py`, `diagnose_publication.py` | Live acceptance and uncommitted snapshot diagnosis |
| `scripts/stack.py`, `Makefile`, `compose.yaml` | Local lifecycle management |
| `tests/` | Deterministic regression tests |

## Project documentation

- [Complete knowledge transfer guide (seven-day learning plan)](docs/KNOWLEDGE_TRANSFER_GUIDE.md)
- [System architecture and engineering design](docs/architecture.md)
- [End-to-end demonstration guide](docs/demo.md)
- [Validation and live regression record](docs/validation.md)
- [Operational monitoring, lineage and RCA](docs/observability.md)
- [Enterprise telemetry and optional GCP export](docs/enterprise-monitoring.md)
- [Financial exception case management](docs/financial-case-management.md)
- [Statistical anomaly detection](docs/statistical-anomaly-detection.md)
- [Controlled recovery operations](docs/controlled-remediation.md)
- [Integrated operations and release readiness](docs/integrated-operations.md)
- [Metabase analyst workspace and operation guide](docs/analyst-workspace.md)
- [Deterministic diagnostic rules and offline runbooks](docs/deterministic-diagnostics.md)
- [Employee workspace](docs/product-workspace.md)
- [GitHub release checklist](docs/github-release.md)
- [Host deployment](docs/deployment.md)
- [Local service runbook](docs/local-operations.md)
- [Engineering standards](AGENTS.md)

## Status

The financial pipeline, live AI investigations, controlled Silver failure,
warehouse schema repair, recovery publication and incident supersession were
demonstrated on the configured local/cloud lab. Managed startup has been
confirmed with healthy Airflow and Metabase and current monitor heartbeat.
The integrated operations layer is opt-in; see the release readiness guide.
Run `make release-check` for the current validation result.

Production HA, external alerts, automatic boot/login startup, real-source
contracts, long-term cloud retention, access-control audit, load benchmarks,
production CD and real financial approval workflows remain future work. Offline CI is configured.
