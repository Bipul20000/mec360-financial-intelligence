# MEC360 2.0: observability and evidence-grounded RCA

This is a synthetic financial reconciliation lab, not Flipkart's production system.
The operational evidence layer does not change financial obligation grain, INR paise,
reconciliation rules, immutable financial artifacts or publication semantics.

## Phase 2: structured operational evidence (implemented locally)

The same **execution ID** links each task attempt. This differs from the financial
`run_id`, which is a deterministic identity for a successfully published reconciliation
snapshot. A replay can have a new execution ID while publishing the same financial run.
Each evidence event gets its own ID so attempts and repeated observations remain auditable.

- Local CLI and batch `all` generate an execution UUID unless explicitly supplied.
- Airflow derives a stable UUID from the DAG ID and DAG run ID, passing that UUID
  and the current task attempt into each subprocess. Individual manual batch stages
  must explicitly reuse `--execution-id` to correlate them.
- A source batch identity is the deterministic source snapshot ID plus source name.
- Individual HTTP attempts have unique request IDs, also passed to the synthetic API.
- SQLite evidence is independent of the financial warehouse, so recorded events
  survive upstream technical failures. Each insert is transactional.
- JSON event messages are also emitted to the application log. Source-side API events
  are emitted to Uvicorn logs, not yet ingested into the SQLite evidence store.
- Events include selected safe diagnostic fields, not raw HTTP bodies, credentials,
  full exception messages or rejected financial records. Durations use a monotonic
  clock; timestamps are operational UTC, never a selector for financial records.

| Stage | Evidence currently emitted |
| --- | --- |
| API | Request and execution IDs, route template, HTTP result, duration in server logs |
| Ingestion | HTTP attempts, endpoint, request ID, page offset/limit, status, retry and duration; per-source completed counts and batch ID |
| Bronze | Artifact name, byte size, stage status |
| Silver | Spark application ID (new transform), replay observation, source row counts and stage status |
| Quality | Reconciliation completion, obligation and business exception counts |
| Gold | Artifact name, size and stage status |
| BigQuery | Load job ID when submitted, successful output count, final table ID and stage status |
| Airflow | Shared execution UUID and task attempt passed to batch; no task-state collector yet |

A business exception is not a technical failure: successful reconciliation may publish
nonzero exception counts. A failed stage re-raises the original exception and blocks
downstream execution. If a process is forcibly terminated, its last event may be STARTED;
future Airflow state collection must identify interrupted attempts. A telemetry write
failure blocks the operation when encountered; evidence and financial writes are not one
distributed transaction, so a terminal-event failure may occur after financial publication.

## Run a local, cloud-free demonstration

From the project directory:

```sh
.venv/bin/python -m mec360.cli --embedded --date 2026-12-28 --orders 100 \
  --database data/observability-demo-financial.db
```

The default evidence location is `data/observability.db`. Set `--evidence-db`
to use a separate database. The financial database used in this demonstration is separate
from the project's normal database. The summary prints the execution ID and financial run ID.

Inspect collected evidence (substitute the printed execution UUID):

```sh
sqlite3 -header -column data/observability.db \
  "SELECT layer,event,status,attempt,duration_ms,error_type
   FROM evidence
   WHERE execution_id='YOUR-EXECUTION-UUID'
   ORDER BY rowid;"
```

The evidence table is local operational storage, not a BigQuery table. Structured
events can later be collected into the existing BigQuery dataset **mec360**, rather
than the illustrative dataset name in the design proposal.

## Phase 4: obligation-level lineage (implemented locally)

The new `mec360.lineage` module creates five local tables in the existing operational
evidence database. No financial table schema or reconciliation rule was changed.

| Table | Grain |
| --- | --- |
| lineage_executions | Execution UUID, date, revision and canonical snapshot fingerprint |
| lineage_pages | Extraction attempt, source and page offset; request ID and batch ID |
| lineage_records | Extraction attempt, source and unique record ID; obligation/order references and record fingerprint |
| lineage_stages | Execution, stage and attempt; snapshot fingerprint, artifact reference and optional file SHA-256 |
| lineage_findings | Execution, stage, attempt and financial obligation ID; complete finding, including all codes |

Extraction publishes lineage only after the complete typed snapshot and page cardinality
are validated, and rejects duplicate source identities. Technical failures retain HTTP
operational events but do not create a partially validated source lineage. Extraction
attempts remain distinct, including their original client request IDs. Individual page
response bodies are not archived: Bronze stores the typed extracted snapshot, and record
hashes describe normalized typed records rather than exact HTTP response bytes.

The canonical content digest is independent of source row ordering; the existing
financial input digest remains unchanged and order-sensitive. An execution UUID cannot
be rebound to a different logical date, revision or content. Failed retries require an
incremented attempt; replaying a new execution generates a new UUID. The stage checkpoint
is an observed artifact/validation, not an orchestrator terminal state. A missing
checkpoint means the layer was not observed for that execution, not necessarily that
the layer failed. The reported source attempt defaults to the latest fully captured
extraction; use `--source-attempt` to investigate specific retries. All checkpoints
within one execution must agree on content, but this does not assert an exact causal edge
between content-equivalent retries.

Gold and BigQuery batch publication record local finding checkpoints. Before contacting
BigQuery, the batch adapter verifies the existing Gold artifact by re-deriving it from
Silver, preventing stale or tampered local output from being uploaded. The remote
checkpoint references the verified BigQuery table ID and expected local findings, not a
per-row remote readback or remote file hash. The existing BigQuery verification and
billing guard still apply. Fresh Spark, actual BigQuery publication, and Airflow
orchestration were not exercised during this milestone.

A trace selects a particular execution and obligation, not merely an order. It includes
the parent order when observed, exact obligation/invoice/posting identities and source
page request IDs, validated source coverage, stage checkpoints and all finding codes.
Foreign-obligation invoices referenced by postings are listed separately; records from
split shipments/refunds are not multiplied or aggregated through joins. Absence is
only asserted against the fully validated source snapshot, not a failed or unobserved
extraction. It does not prove why a source record was absent in the upstream system.

### Run a local lineage demo

Use the existing Silver artifacts (if the population matches) or run a new Spark
transformation. The `local` batch mode runs ingestion, Bronze, Silver, quality
and Gold but never calls BigQuery; `--embedded` uses the in-process synthetic API.

```sh
.venv/bin/python -m mec360.batch local --embedded --date 2026-12-28 --orders 1000
```

Use the execution UUID printed by that command to trace the known synthetic missing
invoice:

```sh
.venv/bin/python -m mec360.lineage --execution-id YOUR-EXECUTION-UUID \
  --obligation-id ORD-20261228-000037-1
```

The smaller SQLite-only development path also writes source, quality and SQLite
lineage. It does not claim the Bronze/Silver/Gold/BigQuery layers were run.
The lab keeps full identity-level lineage for the small synthetic workload; a
production system requires bounded storage/retention, scalable entity indexes,
selective capture, and monitoring warehouse export.

## Required architecture: independent monitoring and failure RCA

The financial data plane, operational monitoring plane and RCA workflow must have
separate success criteria and failure domains. These are **required acceptance criteria**. Control-plane adapters are implemented
and locally tested with mocks; live service deployment is still pending.

1. **Financial pipeline (Airflow):** process an explicit business date and revision,
   validate and publish atomically. Retain the last successfully published snapshot.
   The existence of a Gold file or BigQuery snapshot table alone is not publication
   success: a durable verified publication/commit record must gate the serving view.
   Retain immutable history and never expose a partially published revision.
2. **Independent monitoring:** collect structured events and reconcile them against
   actual orchestrator/task states, publication records and expected scheduled runs.
   Run the watchdog outside Airflow's own scheduler/process so an Airflow outage or
   missing scheduled execution can still be detected. Monitor its own heartbeat and
   export lag. Retain evidence locally if BigQuery is temporarily unavailable, and
   replay the monitoring export idempotently after recovery. Do not represent a stale
   or unreachable monitoring warehouse as healthy; show last observation time and
   UNKNOWN/STALE where current health cannot be confirmed.
3. **RCA workflow:** trigger technical investigations for exhausted retries, interrupted
   attempts, missing executions and publication failures, even if no current Gold
   exists; separately trigger financial investigations for published exceptions.
   Use bounded evidence from available layers and prior successful snapshots, identify
   missing/skipped/unobserved layers explicitly, and distinguish source absence from
   extraction failure. Deduplicate by target execution or missed schedule slot,
   incident kind and evidence version; retain historical reports and mark superseded
   investigations on recovery. RCA failure must not suppress incident detection;
   RCA success must not change a failed financial DAG to successful.

The watchdog may be a lightweight host-side scheduler/service in this lab; do not add
another heavyweight local service stack. It must be testable separately from Airflow.
A single host or shared BigQuery outage can affect both pipelines, so no absolute
availability guarantee is assumed. Keep the billing-disabled guard and local-only
service binding; monitor and RCA operation must not enable cloud billing.

### Dashboard serving contract

Metabase must show distinct values for the expected business date (from the explicit
schedule/business calendar), latest attempted execution/business date, latest verified
published business date/revision, financial result freshness, monitoring observation
time/age, and RCA status. Keep the existing T-1 schedule at 04:00 Asia/Kolkata unless
changed explicitly. Configure a publication deadline/grace period separately from
the schedule. Wall-clock timestamps are for operational freshness and missed-run
detection, not for selecting financial source records.

- If the next scheduled run has failed or missed its publication deadline, continue
  displaying the last verified financial snapshot with its date and a stale-data
  warning. Do not mix latest telemetry with previous financial metrics as if both
  described the same execution or date.
- While a run is still within its allowed processing window, show RUNNING/PENDING
  and the last published date rather than immediately claiming a failure.
- If no successful publication exists, show unavailable/no validated results, not
  zero financial exceptions.
- If a publication succeeds but telemetry export fails, reconcile against the durable
  publication record; distinguish publication status from monitoring health.
- Display RCA state independently (pending, successful, unavailable/failed,
  superseded) with the investigation's execution or missed schedule identity,
  evidence timestamp, and confidence/unknowns.

### Mandatory end-to-end acceptance scenarios (live verification pending)

| Scenario | Financial serving result | Monitoring and RCA result |
| --- | --- | --- |
| Healthy daily run | Latest validated date/revision served | Healthy run, investigate business exceptions separately |
| API extraction fails or retries exhausted | Last successful snapshot retained | Technical RCA from HTTP and task evidence; no false missing invoices |
| Silver fails after Bronze succeeds | Last successful snapshot retained | Failed Silver, available Bronze, skipped/unobserved Gold; technical RCA |
| Gold validation fails | Last successful snapshot retained | Quality failure with evidence; no invalid publication |
| BigQuery load/commit fails after Gold exists | Last verified publication retained | Publication failure, retry/export evidence; local Gold is not proof of remote publication |
| First run fails | Financial results unavailable | Technical incident visible; no zero/healthy claim |
| Airflow scheduler unavailable or expected run missing | Last verified publication retained | External watchdog detects missing execution/unreachable scheduler; technical RCA can execute independently |
| Worker killed/timeout with last event STARTED | Last verified publication retained unless commit proven | Reconcile actual task state; identify interrupted or unknown attempt |
| Evidence export or monitoring warehouse unavailable | Financial publication state based on durable commit, not telemetry alone | Durable local evidence, idempotent catch-up, stale/UNKNOWN monitoring status |
| Gemini API unavailable | Financial data and execution status unchanged | Incident remains visible; RCA pending/failed and retryable |
| Retry/backfill/recovery succeeds | Publish only a validated eligible revision; never regress latest date | Preserve prior failures; resolve/supersede incident without duplicate RCA reports |
| Financial exceptions in a successful run | Fresh data including all valid exceptions | Healthy pipeline; distinct obligation-level business investigation |

Exercise these scenarios with deterministic mocks and controlled faults first. Then verify
actual Airflow, BigQuery Sandbox and Metabase behavior on the host. This matrix is a
handoff gate for the monitoring warehouse, evidence collector, RCA integration,
dashboard and end-to-end evaluation milestones.

## Roadmap

| Phase | Status | Deliverable |
| --- | --- | --- |
| 1. Gemini configuration | Not verified | Environment-only credential setup and explicit quota/cost guard |
| 2. Central logging | Implemented locally | Shared event contract, local evidence store, HTTP and stage events, tests |
| 3. Deep instrumentation | Started | Server log collection, Spark event metrics, named DQ checks, BigQuery and Airflow job history |
| 4. Lineage | Implemented locally | Record-to-page mapping, immutable attempt checkpoints, stable content fingerprint, targeted obligation tracing |
| 5. Monitoring warehouse | Adapter implemented; live pending | Independent operational export, verified publication markers, Sandbox-compatible tables/views and freshness contracts |
| 6. Evidence collector | Implemented locally | Bounded execution/obligation investigations, including interrupted and missing runs |
| 7. Gemini RCA | Adapter implemented; live pending | Structured grounded output with verified evidence IDs, unknowns and no autonomous repairs |
| 8. Independent monitoring and RCA orchestration | Implemented locally; live pending | External watchdog, failure and business investigations, durable replay, preserve original task/DAG failures |
| 9. Metabase | V2 provisioner implemented; live pending | Independent financial freshness, pipeline health, monitoring age and RCA state |
| 10. Scenario evaluation | Mock tests implemented; live pending | Mandatory failure/recovery matrix above, fault injection and RCA grounding evaluation |

The existing Bronze implementation uses immutable JSON, not Parquet. Existing
reconciliation runs in Python after Spark Silver; Gold Parquet is published to BigQuery.
Neither technology is migrated just to match the proposed diagram. Test local telemetry
first, then validate actual Spark, Airflow, BigQuery and Metabase integration separately
on the host with the billing-disabled guard intact.

## Verification

```sh
.venv/bin/python -m ruff check .
.venv/bin/python -m ruff format --check .
.venv/bin/python -m pytest
```

See [host deployment and acceptance walkthrough](deployment.md) for the implementation and remaining live checks.

### Controlled live regression (synthetic data only)

The regression driver requires an existing verified historical publication and the
next unpublished, already-ended business date. It records the historical commit
markers under `data/regression/`. It does not delete or alter any published
snapshot. Airflow must be running, unpaused and have parsed the `regression-v1`
DAG tag. Keep billing disabled. Choose a window clear of the normal 04:00 IST
schedule to avoid a scheduled run competing with the experiment.

Example for latest publication 2026-12-28, before the 2026-12-30 04:00 IST slot:

1. Stop the existing monitor (Ctrl-C) and start
   `bash scripts/start_monitor.sh --date 2026-12-29 --interval 60`.
2. From another terminal run
   `.venv/bin/python scripts/live_regression.py fail --date 2026-12-29`.
3. After the monitor sees the failure, run
   `.venv/bin/python scripts/live_regression.py check-failure --date 2026-12-29`.
   Expect Silver failed, Gold and publish upstream_failed, native log evidence,
   unchanged warehouse markers, FAILED / STALE, and completed technical RCA
   with acknowledged cloud export. Verify Metabase still shows the old financial
   publication while operational status shows the failed run.
4. Run `.venv/bin/python scripts/live_regression.py recover --date 2026-12-29`.
   This is a new run, without the fault, not an overwrite of the previous day.
   If Gemini is unavailable, `--allow-incomplete-rca` permits financial recovery
   while leaving the RCA test explicitly incomplete.
5. Run `.venv/bin/python scripts/live_regression.py check-recovery --date 2026-12-29`
   after publication. Expect all four tasks successful, historical markers
   preserved, new revision 1 committed by the recovery execution, SUCCESS /
   CURRENT, and technical incident superseded. Verify the dashboard visually.
6. Stop the date-pinned monitor and resume `bash scripts/start_monitor.sh` at
   or after the 04:00 IST slot (before that slot the normal expected date remains
   2026-12-28).

A failed or quota-limited model response is not proof of a failed financial
pipeline; the driver reports partial validation separately. The fault is an
explicit no-retry synthetic test, not a real transformation defect.
