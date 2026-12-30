# MEC360 2.0 — Complete Knowledge Transfer Guide
## From zero knowledge to understanding the entire system

**Audience:** a new engineer or analyst who has never worked with financial reconciliation, data engineering, Airflow, cloud warehouses, or RCA. Basic programming helps but no previous data-engineering experience is assumed.

**Reading time:** a week of guided learning, approximately 2–4 hours per day including exercises. The opening conceptual map is the short version; the rest is a deep reference to revisit as needed. The guide describes the implementation in this repository, updated 30 December 2026, after the hybrid employee workspace upgrade. It is not a description of a company's proprietary production systems.

**Goal:** after reading and exercising this guide, you should be able to explain the business problem, trace a single record from its source through all layers, understand why publication is protected, investigate a failed task using monitoring evidence, explain what Gemini does and does not do, operate the employee workspace and Metabase, maintain the stack, and explain how we tested it.

> Two important boundaries: MEC360 uses **synthetic data and simulated financial rules**. It is not real Flipkart data, tax compliance, a real accounting close, or an autonomous finance platform. It is a production-inspired engineering demonstration. BigQuery and the Gemini API are real external services; the orchestration, source API, Spark, monitoring, BI and employee portal run locally.

---

## Navigation

- [Start here: conceptual map](#start-here--the-mental-model-read-this-before-opening-the-code)
- [Seven-day learning plan](#learning-roadmap)
- [Day 1: business problem and system architecture](#day-1--why-we-built-mec360)
- [Day 2: source datasets, APIs and extraction](#day-2--synthetic-data-api-contracts-and-ingestion)
- [Day 3: medallion pipeline and BigQuery](#day-3--silver-gold-and-bigquery)
- [Day 4: orchestration, telemetry and lineage](#day-4--airflow-telemetry-monitoring-and-record-lineage)
- [Day 5: RCA and original Metabase](#day-5--what-gemini-does-what-it-cannot-do-and-how-metabase-serves-analysts)
- [Chapter 14A: the complete employee product](#14a-the-operational-and-employee-layer--from-a-finding-to-a-resolved-case)
- [Day 6: validation, running and recovery](#day-6--testing-recovery-and-operating-the-system)
- [Day 7: complete file map and handover](#day-7--reading-and-owning-the-project)
- [Decision log](#19-decision-log-why-we-built-it-this-way)
- [Glossary](#204-essential-glossary)

---

# Start here — the mental model (read this before opening the code)

MEC360 is **one product with three cooperating workflows**, not a collection of unrelated scripts.
It detects financial discrepancies, proves that its results are trustworthy, and helps
people resolve the remaining exceptions. It is not an ERP or a replacement for billing/accounting.

## Zero-to-one explanation

Imagine three departments recording the same sale: the order system says ₹1,000 is owed;
billing issues an invoice for ₹1,000; accounting records a posting of ₹1,000. A reconciliation
checks the independent records. If billing instead issues ₹1,100, MEC360 reports a ₹100
difference; it does not decide that billing should automatically change its invoice.
If the invoice is absent, that is not a zero invoice. If the source API only returns half its
pages, that is not a legitimate financial exception: the pipeline cannot prove completeness
and must stop rather than publish misleading results.

One order can contain several shipments and refunds. The fundamental financial unit is the
**obligation**, not the order, invoice, or case. Every later component uses the stable
obligation identity or a clearly identified execution. Amounts are signed integer INR paise.

## The map: facts, evidence, and employee decisions

```mermaid
flowchart TB
  subgraph FACTS["1 · Financial facts — scheduled batch"]
    A["Synthetic order, obligation, invoice, ledger APIs"] --> B["Bronze: exact source snapshots"]
    B --> C["Silver: typed Spark tables"]
    C --> D["Gold: Python reconciliation + quality controls"]
    D --> E["BigQuery: load, compare exact rows, commit"]
  end
  subgraph EVIDENCE["2 · Operational evidence — independent watchdog"]
    F["Airflow task state and native logs"] --> G["Watchdog: date, health, freshness"]
    H["Local SQLite events, checkpoints and lineage"] --> G
    E --> G
    G --> I["Rule-based triage; Gemini for eligible complex RCA"]
    G --> J["Telemetry, alerts, anomalies, operations cycle"]
    I --> K["Durable monitoring outbox + BigQuery views"]
  end
  subgraph DECISIONS["3 · Employee workflow"]
    J --> L["Verified local case synchronization"]
    L --> M["Case store: assignment, SLA, state, audit"]
    M --> N["Employee portal: investigate, submit, independent review"]
    M --> O["Optional PostgreSQL analyst mirror"]
    E --> P["Metabase: analytics and existing dashboard"]
    K --> P
    O --> P
    N -. human source correction and controlled replay .-> A
  end
  D -. events and lineage .-> H
  B -. evidence .-> H
  C -. evidence .-> H
  I -. retained assessments .-> N
```

This is a **conceptual** diagram. The portal does not write to the source API; the dashed
return arrow is a human/source-owner process followed by an explicit pipeline replay.
Airflow orchestrates the four financial stages; it does not execute the watchdog, the
employee portal or the BI queries. The supervisor starts Airflow, watchdog and Metabase,
not the employee portal. The original BigQuery dashboard, optional PostgreSQL mirror and
portal are separate presentation paths, not three financial calculations.

## Think of the system as six layers

| Layer | Question it answers | Inputs → outputs | Main code |
|---|---|---|---|
| 1. Source and ingestion | Did we obtain complete source records? | API pages → immutable Bronze | models, synthetic, api, ingest, lake |
| 2. Transformation | Are records consistently typed? | Bronze → Silver Parquet | silver |
| 3. Financial controls | What disagrees? Can totals be trusted? | Silver → Gold findings and quality checks → verified BigQuery | reconcile, quality, cloud, batch |
| 4. Orchestration and evidence | Did the pipeline actually run and publish? | Tasks, events, lineage, remote markers → watchdog observations | DAG, observability, lineage, operations, watchdog, airflow_diagnostics, monitoring_cloud |
| 5. Operational intelligence | What needs attention, why, and who owns it? | Evidence → triage, RCA, alert state, statistical signals, cases, reports | diagnostic_rules, rca_routing, rca, telemetry, anomalies, cases, operations_suite |
| 6. Employee tools | What should a person see or do? | Published facts and local case records → analytics, case action, audit | Metabase builders, analyst_bridge, product, product_data, product_auth, product_web |

Cross-cutting: config, secrets boundaries, runtime supervision and tests. An optional
controlled-recovery module is separate from the automated pipeline. A layer can fail without
all other layers being allowed to claim success: e.g. a Gemini outage does not erase Gold.

## Four questions that must never be confused

| Question | Authority | Example response |
|---|---|---|
| Are source amounts correct relative to the rules? | Gold findings | MISSING_INVOICE |
| Has a particular dataset been published and verified? | Commit marker and artifact / row evidence | Revision 1 verified |
| Is the scheduled system currently healthy? | Current watchdog, Airflow and freshness evidence | SUCCESS, CURRENT; or UNKNOWN |
| Has a person resolved and approved the discrepancy? | Versioned case and audit history | OPEN / AWAITING_VERIFICATION / CLOSED |

A successful pipeline can publish 106 exceptions. A historical successful publication may
coexist with a current failed run. A completed RCA is advice, not approval. A case can
remain OPEN even if current pipeline health is good. A dashboard with no rows is not proof
of zero exceptions, and a stale watchdog is never evidence of current health.

## What is the source of truth?

| Information | Authority | Where displayed |
|---|---|---|
| Raw received snapshot | Bronze artifact, keyed by date/revision | Trace and engineering tools |
| Validated inputs | Silver artifacts | Trace and engineering tools |
| Reconciliation result | Gold + verified publication contract | BigQuery financial views, Metabase, verified local case source |
| Task attempt and log | Airflow metadata/logs; sanitized summaries saved locally | Airflow, operational dashboard |
| Structured evidence & RCA | observability.db; exported monitoring shards are a mirror | Metabase, portal |
| Exception work state | financial_cases.db | Portal, optional analyst mirror |
| Metrics & alert transitions | enterprise_telemetry.db | Operations snapshot and mirror |
| Statistical results | anomaly_reports.db | Operations snapshot and mirror |
| Controlled recovery approval | remediation.db (when initialized) | Operations summary, CLI |
| Portal identities and sessions | data/product/auth.db | Portal only |

SQLite is a file database; it is not a replacement for BigQuery. BigQuery holds analytical
data and committed results; the employee portal reads retained local evidence, not a live
BigQuery query for each button. PostgreSQL stores Metabase metadata and, if explicitly
bootstrapped, a **separate** analyst operational mirror. Refreshing a dashboard does not
run the financial pipeline. Refreshing/synchronizing cases does not rewrite a financial record.

## What do we open as an employee?

| Interface | Primary audience | Use it to | Do not use it to |
|---|---|---|---|
| MEC360 portal — http://127.0.0.1:8095 | Analysts, reviewers, managers, engineers | Work on cases, inspect evidence, review, audit, guided questions | Edit invoice, ledger or Gold |
| Metabase — http://127.0.0.1:3001 | Analysts and managers | Explore KPIs, trends, filters, SQL; original four tabs and optional seven dashboards | Run or repair Airflow |
| Airflow — http://127.0.0.1:8088 | Data engineers | View schedule/task attempts/logs; controlled runs | Approve finance cases |
| Operations HTML | Engineers/managers | Inspect generated health, alert, anomaly and case snapshot | Assume it updates in the browser or proves current health |
| CLI / Make | Maintainers | Launch, inspect, validate, deliberately replay or recover | Routine analyst case work |

The employee portal is the primary action surface. The older Metabase queue/CLI remain
local lab workflows, not equivalent security boundaries; do not treat them as independent
review enforcement. In a real deployment they must be uniformly authorized or disabled.

## Automation map: who does what?

| Stage | Trigger | Execution today | A human still does |
|---|---|---|---|
| Daily financial batch | 04:00 IST, T-1, when unpaused and running | Automatic four stages, bounded retries | Setup, review unfamiliar failures |
| Historical reprocessing / new correction revision | Explicit dated run | Pipeline automatic after trigger | Decide and trigger affected revision; no late-arrival scheduler |
| Monitoring | Default configured 300-second poll | Read Airflow/commit evidence, save alerts and RCA/export | Investigate unresolved incidents |
| Operations cycle | Watchdog poll if enabled and exact-date live publication gate passes | Case import, SLA evaluation, anomaly analysis, snapshots | Review, source correction; no automatic recovery executor |
| Financial investigation | Case created or opened | Rule suggestion, bounded Gemini reports, evidence | Confirm actual cause, contact source owner |
| Verification | Newer verified revision after source correction | Case can become ready to close; reopen on recurrence | Submit/request review, independent approval |
| Technical recovery | Exited process, retryable task, pending outbox | Bounded restarts/retries | Diagnose unhealthy running services, deliberate repairs |
| Notifications | Local alerts | Persistent alert/escalation records | External email/Slack/on-call delivery not implemented |
| Deployment | Local commands | Supervisor manages configured local services | Boot, portal launch, cloud/IAM/CI/CD/backup/scale |

The automated steps are not an estimate of time saved. On the inspected retained business
date 2026-12-29 (revision 1), 1,130 obligations were checked, 1,024 had no detected
exception (90.62% of obligations), 106 exception cases remained OPEN, and 72 were HIGH.
That is not an order match rate or a claimed financial loss. It measures detection, not
resolution. The sample is synthetic and not a production performance benchmark.

## How to read this document without getting lost

Start with the six-layer table above. Read Chapters 1–3 for business concepts, Chapters 4–8
for the financial path, Chapters 9–12 for the evidence path, then Chapters 13–14 for the
employee path. Chapter 14A is a complete operational/product walkthrough, including the
newer modules. Chapters 15–17 show testing and how to run it; Chapters 18–21 are reference,
decisions and completion criteria. Do not try to read every source file on the first day.
If a specific feature is confusing, the file map in Chapter 18 is the index.

---

# Learning roadmap

| Day | Focus | Read / investigate | Outcome |
|---|---|---|---|
| 1 | Business fundamentals | Chapters 1–3 | Explain obligations, invoices, ledger, exceptions and the two pipelines. |
| 2 | Source and extraction | Chapters 4–5 | Explain contracts, pagination, deterministic revisions and Bronze. |
| 3 | Data engineering and financial algorithms | Chapters 6–8 | Trace Silver, Gold and verified BigQuery publication. |
| 4 | Orchestration and system monitoring | Chapters 9–11 | Explain scheduling, retries, native logs, event storage and lineage. |
| 5 | Intelligence and product workflow | Chapters 12–14A | Explain rules-first RCA, alerting, case lifecycle, portal and Metabase. |
| 6 | Reliability and operations | Chapters 15–17 | Explain test design, real regression, repair and service management. |
| 7 | Code walkthrough and handover | Chapters 18–21 | Locate every file, demonstrate the project and answer interview questions. |

Do not try to understand every library on Day 1. Follow one example order. Then connect the parts. The named functions in the guide are good code-reading entry points. All paths are relative to the repository root.

---

# Day 1 — Why we built MEC360

## 1. The business problem

Imagine an online store selling a product for ₹1,000. The business expects that sale to appear correctly in every relevant system. In a real organisation, separate applications may own orders, billing, accounting or shipments. They do not necessarily update at the same time.

| System | What it knows | Example |
|---|---|---|
| Order management | What the customer ordered or cancelled | Order A confirmed |
| Expected financial obligation | The amount that should be recognised for one shipment or refund | ₹1,000 sale |
| Invoice / billing | Which document was generated, and for what amount | Invoice I-A for ₹1,000 |
| Ledger | Which revenue-control accounting entries were posted | ₹1,000 linked to I-A |

The applications might all be operational, yet money might not agree. The invoice could be missing, created twice, generated for the wrong amount, or not posted. A user might also return a product after shipment, or an order might contain separate shipments.

**Reconciliation** means checking independent records against each other to establish whether they agree according to approved business rules. It does not mean assuming one source is always right or automatically editing the source until numbers match.

### 1.1 A simple normal transaction

Suppose order O100 produces obligation O100-1 (one shipment).

| Record | ID | Amount |
|---|---|---:|
| Expected sale | O100-1 | ₹1,000 |
| Invoice | INV-O100-1 | ₹1,000 |
| Posting | POST-O100-1 | ₹1,000 |

Expected minus invoiced = 0. Expected minus posted = 0. Invoice matches posting. If all other rules pass, the output has no exception code and priority NONE.

### 1.2 A transaction with a problem

Now the invoice is ₹1,001 and ledger remains ₹1,000. The expected source still says ₹1,000.

- Invoice variance = ₹1,000 − ₹1,001 = −₹1 (over-invoiced).
- Posting variance = ₹1,000 − ₹1,000 = ₹0.
- The invoice and ledger disagree by ₹1.
- The obligation can have several exception codes simultaneously.

This is actually similar to a live synthetic finding we inspected: obligation ORD-20261228-000082-1 had expected ₹3,431.02, invoiced ₹3,432.02, and posted ₹3,431.02. The correct action is to investigate the billing document, not change a ledger entry just to force the report to match.

### 1.3 Why the obligation is our financial grain

The **grain** is what one data row represents. A row per order seems simple until a single order has two shipments:

| Order | Obligation | Expected |
|---|---|---:|
| O200 | O200-1 (shipment 1) | ₹600 |
| O200 | O200-2 (shipment 2) | ₹400 |
| O200 | O200-3 (refund of shipment 1) | −₹600 |

Each obligation is a separately identifiable financial event. An invoice may refer to only one obligation; a posting refers to an obligation and an invoice. The net expected amount for this order is ₹400. By modelling the three obligations separately, MEC360 can say *which event* is missing or mismatched.

The order ID lets us roll up the result to an order-level KPI, but the obligation ID lets us investigate. Joining only by order ID would incorrectly mix shipments and refunds.

A cancelled synthetic order may have no financial obligation. It is still a valid order in the total order count. Confirmed orders without any obligation are a technical contract violation for our simulation.

### 1.4 Why we use integer paise

A rupee has 100 paise. Computers can represent decimal fractions such as 0.1 imprecisely using binary floating-point. That creates unacceptable ambiguity in a deterministic money comparison.

MEC360 stores ₹3,431.02 as integer **343102 paise**. A refund of ₹3,431.02 is −343102. We do calculations and compare exact integers. SQL uses NUMERIC when dividing paise by 100 for display. The business direction is explicit: a sale is positive, a refund negative, and currency is INR. There is no FX conversion.

Missing money is not always zero. A missing invoice is represented by no invoice and usually a null invoiced value in the finding. Totals may coalesce missing values to zero to count the amount actually present; that does not repair the missing invoice or imply its value is known. Null is preserved in obligation-level analysis.

### 1.5 Duplicate vs legitimate many-to-one relationships

A posting may have multiple accounting components (e.g. ₹400 + ₹600). They are summed at the correct invoice/obligation grain. Two different invoice IDs for a single obligation are a business duplicate under our simulated rule. An exact repeated source invoice ID is different: it is a source identity violation and stops processing.

Do not join every raw invoice to every raw posting on obligation ID and then sum amounts. If there are 2 invoices and 3 postings, that join may create 6 rows, counting each invoice three times and each posting twice. We aggregate each side independently and compare the aggregates. This is one of the most important data engineering lessons in this project.

### 1.6 Business exception versus technical failure

| Business exception | Technical failure |
|---|---|
| Valid complete input shows a missing invoice or mismatched amount | Source API is unreachable or sent incomplete pages |
| A duplicated document has a distinct ID | Same primary identity appears more than once |
| A missing posting is represented honestly | Source contract, obligation sign or control-total check fails |
| Gold publishes the exceptions | Publication must not proceed |

A report with 106 exceptions can be a successful pipeline. A process may fail while the prior financial result is perfectly valid. We never use a Gemini answer or the absence of new numbers as proof the pipeline succeeded.

## 2. What the system must accomplish

We built two related workflows:

1. **Financial data pipeline (data plane):** obtain a complete dated snapshot, normalise it, reconcile safely, and publish only verified financial results.
2. **Independent monitoring and investigation (control plane):** observe the pipeline, keep operational evidence, diagnose failures and financial exceptions, and tell the analyst what is fresh.

The second must remain independent. If monitoring is just the fifth task of the financial DAG, the DAG might fail at task 2 and never reach the monitoring task. Then we would have no new result *and* no explanation. An independent process can inspect the failed run and its task logs even if Gold never executes. If Airflow itself is unavailable, the watchdog can detect unavailability and record it locally.

The system must therefore answer five separate questions:

- Which business date and revision do my financial numbers describe?
- Did the current expected Airflow run actually finish?
- Is the last verified publication current, stale, unavailable, or unknown?
- Is the monitor still sending observations?
- If something is wrong, which evidence and fix target are available, and what remains unknown?

### 2.1 Dates are not execution timestamps

A **business date** identifies the records being processed. A **revision** identifies a version of that date's synthetic input. The **execution date/time** identifies when compute happened. They are not the same concept.

A run at 04:00 on 30 December IST processes 29 December (T−1). If it fixes late invoices for 28 December, it explicitly asks for 28 December revision 2. A retry should not accidentally switch to today's records after midnight. Accordingly, the CLI and batch accept explicit dates, and the scheduled DAG derives the business day from its logical data interval, not wall-clock data selection.

The watchdog expects the latest 04:00 slot that has occurred. At 01:56 IST on 30 December, the expected scheduled day is still 28 December, even if we manually published 29 December early as a regression recovery. Dashboard financial cards default to the latest verified day, independently of the monitored schedule. This explains why the final screenshot showed expected 28 December and last verified 29 December. These can legitimately differ.

### 2.2 Revisions, replays and fingerprints

- Revision 1: original synthetic snapshot.
- Revision 2: late missing invoices and their associated postings are introduced. Other simulated rules still apply.
- Replay: rerun the exact same date and revision. The result must be idempotent, not duplicated.
- Attempt: one try of one Airflow task. Retrying keeps the same execution identity but increments the attempt.
- Execution: a particular Airflow DAG run or explicit batch run. A new manual DAG run has a new execution UUID.
- SHA-256 digest: a fingerprint of content. It helps identify whether two inputs are the same; it is not encryption, and it is not proof of source truth.
- Rule version: currently 1.0.0. If business policy changes, version it deliberately rather than silently reinterpret history.

## 3. Big-picture architecture and why we selected these technologies

```mermaid
flowchart TD
    subgraph LAPTOP["Local Mac — development environment"]
      S["Makefile / service supervisor"]
      A["Airflow"]
      API["FastAPI synthetic sources"]
      B["Bronze JSON"]
      SI["Silver Parquet — Spark"]
      G["Gold Parquet — Python reconciliation"]
      W["Independent Python watchdog"]
      L["SQLite evidence, lineage, reports and outbox"]
      M["Metabase — Docker"]
      P["PostgreSQL — BI metadata"]
      S -. start / supervise .-> A
      S -. start / supervise .-> W
      S -. run Compose .-> M
      A -. orchestrate tasks .-> API
      API --> B --> SI --> G
      API -. correlated evidence .-> L
      B -. checkpoint .-> L
      SI -. checkpoint .-> L
      G -. checks .-> L
      A -->|"REST observation and logs"| W
      W <--> L
      M --- P
    end
    subgraph CLOUD["Google Cloud BigQuery Sandbox"]
      BS["Snapshot table"]
      CM["Publication commit marker"]
      FV["Verified financial views"]
      OM["Monitoring shards and views"]
      BS -->|"verify every row"| CM
      BS --> FV
      CM --> FV
    end
    AI["Gemini API"]
    G --> BS
    CM --> W
    W --> AI
    AI --> W
    W --> OM
    FV --> M
    OM --> M
```

The diagram above describes the original financial/evidence core; the full post-upgrade map including employee workflow appears in Start here and Chapter 14A.

The **data lake** refers to the local files in Bronze, Silver and Gold. The **warehouse** is BigQuery; it is served to Metabase using SQL. SQLite is an embedded database (a file) used for local operational evidence, plus an optional cloud-free financial adapter. PostgreSQL is the local Metabase app metadata database; it stores saved questions, dashboards, accounts and configuration, not the cloud financial findings. An optional separate analyst database in the same container mirrors local operational records; it is not the financial source of truth.

| Technology | Simple meaning | Why chosen in MEC360 | Trade-off / limit |
|---|---|---|---|
| Python | General-purpose language | Clear domain logic, HTTP adapters, scripts, testing | Reconciliation is in-memory, not distributed |
| Pydantic | Typed data validation | Reject incorrect source types and unknown fields; structured Gemini schema | A schema does not prove business truth |
| FastAPI | HTTP API framework | Separate simulated sources, routing and typed request contracts | Local synthetic endpoint, not real ERP |
| HTTPX | HTTP client | Fetch paginated data, Airflow and Gemini responses; mockable I/O | Network can fail; timeouts and bounded retries |
| Spark/PySpark | Data processing engine with Python API | Explicit typed Silver transformation and Parquet; practice distributed concepts | Uses local mode, not a distributed cluster; overhead on 8 GB Mac |
| PyArrow | Columnar data interface | Read/write typed Parquet and verify exact input | Local compute/memory constraints |
| Airflow | Workflow orchestrator | Scheduled tasks, dependency ordering, retries and traceable runs | Standalone development metadata/services; not managed production |
| BigQuery Sandbox | Cloud analytical warehouse | Real cloud SQL; verified snapshots and monitoring views | Expiry, quotas, no paid billing; design avoids DML-dependent workflows |
| SQLite | Durable embedded relational database | Simple local operations, event/lineage persistence and outbox | Single-writer constraints, not a HA service |
| Gemini | Hosted language model API | Summarise grounded evidence and recommend human actions | Variable output, latency, quotas, provider failure; cannot guarantee causes |
| Metabase | BI tool | SQL questions, KPIs, filters and drilldown for analyst workflow | Warehouse access needed for original financial dashboards |
| FastAPI + native HTML/CSS/JS portal | Employee application | Authenticated case worklist, evidence and review; reuse Python domain logic | Local lab role boundary, no production SSO or live browser acceptance yet |
| Docker Compose | Manage related containers | Metabase and its PostgreSQL app database with persistent named volume | Docker Desktop must run; memory limits |
| Make and supervisor | Unified commands and process lifecycle | One-command startup, restart exited processes, inspect health and stop safely | No boot auto-start, no HA, no automatic repair |

Our laptop has an M3 and 8 GB RAM. We kept native Python/Airflow outside Docker, limited Spark to local[2], two shuffle partitions, a 512 MB driver option, and used Docker only for Metabase/Postgres. This is a design for 1,000-order demonstration scale, not a performance benchmark for 100,000 or a million orders.

**Day 1 check:** explain why one order can have many findings, why a missing invoice is not a failed Airflow task, and why a failed DAG must not hide its own monitoring.

---

# Day 2 — Synthetic data, API contracts and ingestion

## 4. The code's foundation: records and generator

Start with [models.py](../src/mec360/models.py). This is the data vocabulary shared by the whole pipeline.

| Record | Fields | Why |
|---|---|---|
| Order | order_id, CONFIRMED/CANCELLED status | Parent commerce record |
| Obligation | obligation_id, order_id, SALE/REFUND kind, expected_paise, currency, irn_required | Expected financial truth under simulated policy |
| Invoice | invoice_id, obligation_id, amount_paise, currency, nullable irn | Actual billing document |
| Posting | posting_id, obligation_id, invoice_id, amount_paise, currency | Ledger revenue-control posting |
| Snapshot | tuples of orders, obligations, invoices, ledger | Complete typed input |
| Finding | obligation_id, nullable order_id / amounts, tuple of codes, NONE/MEDIUM/HIGH | Deterministic reconciliation output |

Pydantic `Record` rejects extra fields and freezes validated records. Money is a strict integer within a bounded range; currency is a literal INR. Identity strings must be nonempty and bounded. Nullable values are explicit. Findings use integer aggregates rather than floating amounts.

IRN stands for invoice reference number. In this simulation, an explicit `irn_required` boolean is the rule. We do **not** implement India's real GST eligibility, IRN validity or government verification.

### 4.1 How synthetic data is realistic enough to test

Open [synthetic.py](../src/mec360/synthetic.py), function `generate(business_date, count, revision)`.

- The random generator is seeded with the business date ordinal. Same date/count/revision yields reproducible records.
- IDs are deterministic: order `ORD-YYYYMMDD-000001`, obligation adds `-1`, invoice uses `INV-` prefix, posting uses `POST-`.
- Every 31st order is cancelled and gets no obligation.
- Every 11th noncancelled order receives a second positive shipment amount.
- Every 13th noncancelled order receives a negative refund of its first sale.
- Sale amount between 10,000 and 500,000 paise; second shipment between 10,000 and 100,000 paise.
- Every third order does not require simulated IRN.
- For first obligation of every 37th order, revision 1 omits the invoice and postings. Revision 2 removes that omission rule; later independent missing-posting/mismatch rules can still apply.
- Every 41st first obligation adds 100 paise to invoice amount (a ₹1 mismatch).
- Every 43rd first obligation omits IRN if required.
- Every 47th first obligation creates another invoice with distinct DUP- ID.
- Every 53rd first obligation omits posting (unless already skipped by another rule).
- Conditions can overlap; no guarantee each code count equals a simple division. Cancelled orders do not generate financial records.
- Generator accepts 1 to 100,000 orders and revision 1 or 2; default 1,000. Cache size two snapshots is for local efficiency, not long-term storage.

For 1,000 orders, the demonstrated data has 32 cancelled orders, 968 active orders, 1,130 obligations, and 1,162 Gold rows (including 32 no-obligation orders). Different dates have different monetary values due to the seed, while the index-based pattern is reproducible. Do not treat the divisibility rules as a real fraud predictor or a real business policy.

## 5. Accessing sources via a real API

Instead of directly calling the generator inside the pipeline, the normal lab runs a real local HTTP server (Uvicorn serving FastAPI). This simulates communicating with other systems over a network, including failures and pagination. The embedded testing variant may invoke FastAPI in-process via TestClient, using the same endpoints without opening a port.

`api.py` defines:

- `GET /health`: returns status ok.
- `GET /api/v1/{source}`: one of orders, obligations, invoices, ledger.
- Query parameters business_date, count, revision, offset, limit.
- Response contains snapshot_id (e.g. v1:2026-12-28:1000:2), total, offset, next_offset, items.
- Middleware assigns/validates X-Request-ID and X-MEC360-Execution-ID, records route template, status and duration. It does not record arbitrary request headers or response bodies.

### 5.1 What is pagination?

Imagine 1,000 orders. We fetch 200 at once rather than requesting a huge response. The first call returns offset 0, total 1,000, 200 items and next_offset 200. Continue 200→400→600→800; the final page returns next_offset null. The source totals of the other three endpoints can differ from the order count. For 1,130 obligations there are six pages, the last smaller.

If the source returns a repeated cursor, a changed snapshot ID, a different total midway, or ends after 600 items while total says 1,000, the client refuses the snapshot. Financial reconciliation on partial data would create false missing-invoice exceptions, which is worse than reporting the ingestion failure.

`ingest.py` contains `Page`, `get_json()` and `extract()`:

1. Checks health, expected snapshot ID and Evidence context.
2. Loops over four endpoints and asks for 200 rows per page.
3. Checks stable total (bounded above by 4× requested count), exact offset, page size, cursor progression, final total, and final order count.
4. Retries HTTP transport failures and 429/500/502/503/504 up to three attempts total, with small exponential waits (0.25 s, 0.5 s). Other invalid requests/results fail; no infinite retry.
5. Each attempt has a new request UUID, same logical execution UUID, telemetry for retry/failure/success.
6. Converts all retrieved rows into the strict `Snapshot`.
7. If evidence collection is enabled, commits page/record lineage after the full validated extraction. Duplicate identities fail this lineage contract; reconciliation also checks identity uniqueness.

Notice the distinction between HTTP retries and Airflow task retries: an HTTP request can retry during one extraction attempt; if the whole extraction still fails, Airflow may start a new task attempt.

### 5.2 Bronze — first durable boundary

`batch.py extract` runs `extract()` and then `lake.bronze()`. It stores exactly the complete typed snapshot representation (not byte-for-byte raw HTTP page bodies) under:

```text
data/lake/bronze/2026-12-28/revision-2.json
```

A revision for an already known date must retain the same order-ID population. `atomic_bytes()` writes a temp file and hard-links it to the final path: either the new filename appears with complete content, or an existing file is compared byte-for-byte. Different bytes at the same immutable path raise QualityError. The temp file is removed. A reread of the same date/revision can reuse the same content.

Why save Bronze? If Silver fails, we don't have to guess what the exact original snapshot was. We can trace and reproduce the transformation. Why not overwrite old Bronze? Historical reconciliation and RCA must still refer to the input used at the time.

**Day 2 exercise:** read one source endpoint, manually simulate two pages on paper, and explain what each pagination check prevents. For safe local practice use the cloud-free commands in Chapter 17, not a new cloud batch.

---

# Day 3 — Silver, Gold and BigQuery

## 6. Silver — data engineering transformation

Raw JSON is useful for retention, but analytical processing benefits from strongly typed columnar data.

**Parquet** is a structured columnar file format. Unlike row-oriented JSON, it stores column values with type metadata and supports efficient reading of selected columns. It is common in analytic data systems. Our local pipeline writes Parquet; BigQuery storage is a separate managed system.

Open [silver.py](../src/mec360/silver.py). It reads Bronze as a typed Snapshot. For new Silver output:

1. Creates SparkSession local[2], application MEC360 Silver, two shuffle partitions, Spark UI disabled.
2. Uses explicit Spark schemas: STRING for IDs/status/currency/IRN, LONG for amounts, BOOLEAN for IRN flag.
3. Reads the JSON with multiline and FAILFAST, treating each source as an array of structs.
4. Explodes each array into its own rows, selects fields, orders by stable identity, coalesces each into one output partition for demo simplicity, writes Parquet.
5. Writes into a temporary Silver directory, reads it back using PyArrow and Pydantic, compares each sorted source to the original typed source.
6. Moves verified staged directory into immutable destination. Stops Spark in a finally block.
7. If Silver already exists, emits reuse evidence, re-reads and verifies it instead of rewriting. Reuse does not prove a new Spark application ran.

```text
data/lake/silver/2026-12-28/revision-2/
    orders/      (Parquet part files)
    obligations/
    invoices/
    ledger/
```

We do not silently deduplicate, impute amounts, round away variances or drop problematic business records in Silver. Transformation is normalisation, not correction. A record lost or changed by Spark is a technical failure, so `_verify()` compares the logical full contents. Record sorting changes order; the lineage canonical digest is deliberately independent of source ordering.

**Why use Spark locally?** It exposes explicit schemas, partitioning and data-processing concepts. The current implementation does not require a cluster; Spark is used for Silver transformation, not the Gold reconciliation algorithm. We chose Python for Gold for readability and deterministic unit testing. At a much larger scale one would redesign the aggregation in distributed compute or warehouse SQL and prove equivalence.

## 7. Gold — reconciliation and business rules

Gold is business-ready data. The most important file is [reconcile.py](../src/mec360/reconcile.py). Read this even if you don't understand Airflow yet.

### 7.1 How the algorithm runs

Pseudocode (not actual Python source):

```text
unique_index orders, obligations, invoices, postings
validate obligation references and signed expected amounts
validate each confirmed order has obligations

group invoices by obligation_id
group postings by obligation_id
keys = UNION(expected IDs, invoice obligation IDs, posting obligation IDs)

for each key in sorted keys:
    expected = obligation.expected or UNKNOWN
    invoiced = sum(invoice amounts) if invoices exist else UNKNOWN
    posted = sum(posting amounts) if postings exist else UNKNOWN
    evaluate every applicable rule
    derive priority from all codes
    output one Finding

assert exactly one finding for each union key
assert sum expected, invoices and postings independently match inputs
```

The union is essential. If we only loop over expected obligations, an invoice or posting referencing a nonexistent obligation would disappear from our report. By including all observed IDs, we preserve orphan anomalies and prevent silent loss of money.

### 7.2 Exact implemented business exception matrix

| Code | Rule in version 1.0.0 |
|---|---|
| ORPHAN_OBLIGATION | Invoice/posting group exists without a corresponding expected obligation. |
| MISSING_INVOICE | Expected obligation exists but there are no invoices. |
| DUPLICATE_INVOICE | More than one distinct invoice record exists for an expected obligation. |
| MISSING_IRN | IRN required and at least one present invoice has no nonblank IRN. |
| INVOICE_AMOUNT_MISMATCH | Invoice(s) exist and their sum disagrees with expected amount. |
| MISSING_POSTING | Expected obligation has invoice(s) but no postings. |
| POSTING_AMOUNT_MISMATCH | Posting(s) exist and their sum disagrees with expected amount. |
| INVALID_POSTING_REFERENCE | A posting's invoice ID is absent or the invoice belongs to a different obligation. |
| INVOICE_LEDGER_MISMATCH | Both invoice(s) and posting(s) exist, but aggregate amounts disagree. |
| INVOICE_POSTING_MISMATCH | Both invoice(s) and posting(s) exist, but one or more invoices have no matching allocated posting sum or allocation differs. |

Some rules are conditional. If an invoice is entirely missing, we do not manufacture a mismatch value by treating unknown as zero. Missing posting is conditioned on invoices existing. Orphan group checks have no expected amount. All codes apply independently where conditions hold.

Priority is business-defined for our simulation: MISSING_IRN and MISSING_POSTING alone are MEDIUM. Any other code makes severity HIGH, even if a medium code also occurs. No codes = NONE. This is **not** an external company's risk classification.

### 7.3 Deterministic technical checks and why

| Check ID | Meaning |
|---|---|
| SOURCE_IDENTITY | No duplicate primary IDs across each source. |
| OBLIGATION_REFERENCE | Every expected obligation refers to a known order. |
| OBLIGATION_SIGN | SALE amount > 0, REFUND amount < 0. |
| CONFIRMED_ORDER_OBLIGATION | Every confirmed order has financial obligations. |
| EXPECTED_CONTROL_TOTAL | Output finding cardinality matches union of IDs and expected money conserved. |
| INVOICE_CONTROL_TOTAL | Sum across finding invoiced amounts equals sum of all source invoices. |
| LEDGER_CONTROL_TOTAL | Sum across finding posted amounts equals sum of all source postings. |

`quality.py validate()` wraps `reconcile()` and emits individual check evidence, including source/output control totals. QualityError carries a check_id. It rethrows the failure to block downstream processing. If evidence writing itself fails while handling a quality error, the original error remains primary.

A **control total** is a number computed independently on both sides to detect loss or multiplication. Example: source invoices sum to 100,000 paise; Gold invoiced totals must also equal 100,000 paise. A total alone cannot guarantee every row is correct because errors could offset each other; we additionally check unique identities, finding cardinality, deterministic input/output and exact warehouse row contents.

### 7.4 Gold file schema and why cancellation rows are added

`lake.py gold()` writes:

```text
data/lake/gold/2026-12-28/revision-2-1.0.0.parquet
```

Columns: business_date (date), revision (int64), input_digest, rule_version, nullable order_id/order_status/obligation_id, expected_paise/invoiced_paise/posted_paise (int64 when present), exception_codes (list of strings), priority. Normal rows are findings. Orders with no represented obligation (e.g. cancelled) get a row with null obligation_id, zero amounts, empty codes and NONE priority, so warehouse order counts retain them. Such rows are not extra financial obligations. Orphans can have null order_id; they appear in findings but cannot falsely become order rollups.

Gold retains every verified exception, not just matched records. The input digest is SHA-256 over exact snapshot JSON. `atomic_bytes()` protects its immutable filename. `batch.py publish` rereads actual Silver, reruns quality validation and calls Gold writer again to verify the existing artifact (no silent overwrite); it records publish_input lineage before any cloud upload.

### 7.5 Optional cloud-free financial adapter

`cli.py` + `warehouse.py` form the original lightweight alternative: extract, reconcile, publish to SQLite data/mec.db (or specified file). It skips Spark and cloud publication. SQLite tables:

- runs: immutable logical snapshot identity, digest, rule version, source payload.
- findings: one finding per run and obligation.
- run_orders: all order identities and status for order rollups.
- latest: pointer to latest verified revision per business date.
- current_findings/current_orders: SELECT views from latest.

A transaction with BEGIN IMMEDIATE and foreign keys handles run/findings/orders/latest together; replays reuse identity, lower revision does not replace higher, changed source under same revision or order population is rejected. This is a real local relational solution for learning, not the target BigQuery warehouse. Operational monitoring never treats the local SQLite financial result as a successful cloud publication.

## 8. BigQuery — real cloud analytical serving

### 8.1 Warehouse versus database versus BI

- SQLite: in-process file database, convenient for local writes/state.
- BigQuery: remote analytical SQL engine and managed storage.
- Metabase: application that runs read-only SQL queries against BigQuery and renders charts/tables; it is not where the financial underlying tables are stored.
- PostgreSQL: database used by Metabase for its metadata, cards, dashboards, configuration and accounts (not financial results).

The sandbox project, dataset and location are loaded from validated `WarehouseSettings` in `config.py` by `cloud.py` (project must be explicitly configured before cloud access; dataset and location default to mec360 and US). Metabase's warehouse database ID is also configurable. Public templates use safe placeholders, not the original developer's project identifier. Authentication for the Python cloud adapter is Google Application Default Credentials (ADC); gcloud's project billing command verifies billing is explicitly false. Metabase has its own read-only BigQuery connection. Gemini API key/model configuration is separate and can originate from a different Google account; do not confuse that credential with ADC, the BigQuery project or its billing state.

### 8.2 Why we use immutable snapshots and a marker

Uploading a table is **not** the same as approving it for analyst use. Imagine an upload partially succeeds, or BigQuery imports a field differently and the API reports a successful load anyway. If the dashboard reads whatever newest table exists, it could expose invalid data.

Our publication protocol:

```mermaid
flowchart TD
    A["Read Gold and verify against Silver"] --> B["Check billing disabled, explicit date/revision/digest"]
    B --> C["Load snapshot with explicit schema, WRITE_EMPTY"]
    C --> D["Read back actual warehouse rows"]
    D --> E{"Count and exact canonical multiset equal?"}
    E -- No --> F["QualityError; no commit marker"]
    E -- Yes --> G["Ensure financial views and create commit marker"]
    G --> H["Marker joins snapshot identity in verified_revisions"]
    H --> I["Latest verified revision per date exposed to Metabase"]
```

Golden example: snapshot_20261228_r2, publication_commit_20261228_r2. The marker stores table_suffix, business_date, revision, input_digest, rule_version, row_count, committed_at and execution_id. The table holds Gold rows under the same identity. `canonical_rows()` converts rows into sorted-key JSON and counts them with Counter: row order does not matter, missing/extra/duplicate rows do. Date objects and equivalent string dates compare by serialization. The verification gate does **not** flatten malformed financial values automatically.

Explicit field schema is defined by `snapshot_schema()`: DATE, INTEGER, STRING, exception_codes as STRING REPEATED. Gold is still Parquet locally; upload uses newline-delimited JSON via `load_table_from_json` with explicit schema. We changed this after actual Parquet schema inference failure (Chapter 16). Date converted to ISO string for JSON; amount ints and lists are kept. WRITE_EMPTY avoids overwriting existing snapshot; an existing table must already equal validated Gold before reuse. Commit is created once after verification. A concurrent same-identity commit can be reused only after marker identity is validated; the first execution ID is preserved.

Sandbox-compatible design avoids reliance on paid DML or overwrite/upsert of financial history. The dataset is configured for roughly 59-day table expiry; actual Sandbox expiration applies. Local lake files and evidence remain the retention source.

### 8.3 Financial BigQuery views

| Table/view | What it does |
|---|---|
| snapshot_seed, publication_commit_seed | Empty tables with correct schema for wildcard queries. |
| snapshot_YYYYMMDD_rN | Immutable staging/published content, depending on marker. |
| publication_commit_YYYYMMDD_rN | Verified publication identity (one marker). |
| publication_history | Union of nonnull marker identities. |
| verified_revisions | Snapshot rows joined to DISTINCT marker identity by suffix/date/revision/digest/rule version. Excludes uncommitted rows. |
| verified_findings | Latest revision per business date using MAX revision window. |
| verified_orders | Group nonnull order_id per date, count obligations/exceptions, sum amounts, highest priority. |

Views are read-only SELECT definitions. No row is updated just because an AI report suggests a correction. Old revisions remain queryable in verified_revisions. The date filter defaults to max verified date. An explicit date not published can have no financial result; it must not silently show zero or different financial data.

`read_commits()` lists actual marker tables, verifies that their snapshot still exists and row count agrees, and returns available markers; it is not a full repeated exact every-row audit on every monitor poll. External mutation outside the writer is not guaranteed to be detected by count alone. The initial full verification is the gate. Expired or missing snapshot is not a currently available publication.

Important subtlety: the marker gate keeps uncommitted rows out of the verified financial result, but a malformed schema in a wildcard snapshot can cause a BigQuery view query error even before rows are joined. This is why schema consistency and the tested controlled repair matter; don't promise financial UI availability for every warehouse outage.

### 8.4 Billing guard and secrets

`ensure_billing_disabled()` uses gcloud billing projects describe; only the exact false result is acceptable. Failure to verify bills is a RuntimeError; no writes attempted. Do not enable billing to get around this guard. It applies when connecting for financial and monitor exports. Gemini API pricing/quota is a separate system; our local limit does not guarantee free usage.

Credentials go in ADC files or private .env, not source code or logs. Metabase BI account should read the dataset and execute SELECT only. No unauthorised real data or publicly exposed ports.

**Day 3 checkpoint:** trace the path from Bronze to verified findings, explain why an invoice mismatch can be published but exact cloud row mismatch cannot, and calculate the differences for a ₹100 sale billed ₹101 and posted ₹100.


# Day 4 — Airflow, telemetry, monitoring and record lineage

## 9. Airflow — orchestrating a workflow, not doing all the computation

**DAG** means Directed Acyclic Graph: tasks have dependencies pointing forward, and the graph has no cycle. The scheduler decides when eligible tasks should run. Airflow stores run/task metadata, attempts and logs; it is not the storage layer for financial records, not Spark, and not Gemini.

Open [dags/mec360_daily.py](../dags/mec360_daily.py). The four tasks are:

| Airflow task | Subprocess stage | Financial artifact/effect |
|---|---|---|
| extract_bronze | python -m mec360.batch extract | Complete Bronze snapshot |
| spark_silver | python -m mec360.batch silver | Verified Silver Parquet |
| reconcile_quality_gold | python -m mec360.batch gold | Quality checks and Gold findings |
| publish_bigquery | python -m mec360.batch publish | Verify Gold and cloud rows, then publish marker |

The TaskFlow-decorated `run_stage()` function is reused with different task IDs via `override`. Dependencies use `extraction >> silver >> gold >> publication`. If Silver fails, Gold and publish cannot run under the default success-dependent behavior.

Airflow uses a distinct virtual environment (.airflow-venv) because its dependencies are large and use its own constraints. The tasks launch the project's .venv Python as a subprocess using environment variables MEC360_ROOT, MEC360_PYTHON and MEC360_API_URL. The command carries date, revision, order count, execution ID and task try number. `subprocess.run(check=True, timeout=600)` treats nonzero exit and timeout as Airflow failures, instead of silently swallowing them.

### 9.1 Schedule and retries

- DAG ID: mec360_daily_reconciliation.
- Timezone Asia/Kolkata, cron 0 4 * * *.
- Start date 28 December 2026, catchup false, initially paused for first setup, max_active_runs=1.
- Two default retries, two-minute retry delay (thus up to three total task attempts for retryable failures).
- Scheduled task day = local data_interval_end date − 1 day. Explicit dag_run.conf business_date overrides this.
- Default 1,000 orders and revision 1; supported revisions 1/2.
- Airflow may be paused to stop new scheduling; pause is not the same as stopping the API server or killing a currently running task.
- UUIDv5 derives stable execution ID from namespace URL and string mec360:<dag_id>:<run_id>. A retry shares it. Every manual DAG run has its own run ID.

The controlled regression flag regression_fault is allowed only for a specially named manual run with explicit business date and revision 1 and value silver. At Silver it raises AirflowFailException, an explicit no-retry failure. This intentional fault does not affect a normal scheduled run and is **not** a real underlying Spark transformation error.

### 9.2 Runtime components

`scripts/start_airflow.sh` uses a locally installed Airflow standalone CLI, separate Airflow metadata DB in data/airflow, DAG folder, native scheduler/DAG processor/API/triggerer, app source API on an ephemeral local port discovered from the source log, Java 17, local Spark memory config. It limits Airflow parallelism to 2 and active tasks per DAG to 1. It verifies billing before launch, and the publication adapter checks again before writes.

Airflow API and UI both use port 8088 on loopback. The watchdog is a distinct client; the API server needs to be accessible for live state and native task logs. Initial manual setup creates local authentication. The user can set password privately for unattended token refresh.

### 9.3 Airflow state interpretation

| State | Interpretation |
|---|---|
| queued / running | Work not terminal yet |
| success | Task/run completed from Airflow's perspective |
| up_for_retry | Failed attempt; retry scheduled, not yet terminal failure |
| failed | Terminal task/run failure |
| upstream_failed | Downstream blocked by upstream failure, not necessarily its own bug |
| unset or deferred lookup | Task status may be unknown; do not infer pass |

Airflow success alone does not establish warehouse freshness. The monitor independently checks markers; e.g. successful run without corresponding publication should not be assumed current. A failed re-run for a date that already has a verified marker may show FAILED with CURRENT prior publication for that date. That is not contradictory.

## 10. Structured evidence and lineage — knowing what happened

### 10.1 Logs versus metrics versus traces

A log is an event message; a metric is a measurable value (duration/count); a trace connects multiple pieces of activity using IDs. **Data lineage** answers where a record came from and which transformations/checkpoints it passed. **Operational observability** explains what the workflow did, how long it took, and whether it succeeded.

Rather than relying only on console text, `observability.py` defines the frozen Evidence context and `emit()`/ `stage()` helpers.

Each event includes evidence_id (unique UUID), execution_id, business_date, revision, task, attempt, layer, event, status, occurred_at in UTC, duration_ms, error_type and selected details_json. Status is STARTED/SUCCESS/FAILED/RETRYING/OBSERVED. Example conceptual event:

```json
{
  "execution_id": "execution-uuid",
  "business_date": "2026-12-29",
  "revision": 1,
  "task": "publish",
  "attempt": 1,
  "layer": "bigquery",
  "event": "publish_snapshot",
  "status": "FAILED",
  "duration_ms": 12424,
  "error_type": "QualityError",
  "details": {}
}
```

Actual event includes all ID/timestamp fields. The duration uses monotonic time, not subtracting arbitrary wall timestamps, reducing errors if the system clock changes. Event times use UTC and display converts to IST.

`stage()` is a context manager. It emits STARTED, yields a metric dictionary to the enclosed work, and emits SUCCESS or FAILED with elapsed time. It rethrows exceptions, preserving the original error when evidence writing also fails. A force-killed process may leave only STARTED; native Airflow observations help fill that gap. Telemetry and financial publication are not a distributed transaction; if a final evidence write fails after publication, the verified marker may still exist.

API middleware also emits correlated source request logs, whereas ingestion records its own selected HTTP telemetry in SQLite. Never store arbitrary request/response headers, raw credentials or provider error bodies as evidence.

### 10.2 How one financial obligation is traced

Open [lineage.py](../src/mec360/lineage.py).

| SQLite table | Record grain and fields | Question answered |
|---|---|---|
| lineage_executions | execution UUID, business date, revision, canonical content digest | Which source content is bound to this execution? |
| lineage_pages | execution, extraction attempt, source, page offset, page count, total, batch/request IDs | Which exact pages were successfully fetched? |
| lineage_records | execution, attempt, source, record ID, related order/obligation/invoice, fingerprint, offset/request ID | Which page had the source record? |
| lineage_stages | execution, stage, attempt, canonical and exact input digest, artifact, artifact digest, count, rule version | Which stage checkpoint exists? |
| lineage_findings | execution, stage, attempt, obligation ID, full finding JSON | What did deterministic reconciliation report? |

`record_extraction()` validates page coverage and unique record identities in one SQLite transaction. Incomplete or erroneous extraction does not create a partly trusted lineage snapshot (HTTP failure events can still be saved). `record_stage()` binds the snapshot content to the execution via `_bind()`, then records immutable checkpoints. Rebind same execution to different business date/revision/content fails. Same attempt cannot have changed checkpoint content. New attempt or execution is tracked separately.

Three fingerprints serve different purposes:

- `content_digest()` canonicalises source-record order; logical content equality across transformations/reordering.
- exact_input_digest / `digest_snapshot()` fingerprint of serialized snapshot; relevant to publication identity.
- `file_digest()` SHA-256 of actual artifact bytes, where applicable.

Canonical equality does not prove that one stage produced the other, but it confirms equivalent content. Stage metadata proves a checkpoint was observed, not that orchestration terminal state is success. Absence of a source record is only defensible when complete source coverage is established. Unobserved is unknown, not missing.

The `trace()` function accepts execution UUID and obligation ID, optional extraction attempt. It returns source record references, parent order when known, page/request IDs, complete source coverage, checkpoint history and findings for that obligation. A posting referencing an invoice belonging to another obligation is flagged separately rather than multiplying amounts. The normal trace uses the latest fully captured source attempt; explicit attempt selects history. Source page raw bodies are not stored in lineage; Bronze keeps typed records and lineage stores fingerprints/locators. Financial RCA uses this trace.

Read-only trace example using the documented earlier completed demo execution:

```sh
.venv/bin/python -m mec360.lineage \
  --execution-id c45b1c95-53e8-48f4-aad9-0c5734a522d0 \
  --obligation-id ORD-20261228-000082-1
```

This requires the existing local evidence database from that demo. On a fresh lab substitute an execution ID you actually generated. A new execution from changed source content cannot reuse this identity.

## 11. Independent watchdog — the second pipeline

The independent process is `watchdog.py`, run by `scripts/start_monitor.sh`. It has no runtime dependence on Spark or being an Airflow task. It may run while Airflow is down.

### 11.1 One watchdog poll, step-by-step

```mermaid
flowchart TD
    A["Determine latest expected 04:00 IST slot / explicit test date"] --> B["Get actual Airflow health and run inventory over REST"]
    B --> C["Inspect matching run tasks and bounded native attempt logs"]
    C --> D["Independently read BigQuery publication markers"]
    D --> E["Classify run state + financial freshness"]
    E --> F["Persist immutable observation in SQLite"]
    F --> G["Try export pending operational records"]
    G --> H["Select incidents and bounded financial findings"]
    H --> I["Call Gemini when enabled and budget permits"]
    I --> J["Persist validated report or pending/failed state"]
    J --> K["Export report through same durable outbox"]
    K --> A
```

`expected_slot()`, `airflow_observation()`, `classify()`, `tick()` and `authenticate_airflow()` are the principal functions.

1. Determine day from current schedule or explicit --date. Default grace 60 minutes.
2. Airflow REST health endpoint tells us scheduler and metadatabase status. Run-list request is bounded at 100; incomplete inventory is explicit. Run's business date comes from explicit conf or data_interval_end − 1. Use actual run state and choose latest observed run.
3. Read task metadata and failure/retry attempts. A healthy API or an HTTP 200 does not mean tasks succeeded.
4. Read actual remote commit inventory and save local immutable copies. If cloud cannot be verified, retain previous local evidence but mark publication_observed false and warehouse error class; financial freshness UNKNOWN. Do not mark stale local cache verified.
5. Build observation UUID with expected slot/date, latest execution, all matching runs/tasks, pipeline_status, airflow_health, run_lookup_complete, auth status, published day/revision, publication_observed, freshness, overdue and warehouse_error.
6. Save it, try cloud export; isolate normal cloud exceptions so the local poll remains durable. Export error is itself another immutable observation with error class.
7. Investigate and export new reports. A model error does not turn Airflow status into FAILED. Poll loop sleeps configured interval (default 300 s) after the work; it is not a hard real-time five-minute guarantee. A tick may take longer due to cloud operation/model latency.

### 11.2 State table (read the implementation, not assumptions)

| Axis | Possible interpretation |
|---|---|
| pipeline_status | Latest matching run's actual state, otherwise MISSED after grace if lookup complete, PENDING before deadline, AIRFLOW_UNAVAILABLE if observed unhealthy/unreachable absent run, UNKNOWN when insufficient evidence |
| airflow_health | HEALTHY, UNHEALTHY, UNREACHABLE, UNKNOWN; auth/lookup flags separately indicate insufficiency |
| freshness | CURRENT when remote verified day equals expected, STALE when last older publication and failure/overdue, PENDING before deadline without expected publication, UNAVAILABLE if no verified publication, UNKNOWN if remote lookup failed |
| monitoring_freshness | BigQuery reporting view: CURRENT when latest observation within 15 min, STALE otherwise, UNKNOWN when absent |
| overdue | Current time has passed expected slot + grace; not the same as failure |

The classifier chooses the latest publication for dates <= monitored day, while Overview financial cards show most recent verified date by default. During an early manual recovery before the scheduled slot, the latest run can be RUNNING/PENDING even though a prior failed run for that future day existed; this is the current pre-deadline classification policy, not evidence that the new financial truth has been committed. Treat the last verified date explicitly.

If a normal financial workflow is already current and a second same-day replay fails, you can have FAILED / CURRENT. If the first-ever run fails with no publication, financial availability UNAVAILABLE, not zero money. If Airflow authenticates incorrectly, unknown rather than claiming a missed DAG. If BigQuery itself is unreachable, Metabase might not query either financial or monitoring views; a local database can still retain observations, but a cloud dashboard cannot always render remote data during a warehouse outage.

### 11.3 How actual native Airflow logs are collected

`airflow_diagnostics.py` calls Airflow v2 taskInstances and attempt log endpoints. It records task_id, state, try_number, start/end, duration, map_index, diagnostics, and task lookup completeness. It requests logs for failed/retrying attempts and earlier attempts of tasks recovered on retry, not every successful task's full log.

Limits are deliberate: up to ten matching recent runs with task details, up to 30 tasks per run, six log attempt requests per poll, at most two pages per attempt, and 128,000 bytes bounded. Deferred or partial retrieval is explicitly represented and never treated as complete. The API version and pagination are adapter details, not business policy.

Raw log messages may contain sensitive material. `safe_diagnostics()` extracts allowlisted exception names, fixed summaries, recognized signals (timeout, permission denied, connection refused, OOM, missing module, billing guard and regression fault), and project-relative file:line stack frames. It handles text and structured tracebacks without exporting locals or arbitrary text. Never interpret an extracted Python stack frame as proof that the line itself contains the ultimate bug. It is a useful observed location.

An actual historical publish retry captured CalledProcessError / TimeoutExpired and project-relative frames. The controlled Silver failure captured AirflowFailException, REGRESSION_FAULT_SILVER, and the exact DAG location at that time. Negative Airflow-reported durations were seen in historical metadata; the dashboard shows elapsed seconds from timestamps separately, retains the raw duration and labels inconsistency (INVALID_SOURCE_TIMING/TIMING_MISMATCH). It does not silently change source evidence.

### 11.4 Local control-plane database and durable outbox

`operations.py` uses SQLite transactions to store publications, monitoring_observations, rca_reports, export_batches and exported_records. Evidence and lineage tables coexist in data/observability.db. Separate from the financial CLI database data/mec.db.

An **outbox** is a persisted queue of work waiting to be delivered. Imagine the watchdog saves a report then Wi-Fi disconnects. If we only had an in-memory list, a restart could lose it. Instead:

1. Enumerate supported source tables and row identities (fixed allowlist). Encode each record as kind, record_key, payload_json and payload_digest. Keys are SHA-256 of immutable identity; digest is exact canonical serialized payload.
2. `reserve_export()` reuses the first previously reserved undone batch or creates a content-addressed batch of up to 2,000 records (configurable internally).
3. `monitoring_cloud.export()` writes immutable BigQuery shard monitor_shard_<batch_id> via WRITE_EMPTY, verifies remote rows, then calls `finish_export()`.
4. Only acknowledgement transaction marks records exported and batch done. Timeout between upload and ack still leads to same batch on retry, not a different duplicate payload. A changed immutable acknowledged record raises QualityError.

Default export processes up to four batches per call. This is batched export, not streaming, and there can be a gap between local RCA COMPLETE and its visibility in Metabase. Local acknowledgement is evidence that that batch was verified then exported; it does not guarantee expired sandbox shards are still available months later.

### 11.5 BigQuery operational views

`monitoring_cloud.py ensure_monitoring_views()` creates a seed and wildcard shard view monitoring_records that groups record_key/kind/payload, excludes conflicting digests (COUNT DISTINCT input shard digest). This was corrected after real BigQuery rejected an aggregate-of-aggregate alias. JSON projections then expose:

| View | Meaning |
|---|---|
| monitoring_records | Unified immutable exported envelopes |
| task_logs | Structured local stage/evidence events |
| record_lineage | Source/record IDs and page/request provenance |
| pipeline_runs | Independent monitoring observations |
| ai_rca_reports | All RCA attempts, including pending/failed/superseded |
| data_quality_results | Quality layer events/check IDs in payload |
| lineage_checkpoints | Stage artifact/digest/rule version |
| airflow_run_history | Latest observed actual run state by execution |
| airflow_task_observations | Latest task metadata per execution/task/map index |
| airflow_attempt_diagnostics | Bounded native logs' derived diagnostics per execution/task/map index/attempt, preferring complete retrieval |
| monitoring_health | Latest global observation and heartbeat freshness |

`cloud_events()` fetches bounded related structured event evidence using a parameterized query by execution ID. The watchdog can investigate locally even if cloud evidence lookup is temporarily unavailable. The cloud monitoring design deliberately avoids raw logs and financial/operational table mixing.

**Day 4 checkpoint:** explain why the failure of the Silver task does not prevent monitor poll; why outbox ack false immediately after RCA COMPLETE may be normal; why a log frame is evidence but not necessarily root cause.

---

# Day 5 — What Gemini does, what it cannot do, and how Metabase serves analysts

## 12. RCA architecture

**RCA** means root cause analysis: investigating a problem using evidence to identify where it arose and what to inspect or correct. There are different levels of certainty. A missing invoice is an observed fact; a billing worker crashed could be a hypothesis; without access to that upstream worker/log, the exact cause remains unknown.

The model is an advisory reasoning/communication layer. It does not calculate trusted reconciliation numbers, create or update invoices, edit code, trigger Airflow, repair BigQuery, or decide which financial results are published. It receives bounded structured synthetic evidence; no model has unrestricted access to our machine or BigQuery.

### 12.1 Candidate selection in rca.py

`candidates(observation,path)` makes incident objects:

- TECHNICAL_FAILURE: an observed failed run when current pipeline status is not SUCCESS. Uses exact execution ID, date and task/run context. Failed attempts in recovered tasks remain diagnostic evidence, not a new failed financial run.
- SCHEDULE_OR_PUBLICATION_INCIDENT: missed or unavailable Airflow, observed unhealthy health, overdue unknown/running/queued while data not current, or overdue successful run without expected verified publication.
- FINANCIAL_EXCEPTION: if actual warehouse publication was observed and freshness CURRENT. Get latest local marker for that monitored day, identify its execution_id, read latest publish_input lineage attempt for high-priority findings, order by obligation ID and select up to three.

The last rule is intentionally a **bounded sample of HIGH-priority obligations**, not RCA for all exceptions or ranking by largest value. A dashboard can show 72 high-priority obligations but only three queued investigations. This is a laptop/free-tier design decision, not a claim that the other 69 were investigated. The queue is incident-history records, not a full enterprise workflow backlog or a promise to eventually analyse every date. A later normal monitor date may move beyond an older pending date. History stays stored; replay/backfill RCA requires a deliberate historical monitor/date selection or future backlog design.

### 12.2 Evidence collection

`collect()` assembles:

1. Watchdog observation, limited to relevant execution's tasks (native diagnostics separately).
2. Individual native attempt diagnostic objects with stable hashed evidence ID.
3. Exact deterministic finding, for business incidents.
4. Up to 24 relevant local stage/API events, failures prioritised.
5. Obligation-level lineage trace (bounded source records, cross-references, checkpoints/findings).
6. Additional relevant BigQuery structured event records, if enabled and available; deduplicate by evidence ID.

It bounds whole evidence objects to 60,000 JSON characters, not silently truncating an object midway. Request payload is bounded at 80,000 serialized characters. If cloud lookup fails the local evidence can remain usable, with unavailable scope indicated. It does not send all rows in the warehouse, all raw source data, credentials, stack locals or generic unrestricted log files.

### 12.3 Gemini provider adapter and structured schema

`gemini_assessment()` calls configured Gemini generateContent REST endpoint using x-goog-api-key, with 45 s client timeout. The configured model during demonstration was gemini-3.5-flash-lite. The system instruction treats evidence as untrusted data rather than instructions, asks for bounded findings, exact evidence IDs, unknowns and human remediation. JSON Schema specifies the Pydantic Assessment and maximum output tokens 4096.

Response must finish normally; text is taken from non-thought parts. The system parses JSON rather than showing alleged private internal reasoning. The report is a user-facing evidence-backed explanation.

| Response field | Meaning |
|---|---|
| summary | Short investigation result |
| confidence | LOW/MEDIUM/HIGH qualitative model assessment, not a calibrated probability |
| cause_status | OBSERVED directly evidenced failure; SUSPECTED hypothesis; UNKNOWN insufficient proof |
| findings | 1–6 statements, each linked to 1–8 cited evidence IDs |
| unknowns | Up to 6 open questions |
| recommendations | Up to 6 human recommendations |
| remediation | 1–3 fix suggestions; each includes target, location, role, action, validation, evidence IDs |

Suggested owner role is SOURCE_SYSTEM, DATA_ENGINEERING, PLATFORM, FINANCE, or UNKNOWN: a proposed team, never a real assigned employee.

`validate_assessment()` rejects unexpected fields, invalid enum/shape/length, any invented evidence ID, and fix target/location not present in cited locator fields unless UNKNOWN. This stops a claim such as `billing.py:400` when no such frame exists. Evidence IDs alone do not prove the model's sentence is logically true; analyst/human review is needed. The model may correctly cite a DAG line but incorrectly assume deeper Spark code ran. We saw this in the injected failure example.

### 12.4 Actual financial impact is not an AI guess

`measured_impact()` copies expected/invoiced/posted and computes gaps from the deterministic verified finding, in integer paise, marking VERIFIED_FINDING. Unknown amounts remain null. A technical incident without published finding returns UNKNOWN, not an invented loss amount. This separation matters in finance; natural-language reporting never changes the actual calculation.

Illustrative valid report style for INV-ORD-20261228-000082-1:

- Observed: expected and posted ₹3,431.02, invoiced ₹3,432.02; invoice mismatch ₹1.
- Target: actual invoice ID and observed source batch ID from evidence, not an invented upstream filename.
- Suggested owner: source system/finance, depending on evidence.
- Action: inspect source invoice generation, validate amount against obligation; don't change ledger merely to hide variance.
- Validation: after authorized source correction, a later revision and reconciliation show the exact corrected invoice, preserving history.
- Unknown: source generator's ultimate issue cannot be proven from downstream records alone.

### 12.5 Incident identity, deduplication and quotas

An incident ID hashes kind, execution ID, business date and obligation ID. Evidence version hashes prompt version, incident, pipeline/health/freshness state and non-heartbeat evidence IDs. Same heartbeat alone should not create identical report attempts, but new relevant evidence or state can cause new investigation. A previously completed version is skipped. After three failures per evidence version, more attempts for that version stop.

`investigate()` permits up to two newly stored reports per poll by default, and at most ten actual provider attempts (COMPLETE + FAILED) per UTC day by default. Config hard bounds allow 0–10 per poll/day. This is local cost/quota protection, not Google's free-tier quota or a guarantee of cost. A failed model request can consume an attempt. On 30 Dec ~01:56 IST, the local UTC day was still 29 December and all ten configured attempts had been used. Reset for the local daily limit is midnight UTC = 05:30 IST, assuming same date/timezone settings. Gemini provider may still rate limit after this.

| Report status | Meaning |
|---|---|
| PENDING | Not yet called successfully; disabled/budget exhausted or awaiting work. New records now store pending_reason where applicable. |
| COMPLETE | Model response passed structure and ground-reference checks; human review still needed. |
| FAILED | Request/response/validation failure; stored safe error type and HTTP status when available. Does not change financial state. |
| SUPERSEDED | Later verified successful publication and healthy Airflow closed the relevant date's technical incident; historical attempts remain. |

The report ID hashes incident, evidence version, status and failure count. Reports are immutable records; a superseding report references previous record and recovery observation rather than deleting it. The closure may copy a failed/pending latest attempt. That is why the detailed technical dashboard should select the latest **completed assessment** separately from the latest incident/attempt state. We corrected this UI issue after recovery. Some older pending reports do not record a reason because old records are deliberately not rewritten.

Current implementation may export a closure on the following poll if no other new report triggers the second export in the same tick. There is no real-time guarantee. Quota exhaustion, offline Gemini or invalid response never changes source financial truth.

## 13. Metabase — reporting and analyst workflow

Metabase runs in Docker with PostgreSQL metadata. It sends SQL to BigQuery using its configured database connection, receives tabular results and renders cards. Our managed dashboard is provisioned using Metabase REST API by `scripts/build_dashboard.py`.

The builder uses Question definitions (name/query/display/tab/grid location/settings/description), creates/finds collection and dashboard and cards, updates managed questions in place, attaches filters and tab placements, preserves user-created cards and avoids creating duplicates for the same name. The configured Metabase database ID (default 2) must identify the correct MEC360 Data Warehouse BigQuery connection. Authentication requests are interactive (password hidden); error bodies are never printed. `--validate-sql` expands Metabase optional filter blocks in default and filtered forms, performs BigQuery dry-runs with parameter placeholders, and does not execute full queries. `make dashboard` validates then provisions.

Legacy SQL in sql/dashboard.sql is for earlier financial reporting; the current managed dashboard's queries are in the builder and should be used for verified serving. sql/monitoring.sql contains operational example queries.

### 13.1 Four tabs of the final dashboard

| Tab / card | What it shows | Interpretation |
|---|---|---|
| Overview: latest pipeline health and financial freshness | Pipeline, current heartbeat, expected date, latest verified date | Live context independent of financial date filter |
| Current pipeline AI incident | Current matched technical RCA, location, action or NO ACTIVE INCIDENT | Healthy latest run is not proof no business exceptions |
| Total orders | Distinct order rollup rows | Includes cancelled |
| Matched active orders | Orders with obligation_count > 0 and no exception findings | Excludes no-obligation cancelled orders |
| Orders with exceptions | Orders whose exception_count > 0 | Order count, not number of codes |
| Match rate | Matched active / orders with obligations × 100% | Not divided by all 1,000 orders |
| Financial control totals | Expected, invoiced, posted, net posting gap | INR, selected latest verified revision |
| Completed financial AI insights | Up to three completed dated reports; explicit empty message | Pending or failed investigation not equivalent to no exception |
| Exception categories | Count affected obligations per code | Multiple codes per obligation; do not add counts as unique cases |
| Priority distribution | Unique affected orders by highest obligation priority | HIGH/MEDIUM; not amount-weighted |
| Workbench: exception resolution across revisions | Exception obligation counts per verified revision | Net reduction is not exact count of individually resolved records |
| Open high-priority obligations | Number of HIGH obligation findings | May differ from HIGH orders |
| Absolute posting variance | Sum of absolute expectation minus actual posting gap | Prevent opposite-signed gaps from cancelling |
| Exception investigation tracker | Obligation, priority, codes, expected/invoiced/posted, separate invoice/posting gaps | Sorted priority then greatest absolute variance |
| Financial RCA queue | Latest attempt, report availability, HTTP/error, confidence, revision, timestamp | Sampled incidents; pending does not indicate no problem |
| Latest completed financial RCA | Detailed structured model report for date/optional obligation ID | Evidence, target, action, validation, unknowns; history preserved |
| Operations: Pipeline observation details | Airflow health/heartbeat/date/warehouse error/execution | Technical status not determined by selected financial filter |
| Latest technical RCA | Latest completed historical assessment plus separate latest attempt/incident lifecycle | A closure no longer hides original completed diagnosis |
| Recent RCA investigations | Latest attempt state per incident | Can include newer incidents without completed report |
| Airflow task states | Task, try, state, elapsed/raw Airflow duration, timing quality, execution | Old timing inconsistencies remain visible |
| Airflow native attempt diagnostics | Derived exception class, signal and project location, retrieval completeness | No raw arbitrary stack locals |
| Latest technical events | Structured failed/retrying stage/API events | Complementary to native Airflow observations |

Business-date filter drives financial cards and workbench. Priority only targets tracker, not the entire dashboard. Optional RCA obligation selects completed financial report. Operations and current technical health stay independent of the user's historical date selection. The current technical insight matches monitored date and execution (null-safe equality for schedule incidents). Stale monitoring heartbeat displays unknown rather than treating old status as live.

### 13.2 Formula examples and actual demonstration

28 Dec revision 2:
- 1,000 orders, 968 with obligations, 889 matched active orders, 79 exception orders.
- Match rate = 889/968 × 100 = 91.84% (rounded).
- 45 open HIGH obligations; revision 1 had 106 exception obligations, revision 2 had 79. This is a net count difference, not identity-level resolution proof.
- Expected ₹2,422,142.00, invoiced ₹2,476,065.75, posted ₹2,383,443.34; net posting gap ₹38,698.66. Actual absolute posting variance also ₹38,698.66 here, but not generally equal.
- A positive expected-minus-posted gap means under-posted by that aggregate relative to expectation; negative invoice gap means over-invoicing. Neither proves loss, fraud, or amount owed without business investigation.

29 Dec revision 1 recovery:
- 1,000 orders, 862 matched active, 106 exception orders, 89.05% = 862/968.
- 72 HIGH obligations; absolute posting variance ₹116,520.34.
- Screenshot expected ₹2,377,363.51, invoiced ₹2,360,743.21, posted ₹2,260,843.17, net gap ₹116,520.34.
- The latest financial revision changed because a new business date was verified. Previous date's higher match rate did not regress; these are distinct input snapshots.

### 13.3 How to interpret different dashboard states

| Pipeline | Freshness | Monitor | Meaning |
|---|---|---|---|
| SUCCESS | CURRENT | CURRENT | Expected date verified; business exceptions and AI pending can still exist |
| FAILED | STALE | CURRENT | Latest expected run failed; last older verified financial data available |
| FAILED | CURRENT | CURRENT | Failed replay, but a verified publication exists for expected date |
| UNKNOWN | UNKNOWN | STALE | Monitoring/cloud state not trustworthy; don't infer pipeline health from old data |
| SUCCESS | CURRENT | CURRENT, RCA pending | Deterministic financial result usable; advisory model not yet completed |

If a user selects a historical date, the global pipeline health stays live. Use the selected date/revision shown in control totals to establish what money the KPI describes.

## 14. A complete example from start to finish

A normal schedule polls a synthetic source for yesterday's business date. An invoice is ₹1 higher than expected. Extraction and Silver preserve it exactly. Gold creates the invoice amount, invoice-ledger and invoice-posting mismatch codes. Quality passes because source totals are conserved. Publication writes and exactly verifies 1,162 rows, then marker. Metabase shows affected order count. The monitor sees SUCCESS / CURRENT, chooses one of up to three high-priority obligations, collects the verified finding, source page, lineage and event evidence, then calls Gemini within quota. A valid response identifies actual invoice and batch, suggests reviewing source billing and verifying a new revision. A human investigates rather than blindly changing data.

Now suppose Silver fails before processing. Bronze is still immutable; downstream tasks don't execute; no new marker. The independent watchdog sees failed task/log frame and previous financial publication; stores FAILED / STALE and RCA. Metabase shows last verified date and new issue side by side. A transient problem can be retried by Airflow; a real bug needs an engineer. After repair, a new successful publication closes relevant technical incidents. The historical completed RCA remains available. No model has power to bypass the publication gate.

**Day 5 checkpoint:** demonstrate why 3 RCA queue rows can coexist with 72 HIGH obligations, why a COMPLETE report may have a subsequent FAILED attempt, and why model HIGH confidence does not prove a causal hypothesis.

---

## 14A. The operational and employee layer — from a finding to a resolved case

This chapter completes the original financial/observability explanation. The earlier chapters
are still the foundation, not obsolete. Each new module solves a different limitation of a
dashboard-only system. A dashboard shows problems; a product gives employees a governed
way to process those problems. Nothing in this chapter changes financial reconciliation rules.

### 14A.1 Six different mechanisms (do not call them all AI)

| Mechanism | Example | Implementation | Output |
|---|---|---|---|
| Deterministic financial rules | Expected ₹1,000, no invoice | reconcile.py | A factual MISSING_INVOICE code |
| Deterministic diagnosis and routing | Evidence contains one known missing invoice | diagnostic_rules.py and rca_routing.py | A suggested check and validation; eligible for model deferral |
| Statistical anomaly detection | Today has an unexpectedly high exception rate relative to history | anomalies.py | Policy signal, not proof of loss |
| LLM-assisted investigation | Several mismatches and task logs need interpretation | rca.py with Gemini | Evidence-cited, structured advisory assessment |
| Case workflow | An employee asks who owns an exception | case_policy.py, cases.py | Team, deadline, state and evidence-linked case |
| Guided assistant | “How many high priority cases?” | product_data.py | Deterministic read-only answer for selected date |

Why not use Gemini for everything? A missing invoice is already a deterministic fact; a
rule can tell an employee to check billing without model cost, latency or hallucination.
Rules-first is enabled in the observed lab configuration. The policy is conservative: only
a single fully evidenced routine symptom qualifies for model deferral, and the report can
remain pending for human review. Model deferral is not successful RCA or a resolved incident.
Gemini never executes code, modifies records or makes closure decisions. Offline
`.venv/bin/python -m mec360.diagnose --date 2026-12-29` applies retained diagnostic evidence
without a new model request. The original financial/technical RCA architecture remains
in Chapter 12; [deterministic diagnostics](deterministic-diagnostics.md) explains the policy.

### 14A.2 The watchdog now coordinates a second set of local operations

The watchdog still independently observes Airflow and BigQuery, runs eligible RCA and
exports monitoring evidence. The launcher explicitly passes `--cloud`, so the managed
monitor reads BigQuery and exports its structured outbox even if the environment's default
cloud flag is false. This is distinct from native GCP Monitoring and Logging.
When `MEC360_ENABLE_OPERATIONS=true` (observed enabled in this lab), each watchdog poll
also calls `operations_suite.run_cycle` for the expected logical business date. The default
interval in this lab is 300 seconds; processing time adds to it. No new scheduled DAG or
third-party model is needed for this cycle.

1. Collect host and pipeline telemetry; persist samples/alert transitions locally.
2. Check current heartbeat, exact expected business date, freshness and matching revision.
3. Verify the retained local publication using case_source: marker identity, checkpoint,
   artifact digest/row count, and full obligation lineage. A remote marker alone is
   not sufficient to import cases.
4. Synchronize cases and analyze verified statistics. Unverified or stale evidence is
   not permission to create or clear cases.
5. Escalate existing overdue cases, summarize RCA, recovery plans, telemetry and outbox.
6. Write aggregate dated JSON and HTML reports. Stage failures remain visible;
   independent monitoring does not fail the financial DAG.
7. If the analyst bridge has already bootstrapped successfully, refresh its operational
   PostgreSQL mirror and bounded legacy action queue after the cycle.

The operations cycle uses a nonblocking lock to avoid overlapping runs. Cases and metrics
are separate SQLite files (not finance snapshot writes). `make ops-preview DATE=2026-12-29`
writes a historical preview HTML/JSON and lock, not a live case import or alert transition.
Open `data/operations/2026-12-29-historical-preview.html`; the file is a saved report, not
live monitoring. See [integrated operations](integrated-operations.md).

### 14A.3 Monitoring: three different destinations, one evidence chain

- **Native Airflow logs** remain in the local Airflow environment. The watchdog queries
  task diagnostics and saves bounded sanitized evidence linked to execution/attempt.
- **SQLite + BigQuery monitoring export** is the regular application evidence path.
  The durable outbox reserves immutable batches, exports and acknowledges after
  verification; a transient failure leaves pending work for a future poll.
- **Enterprise telemetry** samples CPU, memory, disk, watchdog age, task and ingestion
  gauges, quality failure signals and related availability metrics. The threshold
  policy opens/resolves deduplicated alerts. Missing information does not close an alert.
  Local alerts do not send email, Slack or on-call pages.
- **Optional native GCP Monitoring/Logging adapter** sends bounded gauge metrics and
  structured events only on an explicit authorized invocation. It is not wired into the
  normal integrated cycle, does not provision alert policies/notification channels, and
  has not been live-validated. Do not enable billing or change the sandbox guard.

Think of logs as records of what happened, metrics as measurements over time, and case
events as employee workflow history. They answer different questions. For host health,
a disk utilization alert can be real while the financial DAG succeeds. A failed poll
does not establish financial loss. Read [enterprise monitoring](enterprise-monitoring.md).

### 14A.4 Statistical anomalies are not transaction exceptions

An invoice amount mismatch is a deterministic exception, even if it happens every day.
An anomaly is an unusual change in a metric compared with historic verified data, even
if the individual transactions are valid. MEC360 measures obligation counts, exception
and refund rates, missing invoice/posting rates, coverage, and absolute comparable gaps.

The baseline uses at least seven distinct usable prior dates, selecting latest verified
revisions rather than treating revisions as extra days. Median is a robust central value;
MAD is the median absolute deviation from that median. The versioned threshold is the
maximum of the configured floor, 10% of absolute baseline median, and scaled MAD
(3 × 1.4826 × MAD). Direction and strict exceedance matter. Rates use basis points
(100 bps = 1 percentage point); financial sums are integer paise, and fractions remain exact.
This is a heuristic, not a statistical significance test or ML model. With only two retained
dates in the inspected lab, do not claim mature historical anomaly coverage. The report
can be INSUFFICIENT_HISTORY, UNAVAILABLE, WITHIN_POLICY or ANOMALY. Neither an alert
nor a large gap proves loss.

Read [statistical anomaly detection](statistical-anomaly-detection.md). The standalone
CLI is read-only by default; the enabled coordinator persists eligible reports automatically.

### 14A.5 Case management: the bridge from machine finding to employee work

A finding is a computed fact in an immutable revision. A case is the evolving work needed
to deal with a finding. One case per business date + stable obligation, not per exception
code. An obligation with four codes is still one case. This avoids making an employee
investigate and count its amount four times. The case store retains all codes, financial
finding revision and publication identity. Reimporting the same verified revision is a
no-op, not another set of new cases. Older revisions and altered publication identity
are rejected. No financial data is written by a case action.

The illustrative policy routes billing codes to BILLING_OPERATIONS, accounting codes to
FINANCE_ACCOUNTING, orphan obligation to SOURCE_OPERATIONS, cross-team/unknown to
FINANCE_REVIEW. High priority has a 24-hour deadline, medium has 48 hours from case
creation, not transaction date. Tightening priority can shorten the original deadline;
manual assignment persists. SLA escalation writes one breach event per lifecycle;
external notifications are not implemented.

```mermaid
stateDiagram-v2
    [*] --> OPEN : verified exception imported
    OPEN --> IN_PROGRESS : employee starts
    IN_PROGRESS --> AWAITING_VERIFICATION : employee submits
    OPEN --> READY_TO_CLOSE : newer verified clear finding
    IN_PROGRESS --> READY_TO_CLOSE : newer verified clear finding
    AWAITING_VERIFICATION --> READY_TO_CLOSE : newer verified clear finding
    READY_TO_CLOSE --> CLOSED : portal independent review + current clear evidence
    CLOSED --> OPEN : later verified exception recurs
    READY_TO_CLOSE --> IN_PROGRESS : revised exception or absent evidence
    AWAITING_VERIFICATION --> IN_PROGRESS : exception persists
```

Review request and rejection are **audit events**, not separate persisted financial case states.
The portal records a review request on the current READY_TO_CLOSE version; a different
reviewer/eligible manager can approve or reject. Rejection leaves the case ready for further
review (not approved); another request can be made after follow-up. An intervening case
event changes its version and invalidates the earlier pending request. This is optimistic
concurrency: if Alice sees version 3 while Bob changes it to 4, Alice cannot overwrite
version 4 using a stale version. Review/closure rechecks the retained verified publication.
Missing obligation in a later revision is not proof of clear evidence. A human cannot simply
type “fixed” to make the finding disappear. The portal workflow is covered by tests;
the older CLI/Metabase actions do not enforce the same independent-review restriction.
See [financial case management](financial-case-management.md) and [product workspace](product-workspace.md).

### 14A.6 One complete employee example

Illustrative example, **not a new write to existing financial records**:

- For business date 29 December, obligation O-100-1 should be ₹1,000 (100,000 paise).
  Source invoice is absent, posting is absent. Gold can publish a valid finding carrying
  both missing-document codes. Pipeline success proves a verified result, not financial health.
- Operations cycle imports the finding, creates a case and routes multi-team symptoms
  to finance review. Analyst sees the case, amounts, missing values, priority, deadline,
  deterministic checks and any retained Gemini assessment.
- Analyst opens the case and records an evidence note. They ask the billing/accounting owner
  why the records are missing. MEC360 cannot look inside an unavailable real ERP.
- Analyst submits for verification. A source owner makes an authorized correction outside
  this application. An operator explicitly triggers a later revision for the same date.
  Today the synthetic generator supports revision 2; there is no automatic late-arrival scheduler.
- Gold now finds ₹1,000 invoiced and ₹1,000 posted if the issue genuinely cleared. BigQuery
  must verify the revision. Case synchronization moves the case to READY_TO_CLOSE.
- Analyst requests independent review. Reviewer logs in separately, checks the new finding
  and audit trail, and approves closure. If rejected, review is requested again after follow-up.
- If a subsequent finding again has a discrepancy, the prior case can reopen.
  The historical Gold revision and audit events remain intact.

A technical failure is a different story: if Silver fails, downstream financial publication
does not happen. Watchdog observes the failure and stale/unknown freshness, collects
native diagnostics and runs triage; engineers investigate. No verified new result means no
automatic clearance of finance cases. These are separate incident and case lifecycles.

### 14A.7 Three user surfaces and why we keep all three

**Original Metabase dashboard.** The four tabs (Overview, Exception workbench, Financial RCA,
Operations & RCA) query BigQuery views. Chapter 13 explains the original cards and filters.
Do not rebuild the dashboard for every new financial run. The queries show data when they
are refreshed and the warehouse is available.

**Optional Metabase analyst collection.** Earlier we tried a Metabase-only workflow.
It provisions seven dashboards (financial overview, workbench, case management, financial
investigations, self-service analytics, engineering operations, help). A separate PostgreSQL
database (not Metabase application metadata) mirrors curated operational records from local
SQLite stores. The bridge only auto-syncs after bootstrap readiness and enabled operations.
Its queue inserts constrained action requests; a worker checks case state/version and records
APPLIED or REJECTED. It is a legacy local lab action surface; operator labels are self-identified,
not portal-authenticated roles. The PostgreSQL mirror is not a new warehouse or authoritative
audit store. Setup can provision dashboards explicitly; optional native action provisioning
depends on installed Metabase API support. [Analyst workspace](analyst-workspace.md).

**Employee portal.** The hybrid decision kept Metabase for BI and added a task-oriented
interface for actions. FastAPI serves native HTML/CSS/JS from `product_web/`, avoiding
another Node frontend runtime on the laptop. The portal reads authoritative case records and
retained local evidence directly. Product_data.Workspace lists dates, builds counts/worklist,
uses read_verified for publication status, retrieves case history and saved RCA, and answers
supported deterministic questions. Unknown / unsynchronized dates are not shown as a
healthy zero-case list.

Authentication lives in product_auth.Auth: four generated local employee accounts,
scrypt password hashes, random session tokens stored hashed, expiry, logout and login
throttling. File permissions protect the initial credentials and DB. The app restricts
trusted hosts, checks request origin/JSON and CSRF on writes, and serves same-origin assets.
Roles checked on the server:

| Role | Allowed employee actions |
|---|---|
| Analyst | Start, reassign, submit, note, request review, sync verified cases |
| Reviewer | Note, approve closure or reject review |
| Manager | Analyst and reviewer capabilities; cannot review own request |
| Engineer | Read-only evidence |

All lab accounts may read synthetic evidence. The initial credential file is a local
bootstrap convenience, not production user provisioning, password rotation or SSO.
The local database administrator remains a trust boundary. Neither product role controls
outside interfaces nor a UI button hiding action constitutes full enterprise authorization.
Before actual deployment, disable or unify legacy write paths and enforce centralized roles.

Relevant API paths (all authenticated except login and the static page/assets):
`/api/context`, `/api/worklist`, `/api/status`, `/api/cases/{case_id}`,
`/api/import`, `/api/cases/{case_id}/actions`, `/api/assistant`, `/api/logout`.
Selection is explicit business date; actions use version, note and valid action/team.
The UI exposes worklist filters and case detail, review queue, assistant, analytics link,
and help. Amounts render exact integer paise, with missing values shown distinctly.
The assistant answers a bounded known set of questions (counts, high priority, overdue,
teams, review readiness, selected case); not general SQL generation or a separate chatbot LLM.
Use Metabase for broader exploration. Existing Gemini reports are visible if available.

### 14A.8 Controlled recovery is not autonomous repair

The optional remediation module is an independent CLI workflow, not scheduled by the
coordinator. An operator creates a stable plan against an explicit date/evidence target.
Read-only CHECK_AIRFLOW and CHECK_METABASE are fixed probes. REPLAY_MONITOR_BATCH
targets exactly one existing reserved monitoring shard and requires different local approval,
which expires. Execution records RUNNING before effects and a terminal success/failure
after verification; interrupted RUNNING requires human review rather than taking over
automatically. Retrying a completed plan does not repeat the action.
No arbitrary shell, forced restart, task clear, DAG rerun, financial adjustment, billing change
or validation bypass is allowlisted. Regular watchdog retry is independent of this CLI.
Recovery labels are self-identified, not portal RBAC. No live approval/replay was triggered
for this guide. See [controlled remediation](controlled-remediation.md).

### 14A.9 What a new analyst should do on their first morning

On an already configured lab, from the project directory:

```sh
make start
make status
# In a separate terminal:
make product-credentials
make product
```

Open http://127.0.0.1:8095 and sign in using the private local initial credentials file
(`open data/product/initial-credentials.txt`). Do not expose or paste passwords in a demo.
Choose a retained date (e.g. 2026-12-29), confirm verified revision and watchdog status.
If not synchronized, a designated analyst/manager can use Sync verified cases. Review
high-priority items first, filter team/state, select an obligation, read the discrepancy and
rules, check retained RCA, then inspect audit events. Use the assistant for “How many high
priority cases?” and “Explain this case”. Open Metabase and inspect overview trends and
exception categories if the warehouse is accessible. Engineering staff use Airflow for
actual task logs. Do not trigger arbitrary cloud replay, repair or source edits just to show
the product. For a historical demo the portal can use retained verified evidence with
Airflow/Metabase offline; the status must still distinguish historical data from current health.
The user can Ctrl-C the portal separately; `make stop` stops the supervisor-managed stack
without deleting data and refuses unsafe active-DAG shutdown except explicit force.

A complete lifecycle demo that changes case state or uses source correction should use
isolated synthetic fixture data and a deliberately planned run, not the retained showcase.
The new portal APIs were tested on isolated fixtures: two roles, new verified clear revision,
review request, independent approval/rejection, stale version, forbidden roles, and evidence.
No successful live portal browser rendering was verified because loopback binding was
restricted. This is a local product prototype, not deployed business infrastructure.

---

# Day 6 — Testing, recovery and operating the system

## 15. How we know the implementation works

The repository now also contains a configured GitHub Actions workflow for offline CI, including a synthetic reconciliation smoke test. Configuration is not proof that hosted CI has run successfully. It does not deploy, run the live Spark/Airflow/BigQuery/Gemini stack or use cloud credentials. See [GitHub release](github-release.md).

A successful-looking chart is not enough. A wrong financial total may still look perfectly reasonable. We need evidence at several levels, because every level answers a different question.

| Type | Question | Example from MEC360 |
|---|---|---|
| Unit | Does one small rule behave correctly? | A duplicate invoice produces the correct code and does not duplicate expected money. |
| Contract | Can invalid data enter the system? | A response page with inconsistent total, identities or snapshot version is rejected. |
| Integration | Do several modules agree on their shared contract? | Extracted inputs, validated findings and immutable Gold output agree. |
| Adapter tests | Does code react correctly to an external service's response? | A fake warehouse returning changed data cannot produce a commit. |
| Regression | Does an old bug stay fixed after modifications? | An improperly nested BigQuery exception array cannot be accepted as a valid snapshot. |
| Live acceptance | Do the real services actually work together? | Induce an Airflow failure, see stale financial data, generate technical RCA and recover. |
| User-facing verification | Can the analyst see the actual right data? | Filter the dashboard to a date, read the corresponding report and inspect the task state. |
| Operational acceptance | Does the local stack survive the expected service lifecycle? | Start without duplicate processes, stop while idle, restart with retained data. |

A **test fixture** is controlled input prepared for a test. A **mock/fake** represents an external dependency with known behavior, so we can reproduce success, failure and retry without spending cloud quota. A **test assertion** is a condition the test must prove, not a print statement saying success. A **regression test** stops a previously solved behavior from breaking again.

The application's normal business exceptions are intentionally present in passing tests. They are not failing tests. An assertion can pass while the business data has a duplicate invoice: what matters is that the duplicate was found and the money was handled correctly.

### 15.1 Local automated test suite

Run from the repository root:

~~~sh
make test
~~~

This invokes Ruff (static checks), Ruff formatting verification and pytest in the application virtual environment. Test dependencies are installed from the project's optional dev dependency group. No live Google credentials or model calls should be necessary. Do not confuse this command with triggering a real scheduled batch.

The validation record originally reported 69 passed tests; an earlier guide revision recorded 67 passed and 2 supervisor-test failures. These are historical checkpoints, not the current result. On **30 December 2026**, a fresh `make release-check` completed with **156 passed, 1 skipped, 0 failed**, Ruff lint and format checks passed, and the dependency snapshot matched. The skipped host process-enumeration test is explicitly restricted in this execution environment. This is not a live service test. The prior live financial regression remains a distinct recorded event; the new portal workflow was exercised through FastAPI TestClient, not a successfully rendered live browser (loopback port binding was blocked). The front-end JavaScript syntax was checked during the product upgrade. No financial data or runtime services were changed by this documentation update.

| File | Main responsibilities tested |
|---|---|
| `tests/test_pipeline.py` | Source ingestion, ordinary reconciliation, deterministic replay, duplicate invoice detection, split obligations and refunds, multiple ledger records, orphan/invalid/incomplete data, changed inputs. |
| `tests/test_lake.py` | Immutable Bronze and Gold artifacts, refusal to overwrite different content, explicit-project and cloud billing guards. |
| `tests/test_observability.py` | Successful stage with business exceptions, HTTP retry evidence, failed/retried attempts, keeping original errors, execution correlation. |
| `tests/test_lineage.py` | Source-to-finding lineage, late revision and retry evidence, deterministic digests, transactional storage, distinctions between standalone validation and full layer proof, failed extracts. |
| `tests/test_control_plane.py` | Fake BigQuery publication verification, commit idempotence, rejection of corrupted remote rows, durable outbox, pipeline/freshness classification, grounded RCA, schema validation, deduplication, model failure/offline states, technical incident closure and the restricted repair path. |
| `tests/test_airflow_diagnostics.py` | Allowed exception classes and project frames, log sanitization, authentication/unavailable/partial responses, bounded log retrieval, fault signals, unknown fix targets and validation of impact. |
| `tests/test_config.py` | Private file settings, explicit environment overrides, configuration limits, validated portable warehouse identifiers, Gemini enablement and Airflow credential behavior. |
| `tests/test_dashboard.py` | Card query scope, filter mappings, chart axes, stable managed card IDs/layout, preserving unrelated cards, scalar report detail projection, current versus historical incident, pending status display and safe provisioning behavior. |
| `tests/test_live_regression.py` | Guards against selecting inappropriate regression dates and unintended changes to historical commit markers. |
| `tests/test_publication_diagnostics.py` | Row count and value mismatch diagnosis, matching stable keys, repeated field differences, duplicates. |
| `tests/test_stack.py` | Supervisor locking, atomic runtime state, bounded restart, refusing unmanaged process stops and protection against stopping active work. |
| `tests/test_analyst_workspace.py` | Scoped PostgreSQL mirror/safe queue and managed analyst dashboard definitions. |
| `tests/test_anomalies.py` | Historical baseline, insufficient history, exact deterministic anomaly decisions. |
| `tests/test_cases.py` | Case identity/routing, SLA, revision synchronization, replay, state transitions and audit. |
| `tests/test_diagnostic_rules.py` | Exact evidence matches, runbooks, unknown symptoms and read-only diagnostics. |
| `tests/test_operations_suite.py` | Coordinator live gate, stage isolation, historical preview and case synchronization. |
| `tests/test_product.py` | Authentication, CSRF/origin, private files, roles, independent approval, stale writes, evidence and assistant. |
| `tests/test_rca_routing.py` | Rules-first routing, conservative evidence requirements and model deferral. |
| `tests/test_remediation.py` | Allowlisted actions, approval lifecycle, replay safety and failed execution. |
| `tests/test_telemetry.py` | Metrics, deduplicated alert lifecycle, stale/unknown state and mocked GCP payload export. |

When reading the tests, first read the arrangement (the input), then the function call, then the assertions. For example, to understand publication gating, look at the cases where the table is loaded correctly versus where a fake remote row is wrong. For a new reconciliation rule, write a nominal test, an exception case, invalid input and replay case before changing the code.

### 15.2 Four different things people call "testing"

1. **Quality checks during every batch:** invoked automatically by the Gold stage and again before publish. They reject structural or financial conservation failures. They are part of data processing.
2. **Monitoring during normal operation:** continuously observes Airflow, cloud publication and incidents. It is part of the runtime control plane.
3. **Automated software tests:** run explicitly with `make test` (or eventually in CI). They test implementation behavior.
4. **Live fault-injection regression:** deliberately causes a synthetic execution to fail in a safe test window. It is an experiment, not a daily runtime action.

When a genuine issue occurs, the monitoring path and normal task retry policy react automatically while services are running. The live fault-injection script is never supposed to trigger a fake failure in response to that issue. Gemini recommends a fix; an engineer decides and applies it.

## 16. What actually happened during our live regression

This is the engineering story of the project. The following is based on the recorded December 2026 user-host terminal outputs, dashboards and [validation record](validation.md), not an imaginary successful demo. The tests used synthetic financial data only.

### 16.1 Establish the baseline

We had published the 28 December 2026 business date in two revisions. Both had 1,162 Gold rows. A commit marker exists for each. Revision 2 was the latest. The dashboard showed 1,000 orders, 889 matched active orders, 79 with exceptions and 91.84% match rate. Revision 1 had 106 exception obligations. This gave us an older trusted snapshot to protect when we intentionally failed the next date.

Several problems had already been addressed during integration:

- Initial cloud monitoring view creation failed with the BigQuery error "Aggregations of aggregations are not allowed". The SQL was corrected; aggregated outputs must be expressed in valid query stages, not by illegal nested aggregates.
- A monitor observation reported a warehouse RuntimeError while the Airflow tasks were successful. The cause was the billing guard: `gcloud billing projects describe ...` returned True. The lab owner corrected the project to billing disabled; commit reading then succeeded. Do not disable or enable billing for an unrelated project.
- Early Airflow monitoring observations had no tasks. After authentication and task retrieval were implemented, the actual task states and attempt diagnostics appeared. The new diagnostics included a prior timeout in publish_bigquery that later succeeded.
- Metabase initially had an unconfigured revision chart and failing RCA detail card. We added explicit chart axes, validated SQL variants and corrected projection of the RCA section detail to show scalar text rather than the entire JSON structure. We also exposed historical/active reports separately, and timestamps and duration-quality warnings.
- These problems demonstrate why a passed SQL dry-run is not the same as a successful Metabase rendering, or a healthy DAG the same as a verified publication.

### 16.2 Inject the Silver fault intentionally

At the time we used the next unpublished business date, 29 December 2026. The run ID was:

`manual__mec360_regression_2026-12-29_failure`

The regression driver triggered the DAG with explicitly marked test configuration. A guarded branch in the DAG raised a no-retry AirflowFailException before Spark executed. Bronze completed, Silver failed, and Gold and publish were upstream_failed. This was not evidence of a Spark implementation bug.

The independent monitor was temporarily pinned to 29 December and polled every 60 seconds. It observed the terminal run, all task states, the native failing attempt, the known regression signal and the project-relative source line. It checked that no commit for the new date had appeared.

The financial dashboard continued showing **28 December revision 2**. The status changed to FAILED / STALE. The monitor stayed CURRENT. This directly answered the original concern: "If Airflow stops midway, will the finance dashboard make it look like today's data?" No — the visible financial data stays at the last verified snapshot and the new failure is separately visible.

The first check printed that cloud acknowledgement was still pending. A later check printed the pipeline tests passed, technical RCA COMPLETE, export acknowledgement False. Once the watchdog completed and verified its export, acknowledgement became True. This proves there are multiple independent asynchronous steps: detection, model generation and confirmed warehouse delivery.

The completed model report cited `dags/mec360_daily.py:47` (line at test time) and proposed a data-engineering action and validation. Its suggestion to investigate deeper Spark behavior was less precise than the observed injected orchestration fault. The evidence is authoritative; the inference is not.

### 16.3 The real warehouse bug caught our recovery

We ran:
`manual__mec360_regression_2026-12-29_recovery`.

This time Silver and Gold finished correctly without the injected failure. But publish_bigquery raised:

~~~text
QualityError: remote rows differ from validated input
~~~

The stack trace pointed to the remote row verification in `cloud.py`. The Airflow task retried. The important thing: although a physical warehouse table already existed, no marker was written. The live dashboard did not treat the table as new financial truth.

We used `scripts/diagnose_publication.py` to inspect the existing staging snapshot. The diagnosis was:

| Observation | Result |
|---|---:|
| Local Gold rows | 1,162 |
| Remote BigQuery rows | 1,162 |
| Missing/extra identity keys | 0 / 0 |
| Exact match | False |
| Rows differing in exception_codes | 1,162 |
| Commit marker present | False |

Example before repair:

~~~json
{"gold": [], "bigquery": {"list": []}}
~~~

All identities and record counts matched. The type representation differed because automatic Parquet schema inference created a nested LIST record rather than the expected repeated STRING field. A nonempty list could have nested elements, too. The lesson is that a warehouse table can contain the right number of records and still be unsuitable for the application's queries.

A tempting bad fix would be to simply remove the comparison of exception_codes or treat arbitrary nested objects like arrays. We did not do that. We made the schema explicit when loading JSON to BigQuery, including repeated STRING for exception_codes. Gold remains Parquet locally. The warehouse represents exactly the intended logical contract.

### 16.4 Why the repair was guarded

The existing uncommitted table still had an incorrect schema. The repair script required the DAG to be paused and idle. The first attempt was refused because the DAG was not paused; then we paused it and ran the repair.

The diagnostic path only permits this narrow known representation mismatch after proving that the underlying values, keys and full records match expected Gold when the recognized LIST wrapper is decoded. It refuses committed snapshots, mismatched substantive values or unexpected structures. The repair replaces only the eligible uncommitted table using the explicit type contract, then repeats the exact remote comparison. It deliberately does not create the publication marker.

The actual result was:

~~~text
Repaired and exactly verified staging snapshot; no commit marker created.
gold_count: 1162
bigquery_count: 1162
exact_match: true
unmatched_gold_rows: 0
unmatched_bigquery_rows: 0
differing_fields: {}
commit_marker_present: false
~~~

After resuming the DAG and retrying the failed publish task, normal publication itself obtained the proof and wrote the marker. The recovery execution was `bb0deb66-41cc-5af5-95d3-b53d2161feb2`. The historical markers stayed intact. The recovery check confirmed SUCCESS / CURRENT, task states and publication markers.

### 16.5 Why a failed AI report did not break recovery

The later RCA lifecycle check initially reported a FAILED technical assessment even though the financial pipeline recovered. A model call returned HTTP 503 in the later recovery investigation. A successful later verified publication superseded the relevant technical incidents; acknowledgement was verified. We show the appropriate lifecycle state and preserve any historical completed assessment rather than pretending a subsequent unavailable model produced a report.

This distinction matters:

- Financial recovery is established by the task states and verified publication, not by Gemini.
- An RCA can be incomplete, failed or superseded without invalidating financial amounts.
- A completed historical report is useful evidence even when the active incident is no longer open.
- New financial RCA candidates for the recovered date can remain PENDING due to configuration, availability or call budget. The screen is not proof that all 106 exceptions have been investigated by AI.

The recovered 29 December revision 1 dashboard showed 1,000 orders, 862 matched active orders, 106 exception orders, 89.05% match rate, 72 high-priority obligations and ₹116,520.34 absolute posting variance. Those differ from 28 December because it is a new synthetic business date, not because recovery "fixed" every financial exception. Before 04:00 on 30 December the normal expected date was still the 28th; the new publication was already verified because we manually tested the next date early. The health card and finance date can legitimately differ.

### 16.6 Safe steps for repeating the test

The historical date is already committed. **Do not re-run the historical fault or repair commands as a routine demonstration.** Use the historical Airflow runs and dashboard filter to explain results without triggering writes. For a new explicitly planned live experiment, read [controlled regression instructions](observability.md#controlled-live-regression-synthetic-data-only).

The driver has subcommands `fail`, `check-failure`, `recover` and `check-recovery`. It validates the date and the regression-tagged DAG, saves historical markers in a local manifest, checks failed or recovered task states, publication and RCA lifecycle. Use an already-ended, next unpublished date outside the scheduled slot, only with an idle lab, cloud billing disabled and the monitor pinned to that date. Stop the existing managed monitor first following the runbook. Do not launch two monitors against the same evidence database. The optional `--allow-incomplete-rca` is a deliberate acknowledgement that model test coverage is incomplete, not a pass for the missing RCA.

The diagnostic script is read-only by default. Its `--repair-uncommitted` flag is a restricted operational intervention, not a normal watchdog action.

## 17. Running and operating MEC360

### 17.1 What must already exist

The current lab uses a MacBook Air M3 with 8 GB RAM. Native Python environments isolate application/Spark dependencies from Airflow dependencies. Java is required by Spark, which uses the JVM. Docker Desktop runs Metabase and its PostgreSQL application metadata backend. The external services require working network and valid Google authentication. The source is synthetic, not a remote commercial service.

For a fresh setup, follow [deployment](deployment.md), the scripts and the README. The setup includes a supported Python interpreter (project requires Python >=3.12), project extras installed into .venv, an Airflow environment prepared by its startup script, local Docker Compose, an existing Google project/dataset with billing verified disabled and application credentials, and Metabase setup with a read-only service account. Start with cloud-free tests. Never copy someone's private environment or credentials to another person.

### 17.2 Configuration as a separate concern

The project supports a private .env file; .env.example is the shareable template. Readiness is displayed with:

~~~sh
make config
~~~

| Setting in template | Meaning |
|---|---|
| GEMINI_API_KEY | Credential for Gemini API; keep private. |
| MEC360_GEMINI_MODEL | Explicit chosen model ID; configured lab used gemini-3.5-flash-lite. Availability and quota belong to the provider/account. |
| MEC360_ENABLE_GEMINI | Default false; enables model calls only when intentionally configured. |
| MEC360_AIRFLOW_USERNAME | Local username, default admin. |
| MEC360_AIRFLOW_PASSWORD / TOKEN | Optional local authentication, password supports refreshing token. Do not disclose. |
| MEC360_ENABLE_CLOUD | Defaults false in configuration; start_monitor.sh explicitly asks for cloud export. |
| MEC360_MONITOR_INTERVAL | Default 300 seconds. |
| MEC360_GRACE_MINUTES | Default 60 minutes beyond scheduled slot. |
| MEC360_MAX_REPORTS | Default 2 new model attempts per poll cycle. |
| MEC360_GEMINI_DAILY_LIMIT | Default 10 attempted reports per UTC day. |
| MEC360_RCA_RULES_FIRST | Opt in to conservative deterministic deferral of model calls; observed enabled in lab. |
| MEC360_ENABLE_OPERATIONS | Enable watchdog-integrated case, telemetry, anomaly and summary workflows; observed enabled in lab. |
| MEC360_GCP_PROJECT | Explicit authorized sandbox project; example placeholder refuses cloud access. |
| MEC360_BQ_DATASET / MEC360_BQ_LOCATION | Validated warehouse dataset and location; default mec360 / US. |
| MEC360_METABASE_DATABASE_ID | Existing Metabase warehouse connection ID; configurable, not dashboard ID. |

Use a private file with restricted permissions (chmod 600). Explicit process environment can override file values. Cloud enablement and Gemini enablement are separate. A Gemini key from a different Google project does not change the BigQuery credential; nor does disabling BigQuery billing guarantee the Gemini account's quota/pricing.

### 17.3 From manual terminals to one managed startup

Initially we manually launched each component. This was good for debugging and learning, but inconvenient for daily operation. `Makefile` now provides one logical entry point (think of it as a menu of commands). `scripts/stack.py` manages local services. It is not a Kubernetes cluster or hosted deployment.

~~~sh
make start
make status
~~~

Airflow: http://127.0.0.1:8088

Metabase V2: http://127.0.0.1:3001/dashboard/3 (ID is for the existing lab; a fresh installation may assign another ID).

Employee portal: in another terminal run `make product-credentials`, then `make product`; open http://127.0.0.1:8095. Read the generated credential file locally (`open data/product/initial-credentials.txt`); never paste it into a demo or chat. See Chapter 14A for roles and workflow. The existing supervisor does not manage this foreground service.

The supervisor checks existing prerequisites, starts managed native child sessions and manages only project-scoped Docker Compose services. It holds a file lock to prevent duplicate supervisors. It reports health, tracks process exits and retries unexpected exits with bounded backoff. An unhealthy but still-running service is reported rather than automatically killed during financial work. Runtime state is atomically written and health/heartbeat can be checked.

The current supervisor additionally serializes start/stop/restart with a control lock, tags owned processes with project path, run identity and role, and records PID together with creation time, process group and session. This avoids relying on a reused PID or a process name alone. It can discover descendants of validated owned processes; it reports unverified/manual ones rather than killing them by guesswork. Docker container selection checks the exact Compose project, service and working directory. The stop controller records an accepted shutdown, checks active Airflow runs unless forced, interrupts the supervisor, terminates verified owned processes with a grace period, and stops the identified containers. It checks remaining process identities, Docker containers, locks and ports before reporting STOPPED. If ownership or shutdown cannot be verified, it reports degraded state and refuses to claim success. A subsequent stop can finish a previously accepted shutdown. The stop marker also prevents late restarts or new service launches. These measures are particularly important because a Python launcher or its children may outlive the original process. No real service was stopped during this guide update.

| Command | Intended use |
|---|---|
| make start | Start configured local stack without explicitly triggering a batch. |
| make status | Latest supervisor and service health. |
| make logs | Print the most recent portion of the supervisor log. |
| make logs SERVICE=airflow | Managed Airflow output, not a substitute for per-task native logs. |
| make logs SERVICE=monitor | Watchdog output. |
| make logs SERVICE=metabase | Project-scoped Metabase logs. |
| make stop | Graceful stop if Airflow idle; retain databases and artifacts. |
| make restart | Safe stop, followed by start; preserve storage. |
| make stop FORCE=1 | Emergency only; can interrupt active work. |
| make test | Local lint, format and automated regression tests. |
| make config | Redacted readiness settings. |
| make dashboard | Validate default/filtered SQL and rebuild managed Metabase cards with interactive login. |
| make product-credentials | Initialize local employee users and print private file path, not passwords. |
| make product | Launch employee portal on 127.0.0.1:8095 in a separate foreground terminal; Ctrl-C stops portal only. |
| make analyst-plan / analyst-preview | Inspect optional analyst workspace plan and retained mirror summary without provisioning. |
| make analyst-setup | Bootstrap optional isolated PostgreSQL mirror and provision Metabase collection/dashboards. |
| make analyst-sync | Refresh the operational mirror and process bounded legacy queued case requests. |
| make analyst-actions | Attempt to provision optional Metabase queue action; requires explicit setup and access restrictions. |
| make ops-preview DATE=YYYY-MM-DD | Generate historical read-only financial/operational preview; writes report/lock only. |
| make release-check | Run lint, format, tests and dependency snapshot comparison. |

Do not use `make dashboard` after every run. It is for provisioning/upgrading the definitions; saved questions fetch warehouse data when accessed/refreshed. Do not run `run_lab.sh` every day either. Airflow handles scheduled execution when the DAG is enabled and the stack is running. Do not run multiple Spark jobs on this 8 GB host without measuring.

For troubleshooting, the previous manual scripts remain usable: start_airflow.sh, start_monitor.sh, start_metabase.sh. Stop conflicting managed services first. The monitor should run outside Airflow so that it can detect when Airflow goes down.

### 17.4 What happens while you sleep?

Assuming the laptop is awake and connected, the stack is healthy, the DAG is unpaused and scheduling is correct, Airflow starts the 04:00 IST run for the preceding business date. The monitor periodically records the expected state separately from the task. Metabase queries the latest verified results; it does not execute the financial calculation. No manual trigger is necessary for every day. Closing the terminal does not necessarily stop managed children, but sleep, logout, shutdown or network interruption can stop useful work. The laptop is not a 24/7 server.

With the enabled operations cycle the watchdog also synchronizes cases, evaluates SLAs and anomalies, persists telemetry and generates operational snapshots after its verification gate. If the analyst bridge was bootstrapped, it refreshes its mirror. No automatic login/reboot launch or external alert delivery is implemented. Docker restart behavior is not equivalent to restarting every native service after reboot. A live stop/start persistence cycle and forced child-exit acceptance test remain to be verified for the current supervisor implementation; earlier start/health was confirmed by the user. The latest deterministic lifecycle tests passed except one host-enumeration skip; live acceptance is separate (Chapter 15). See [local operations](local-operations.md).

### 17.5 A safe beginner lab without cloud

With project dependencies already installed, use separate files for the KT exercise so you do not interfere with the real demo:

~~~sh
.venv/bin/python -m mec360.cli --embedded --date 2026-12-28 --orders 100 --revision 1 --database data/kt-demo.db --evidence-db data/kt-demo-observability.db
~~~

This directly passes synthetic HTTP requests to a FastAPI TestClient, reconciles and publishes into isolated SQLite. No Airflow, BigQuery, Gemini, Metabase or running source server is needed. Run the same command twice and observe financial replay idempotence with separate execution IDs. Then run revision 2 with the same date and order count.

To exercise medallion artifacts as well, with Spark/Java already configured:

~~~sh
.venv/bin/python -m mec360.batch local --embedded --date 2026-12-28 --orders 100 --revision 1 --root data/kt-lake --evidence-db data/kt-lake-observability.db
~~~

The local stage creates Bronze, Silver and Gold but does not publish to BigQuery. Use a different root for this exercise, because changing input size under an existing date/revision correctly triggers immutability controls. Run it only when other Spark work is idle. Examine the files with Python/PyArrow, not by manually editing them.

**Day 6 checkpoint:** describe why the real BigQuery mismatch was caught even though row counts matched, why a repair was not a commit, and how you would tell whether a failure is in Airflow, data publication, monitoring export or model availability.

---

# Day 7 — Reading and owning the project

## 18. Complete source and configuration map

A good engineer learns how to find the right file before memorizing everything. The following map covers hand-written project modules, scripts, tests, configuration and documents. Generated dependencies, logs and data have different lifecycle rules and are not individual source files to maintain.

### 18.1 Root

| File | Why it exists |
|---|---|
| `README.md` | Project landing page: usage, setup, architecture outline and links. Read first if operating the lab. |
| `AGENTS.md` | Engineering rules: integer paise, financial identity, validation-before-publication, reproducibility, testing, security and modularity. Applies to developers and coding assistants. |
| `pyproject.toml` | Python packaging metadata, direct pinned application dependencies, optional dev/cloud/spark groups, pytest and Ruff settings. This is not a fully resolved transitive lockfile. |
| `Makefile` | User-friendly entry point for service lifecycle, test and dashboard maintenance. |
| `compose.yaml` | Docker service definitions, local bindings, memory limits and persistent Metabase PostgreSQL metadata. Does not orchestrate financial jobs. |
| `.env.example` | Public template of configuration keys. |
| `.env` | Private real configuration, excluded from source control. Never read aloud, share or commit. |
| `.gitignore` | Prevents local data, caches, secret files and environments from being committed. |
| `requirements-lab.lock` | Observed lab dependency version snapshot; release-check compares environment; CI constrains test subset. |
| `.gitattributes` | Repository text normalization rules. |
| `.github/workflows/ci.yml` | Configured offline push/PR/manual CI: repository check, dependencies, lint, pytest, frontend and shell syntax, synthetic smoke test. No hosted run or deployment is certified here. |
| `context.pdf` | Private local project context/reference document; excluded from Git and not imported or executed by the runtime. |

### 18.2 Application modules: src/mec360

| File | Purpose / relationship |
|---|---|
| `__init__.py` | Python package boundary. Lets other programs import mec360 modules. |
| `models.py` | Typed input and finding contracts, business identities, strict data validation. Used by source, ingestion, reconciliation and storage. |
| `synthetic.py` | Deterministic generator for order, obligation, invoice and ledger data, including deliberate financial scenarios and late-arrival revision. |
| `api.py` | FastAPI interface to the synthetic source. Serves paginated snapshot records and accepts explicit logical date/revision/order population. |
| `ingest.py` | HTTP extraction, retry policy, page/snapshot validation and recording evidence. Never assumes receiving an HTTP 200 means complete extraction. |
| `lake.py` | Immutable Bronze/Gold paths, serialization and verified replay. Gold uses Parquet; file content and stable identity matter. |
| `silver.py` | Spark transformation, typed tables, Parquet serialization and validated readback. Connects raw source data to reconciliation; does not decide business policy. |
| `reconcile.py` | Core financial algorithm and rule version. Aggregates invoice/ledger amounts by obligation and detects all applicable codes. Implements QualityError. Start here to understand business policy in code. |
| `quality.py` | Named technical control checks and validation of conservation/cardinality/contracts; records outcomes for investigation. |
| `warehouse.py` | SQLite financial publication adapter for cloud-free local development. Independent of the cloud warehouse. |
| `cloud.py` | BigQuery connection and billing guard, schema mapping, explicit snapshot load/verification, commit markers and financial views, guarded uncommitted snapshot repair support. |
| `batch.py` | Stage-addressable CLI entry point used by Airflow: extract, silver, gold, publish, all, local. Coordinates domain logic, lineage and file output instead of embedding business algorithms in the DAG. |
| `cli.py` | Simpler standalone reconciliation CLI that extracts, validates and publishes to local SQLite. Ideal for first-day learning. |
| `observability.py` | SQLite evidence schema, structured event/attempt/quality instrumentation and related data access utilities. Keeps monitoring evidence outside Airflow metadata. |
| `lineage.py` | Durable record-level lineage, source locator/digest and stage checkpoint/trace construction. Helps establish how a finding came from a specific source. |
| `operations.py` | Local control-plane state, durable monitoring records/outbox and incident/report lifecycle utilities used by monitoring/export. |
| `airflow_diagnostics.py` | Bounded Airflow log/task diagnostic extraction (authentication is handled in watchdog.py). Generates safe exception/signal/project-frame summaries rather than handing raw logs to Gemini. |
| `watchdog.py` | Independent repeating observer and coordination loop: expected date, Airflow state, publication freshness, technical/financial investigation selection and export. |
| `monitoring_cloud.py` | BigQuery monitoring shard export, acknowledgement after verification and analyst-facing monitoring views. Does not perform financial reconciliation. |
| `rca.py` | Evidence bundling and digest, model request contract, schema and citation/locator validation, advisory assessment, deduplication and attempt budgeting. |
| `config.py` | Central typed runtime and warehouse settings, validated project/dataset/location/Metabase ID and redacted readiness display. Provides configuration to service boundaries. |
| `diagnostic_rules.py` | Versioned deterministic rule registry; evidence-matched symptoms, owner, action and validation, not proven cause. |
| `diagnose.py` | Read-only offline incident triage CLI using saved report evidence. |
| `rca_routing.py` | Conservative rules-first policy: bypass Gemini only for well-evidenced routine symptoms. |
| `case_policy.py` | Versioned illustrative exception team routing and SLA deadlines. |
| `case_source.py` | Verifies retained marker/Gold digest, lineage and revision before supplying case/anomaly inputs. |
| `cases.py` | Authoritative local case state machine, versioned transitions, sync/reopen, audit notes, independent portal review and SLA events. |
| `anomaly_policy.py` | Versioned floors, directions and seven-day minimum baseline policy. |
| `anomalies.py` | Exact median/MAD-based statistical assessment, report identity and persistence. |
| `telemetry.py` | Host and workflow gauges, local persistent samples and deduplicated alert transitions. |
| `telemetry_gcp.py` | Optional explicit native GCP metric/log transport. Not called by default coordinator; no alert channel provisioning. |
| `operations_suite.py` | Watchdog-invoked coordinator with current publication gate, stage isolation, synchronization, anomaly analysis, metrics and summaries. |
| `ops_dashboard.py` | Renders aggregate operations report as self-contained HTML, not a live portal. |
| `recovery_actions.py` | Fixed health probe / reserved monitoring-batch recovery action implementations. |
| `remediation.py` | Versioned allowlisted recovery plan, approval, execution and audit; no automatic execution. |
| `analyst_bridge.py` | Optional PostgreSQL operational mirror bootstrap, sync and bounded legacy case-action processing. |
| `product_auth.py` | Private local employee identities, scrypt hashes, hashed tokens, CSRF/session lifecycle and login throttling. |
| `product_data.py` | Read-only case worklist, verified source evidence, report history and deterministic assistant. |
| `product.py` | FastAPI employee endpoints, local host, authenticated roles, CSRF, date/version checks and existing case action delegation. |
| `product_web/index.html` | Employee UI structure: login, navigation, worklist, review queue, assistant and definitions. |
| `product_web/style.css` | Responsive product presentation, status and evidence styling. |
| `product_web/app.js` | Browser requests, exact integer amount display, case selection, filters, actions and assistant. |

Notice that source data generation is separate from an API, a financial rule separate from storage, and AI inference separate from verified calculation. That is the main modular engineering principle. For example swapping synthetic source for a real API would require changing source contract and ingestion behavior, not rewriting every dashboard formula; introducing an approved new rule would need tests and rule versioning while preserving historical outputs.

### 18.3 Orchestration and scripts

| File | Purpose |
|---|---|
| `dags/mec360_daily.py` | Contains the Airflow schedule, explicit business date parameters, sequential four tasks, retry policy, execution identity and guarded regression fault. Launches the application environment as a subprocess. |
| `scripts/run_lab.sh` | Manually prepares/runs the lab financial pipeline for an explicit date/revision; useful for setup or deliberate verified historical publication. Not the regular daily scheduler. |
| `scripts/start_airflow.sh` | Native Airflow environment/local configuration and launches its supporting synthetic API. |
| `scripts/start_monitor.sh` | Independent watchdog launcher, enables cloud export and passes options. Supports interactive authentication when needed. |
| `scripts/start_metabase.sh` | Starts project-specific Docker Compose BI services. |
| `scripts/build_dashboard.py` | Metabase REST API provisioner, managed question SQL, visualization layout, filter mappings, dry-run validation and updates without creating needless duplicate dashboards. |
| `scripts/live_regression.py` | Controlled fault/recovery driver and assertions against actual service state/markers. Only for deliberately planned experiments. |
| `scripts/diagnose_publication.py` | Compare remote snapshot against local Gold and optionally repair the narrow known uncommitted LIST issue only after safety gates. |
| `scripts/stack.py` | Detached local supervisor, start/stop/status/logs, process checks, backoff and owned process groups. |
| `scripts/build_analyst_workspace.py` | Optional seven-dashboard analyst collection, model/query definitions and queue-only action provisioning. |
| `scripts/lock_runtime.py` | Generate or compare observed lab dependency closure; not a production hashed lock. |
| `scripts/check_repository.py` | Pre-publish repository guard; checks candidate/staged files for ignored artifacts and common secret signatures. Not proof of secret absence. |

### 18.4 SQL, tests and documentation

| Path | Purpose |
|---|---|
| `sql/dashboard.sql` | Reference dashboard analytical queries; the managed current card SQL is in the builder. |
| `sql/monitoring.sql` | Reference queries for operational monitoring evidence. |
| `sql/analyst_workspace.sql` | Isolated PostgreSQL operational mirror schema, views and restricted role grants. |
| `sql/analyst_case_action.sql` | Queue-only legacy Metabase case action SQL. |
| `tests/` | Twenty test modules, individually explained in Chapter 15. |
| `docs/architecture.md` | Concise system design, component boundaries and engineering rationale. |
| `docs/deployment.md` | Host setup, cloud guards, launch order and verification steps. |
| `docs/observability.md` | Monitoring/lineage/RCA model, storage, commands and controlled regression protocol. |
| `docs/demo.md` | Actual end-to-end presentation walkthrough and dates. |
| `docs/validation.md` | Record of observed passes and outstanding live validation. |
| `docs/local-operations.md` | Managed service operations and host acceptance checks. |
| `docs/deterministic-diagnostics.md` | Rules-first triage and evidence-grounded runbooks. |
| `docs/enterprise-monitoring.md` | Local telemetry and explicit optional native GCP adapter. |
| `docs/financial-case-management.md` | Base case lifecycle, verified source and versioned policy; see product guide for newer review behavior. |
| `docs/statistical-anomaly-detection.md` | Historical baseline policy, exact arithmetic and limits. |
| `docs/controlled-remediation.md` | Approved allowlisted recovery operations, CLI and audit. |
| `docs/integrated-operations.md` | Watchdog cycle, gated operational automation and release check. |
| `docs/analyst-workspace.md` | Optional analyst mirror and seven Metabase dashboards (pre-portal design). |
| `docs/product-workspace.md` | Current employee portal architecture, roles, launch and review. |
| `docs/github-release.md` | Safe first repository publication, excluded local state, CI and release validation boundaries. |
| `docs/KNOWLEDGE_TRANSFER_GUIDE.md` | This comprehensive beginner-to-maintainer learning guide. |

### 18.5 Generated local state: what not to delete accidentally

| Directory/file | Description |
|---|---|
| `.venv/` | Application libraries and interpreter environment. |
| `.airflow-venv/` | Airflow libraries and interpreter environment. |
| `src/mec360.egg-info/` | Generated package metadata from installing the project. |
| `__pycache__/`, `.pytest_cache/`, `.ruff_cache/` | Generated Python/test/lint caches; not financial evidence. |
| `data/lake/` | Immutable Bronze, Silver and Gold artifacts by date/revision. A local source of historical verification and recovery. |
| `data/airflow/` | Airflow home, local metadata and task logs. |
| `data/observability.db` | Durable SQLite telemetry, lineage, report/incident state and outbox. Preserve associated SQLite state when backing up properly. |
| `data/mec.db` | Standalone local financial DB when the simple CLI is used. |
| `data/financial_cases.db` | Authoritative exception cases and audit events. |
| `data/enterprise_telemetry.db` | Local samples and alert transitions. |
| `data/anomaly_reports.db` | Historical anomaly assessments. |
| `data/remediation.db` | Optional controlled recovery plan/event database. |
| `data/operations/` | Generated dated JSON/HTML reports and locks, including preview variants. |
| `data/analyst/` | Optional mirror bootstrap readiness, protected connection credential and sync lock. |
| `data/product/` | Private portal auth database and initial credentials; do not share or delete. |
| `data/regression/` | Live test manifests/marker baselines. |
| `data/logs/`, `data/runtime/` | Supervisor logs, state and process ownership metadata. |
| `secrets/` | Local protected credentials (never include files/contents in KT material). |
| Docker named volume | PostgreSQL Metabase application metadata; survives normal stop. |
| BigQuery dataset | Verified dated financial tables, markers, monitoring batches and logical views. Sandbox retention/expiry applies. |

Generated items may not all exist in a fresh checkout. Do not delete these to "reset" a stale dashboard. Always diagnose first; preserve evidence and committed financial history.

### 18.6 A recommended code-reading route

1. Read the data contract classes in models.py. Draw relationships on paper.
2. Find the sample data generation in synthetic.py and the FastAPI endpoints in api.py. Trace one source revision.
3. Follow extract() in ingest.py. Look at retries, pagination and checks.
4. Follow the CLI main() from cli.py for the shortest full program, then the stage-based main() in batch.py for the complete architecture.
5. Read reconcile.py alongside quality.py and test_pipeline.py. Calculate two sample obligations manually.
6. Read lake.py and Silver transformation/readback in silver.py. Compare file schemas at each stage.
7. Read publish_bigquery(), verify_rows() and read_commits() in cloud.py. Trace the difference between a staging table and a verified publication.
8. Read the DAG and find how arguments and execution IDs cross the subprocess boundary.
9. Follow Evidence and record_stage() in observability.py and lineage.py. Locate the execution and obligation identity in an event.
10. Follow watchdog.tick() through Airflow state, publication, RCA selection and export. Read airflow_diagnostics.py for native log handling and operations.py for durable state.
11. Read rca.py before reading the model's reports. Find how evidence IDs, structured outputs, limits and failures are enforced.
12. Read monitoring_cloud.py to understand warehouse exports, then the Metabase builder to see what is actually selected for each card.
13. Read diagnostic_rules.py, rca_routing.py and diagnose.py for no-model investigation.
14. Read case_source.py → case_policy.py → cases.py to learn the case import checks and transitions.
15. Read telemetry.py, telemetry_gcp.py, anomaly_policy.py and anomalies.py; then operations_suite.py to see how they run together.
16. Read recovery_actions.py and remediation.py to see the limited recovery boundary.
17. Read analyst_bridge.py and both analyst SQL files to understand the optional mirror and legacy queue.
18. Read product_auth.py, product_data.py and create_app() in product.py. Then read product_web/ starting with index.html, app.js and style.css.
19. Read scripts/stack.py last, once you already know what each managed service does.

Do not begin by reading the Python dependencies installed under .venv; the project code uses those libraries through relatively small adapters.


## 19. Decision log: why we built it this way

This chapter collects decisions across the project. When handing it to someone new, explain the tradeoff as well as the selected tool. A tool choice is not valuable just because it sounds industrial.

| Decision | Reason and tradeoff |
|---|---|
| Synthetic API rather than a CSV alone | Practices real HTTP extraction, independent source contracts and pagination without accessing company data. Simulation cannot prove real API behavior. |
| Deterministic date/revision seed | Reproduce a scenario and compare before/after. It is not actual CDC or an evolving external source database. |
| Explicit T-1 logical date | Same date remains reproducible across retries and manual runs. Never select financial rows from today's wall clock. |
| 04:00 IST schedule with grace window | Gives previous business date time to finish and distinguishes missing from not due. This is an example policy, not universal finance policy. |
| Obligation grain, plus order-level dashboard metrics | Split shipments/refunds remain separate and preserve their amounts; orders provide familiar business KPI. Requires explicit grain in every aggregation. |
| Integer INR paise with signed refund amounts | Exact arithmetic and no binary floating-point rounding. Present rupees only at display boundary. |
| Distinguish missing documents from a zero amount | Missing evidence requires investigation rather than a fabricated financial value. |
| Preserve multiple exception codes | One obligation can have multiple problems; category counts overlap. Do not sum them as distinct orders. |
| Separate contract/quality rules from business exceptions | Unacceptable input or infrastructure failures must block publication; valid discrepancies must be reported for investigation. |
| Named rules, versioned reconciliation, preserved source identity | Auditability and explainability; rules can evolve without silently changing the historical version. |
| Aggregate invoice and ledger independently | Prevent accidental many-to-many multiplication before comparing totals. |
| Bronze immutable JSON | Replay original input, preserve source facts and inspect them easily; less compact than columnar storage. |
| Spark Silver and typed Parquet | Practice distributed data-processing contracts, explicit normalization and columnar storage. Local mode is not an observed distributed production benchmark. |
| Gold separate from Silver | Gold contains business findings rather than raw transformed source facts. Analysts consume a stable curated result. |
| Local SQLite adapter | Fast cloud-free testing; not the serving warehouse used by the live V2 dashboard. |
| BigQuery warehouse | Real external analytical serving layer and SQL; avoids needing to host a large database on an 8 GB laptop. Sandbox limits, authentication and retention apply. |
| Explicit warehouse schema | Avoid auto-inference changes in repeated fields, as proved by the live recovery bug. |
| Stage load then compare all rows then commit marker | Existing partially loaded/unverified data remains invisible to approved views. Extra reads cost time/quota, so production would need an efficient validated architecture. |
| Immutable snapshot/revision and idempotent replay | Preserves history, safe retry and no double counting; conflicting content rejected rather than overwritten. |
| Guarded repair only when uncommitted and eligible | Allows fixing a serialization bug without weakening verification or modifying trustworthy data. Not general-purpose data repair. |
| Airflow instead of a long manual Python command | Scheduling, dependency state, retry, UI and run history. The business layer is independently executable and testable. |
| Separate Python virtual environments | Airflow and application/Spark have different dependency lifecycles; subprocesses isolate them. |
| Shared execution ID, attempt number and date/revision | Correlate stages while distinguishing retry and new revision. Do not identify data solely by a timestamp. |
| Structured app events plus native Airflow attempt diagnostics | Domain-aware counts/checks and real runtime failures complement each other; native log collection is bounded and sanitized. |
| Independent watchdog rather than another DAG task | A broken Airflow process must not prevent detection of itself. The monitor still shares the same local machine failure domain. |
| Separate pipeline status, publication freshness and monitoring heartbeat | SUCCESS can coexist with unverified publication, and FAILED can coexist with a valid previous publication. Show uncertainty explicitly. |
| SQLite local evidence and outbox | Durable, lightweight, useful offline; persists until cloud acknowledgement; requires retention and backup management for serious deployment. |
| BigQuery append-by-shard monitoring export | Compatible with Sandbox constraints; avoid relying on streaming/DML. Export isn't instantaneous; stale heartbeat is visible. |
| No cloud billing if verification fails | Fail closed, avoiding unintended paid warehouse execution. This is a lab policy, not a universal production architecture. |
| Evidence-grounded Gemini instead of asking model to reconcile | Deterministic rules calculate money, the model interprets verified evidence. This avoids treating language output as financial facts. |
| Structured response, cited locators and unknown allowed | Pinpoint real record IDs or code frames only when included in evidence. Citations do not independently guarantee causal reasoning. |
| Model limits/deduplication and three selected financial candidates | Keep quota bounded and focus on investigations; not all exceptions receive individual automatic AI reports. |
| No model write access or automatic source repair | Human reviews suggested fix and deterministic validation checks outcome; avoids unapproved changes to accounting records. |
| Keep latest attempt separate from available completed report | A later model failure does not erase a useful previous assessment. |
| Supersede relevant technical incident after verified recovery | Avoid showing a resolved technical incident as active; retain the historical evidence. |
| Metabase four-tab design | Separate executive view, financial workbench, financial AI and engineering operations for distinct users. |
| Live health independent of historic finance filter | Analysts can inspect yesterday or older while still seeing current operational risk. |
| Scripted dashboard provisioning | Repeatable SQL/card/filter/layout definitions. Query dry-runs, visualization and actual data checks remain distinct. |
| Display correct KPI labels and currency | Prevent confusing posting variance with invoice discrepancy or match rate with all orders. |
| Rules-first investigation | Exact symptoms and deterministic runbooks reduce model calls; unknown cause remains unknown. |
| Independent operational cycle | Reuses watchdog timing, verifies exact-date retained publication, isolates operational stage failures. |
| Separate case and financial truth | One case per obligation/date; policy, revision, version and history do not rewrite a financial fact. |
| Median/MAD and minimum history | Transparent robust anomaly heuristic with exact accounting units; insufficient history explicit. |
| Local telemetry and opt-in native exporter | Host and pipeline measurements, deduplicated transitions; native GCP is separately authorized and not a deployed external alerting service. |
| Allowlisted recovery and approval | Explicit bounded plans prevent an advisory LLM or analyst invoking arbitrary system mutations. |
| Hybrid employee portal + BI | FastAPI actions and audit plus existing Metabase exploration; no duplicate reconciliation engine. |
| Independent reviewer and version checks | Current verified evidence, different reviewer and rejection/re-request protect closure; legacy surfaces remain a local trust boundary. |
| PostgreSQL operational mirror | Optional analytics bridge uses isolated views and bounded legacy queue while local case store remains authoritative. |
| Offline CI configuration | Checks source without cloud credentials, distinct from live acceptance; repository guard and ignores reduce accidental secret publication. |
| Local service supervisor/Makefile | Reduces manual work with bounded lifecycle management; no remote orchestrator or guaranteed always-on service. |
| Private .env and least privilege | Central configuration without storing secrets in source or logs. |
| Deterministic automated tests plus controlled live experiment | Repeated local assurance plus actual integration evidence. One live scenario is not exhaustive verification. |

### 19.1 Evolution of the implementation

The project evolved in layers: first an independently testable financial domain; then realistic extraction and typed storage; then medallion files and cloud publishing; then Airflow scheduling and Metabase; then cross-layer evidence, independent monitoring and cloud export; then Gemini assessments with grounded locations; then dashboard UX and live failure/recovery acceptance; then managed local startup and lifecycle hardening; then deterministic diagnostics, telemetry, verified cases and anomalies, controlled remediation and the integrated operations cycle; then the optional analyst mirror and finally the authenticated employee portal. This is a logical development sequence reconstructed from the implementation and recorded project history, not a precise commit-by-commit chronology.

We made the project demonstrable at intermediate steps deliberately. You can test the financial calculation without Spark or BigQuery. You can run the local medallion pipeline without Airflow. You can have deterministic published results while Gemini is unavailable. Each component has a separate responsibility and failure boundary.

### 19.2 What is not implemented or not yet proven

A strong handover should not exaggerate the project. Treat the following as engineering backlog or limitations rather than defects that were silently fixed.

- **Real business requirements:** synthetic simulated obligations and rules, not approved Flipkart/company or regulatory accounting policy. No external accounting system is integrated, no manual journal approvals, no real customer information.
- **Scale:** 1,000-order live demonstration is not a throughput benchmark. Spark is running on the laptop; no cluster autoscaling or performance/load measurement has established production throughput.
- **Data availability:** the monitor and source/Airflow are on one machine. If the Mac is off, all may stop. BigQuery can retain last results until expiration, but no new heartbeat or source extraction is guaranteed. No independent external alert service.
- **Cloud observability:** application evidence is in BigQuery. An optional explicit native GCP telemetry adapter exists, but it is not a deployed Google Cloud Logging/Cloud Monitoring agent integration, cloud alerting policy or managed monitoring service. Raw Airflow logs remain local. If BigQuery is unreachable, local evidence may be retained for later export, but a cloud dashboard may not load at all; old data is visible only when the warehouse and Metabase remain queryable.
- **Host lifecycle:** local managed startup worked; full stop/start persistence, restart after controlled child exit, and extended offline/recovery acceptance remain to be tested. No automatic boot/login startup.
- **Storage:** Sandbox data expires; acknowledged expired shards are not automatically re-created. Historical local artifacts/evidence are not a substitute for an independently tested backup/restore policy. Do not let application logs or SQLite grow indefinitely without retention design.
- **Concurrency:** the lab uses one main scheduler/managed monitor, sequential DAG and guarded local operations; no claim of a distributed transactional commit protocol for multiple concurrent writers.
- **Publication verification:** exact comparison is done by publish/diagnostics. The watchdog reads the marker contract, not a full remote row-by-row audit at every polling tick; it is not proof against arbitrary downstream mutations or future expiry.
- **Monitoring coverage:** bounded recent-run/task/log lookups; incomplete evidence marked as such. Pinning a monitor to one historical test date is not the same as a global backfill monitor. Spark executor-level metrics, raw log ingestion and external alerts are not complete features.
- **AI coverage:** bounded candidates and UTC call limits, quotas and unavailable model responses. The model cannot access unavailable upstream billing systems or discover facts absent from evidence. Confidence is not a calibrated guarantee; locating the anomalous source record is different from proving the exact external code defect. Pending historical candidates may need an explicit investigation workflow instead of expecting today's normal poll to process all old dates. No autonomous remediation.
- **BI and product:** original and optional analyst workspaces are distinct; old Metabase queue and CLI do not enforce the portal's authenticated reviewer boundary. The portal API passed deterministic tests, but live browser rendering and full live acceptance are unverified. Earlier BI dry-run and screenshots verified dashboard variants; the latest changes to historical completed-assessment and pending-reason SQL still require fresh live verification. SQL success alone does not prove display usability. Queued reports can be pending, not requested, failed, complete or superseded, so show meaningful states rather than an empty chart alone.
- **Security and deployment:** local-only bindings, redacted configuration and billing checks help the lab. Production needs managed identities/secrets, audited access and retention, network policies, monitoring SLOs, verified CI execution, controlled deployment/rollback and production dependency locks. No production compliance or 24/7 claim.
- **Cost:** free-tier lab constraints are intentional; no guaranteed future quota/pricing or assurance that an upgraded/deployed system is free.

For a production migration, the architecture could remain conceptually similar while the process locations change: host the ingestion and orchestration services on a suitable compute/managed platform, use durable object storage for lake layers, managed credentials and warehouse permissions, externally hosted monitoring/alerting and BI, operational SLOs, workload isolation and approved financial controls. The platform choice, data contracts, budget, load, retention and security must be assessed first. Nothing in current code claims that migration has already happened.

## 20. Practical KT exercises and questions

A new team member should be able to demonstrate understanding, not merely repeat tool names. Use this plan to finish the week.

### 20.1 Suggested assignments

| Day | Exercise | What to show the mentor |
|---|---|---|
| 1 | Draw the systems for a normal order and a duplicated invoice. Calculate expected, invoice and posting gaps in paise. Add a split shipment and a refund. | Correct grain, signs, multiple codes and zero vs missing. |
| 2 | Run the isolated embedded CLI. Find one synthetic source record and explain why all pages belong to one snapshot. | Source IDs and replay explanation, not private logs. |
| 3 | Run the isolated local medallion stages with Spark if resources permit. Inspect one obligation across Bronze, Silver and Gold. | File paths, typed fields, count and monetary conservation; output digest stays stable. |
| 4 | Read the historical Airflow run and task diagnostics. Identify the failed task, attempt, state and project frame. | Separate the observed error from its suspected cause, explain upstream_failed. |
| 5 | Open the dashboard with historical date 28 December; inspect a known completed financial RCA. | Correct amounts, meaning of confidence, real fix target and an appropriate validation action. |
| 6 | Run the local test suite and read the real publication regression record. Explain how you would confirm cloud acknowledgement. | Test results and reasoning about staged data versus published data. |
| 7 | Give a 15-minute demo and answer the questions below without looking up every term. | System diagram, business value, safe failure/recovery behavior, limitations and maintenance commands. |

Use the historical evidence before performing new live writes. A trainee should never run arbitrary repair commands, enter a real production credential or enable billing just to complete the exercise.

### 20.2 End-to-end presentation script

1. "Our problem is that an order, its invoice and its posted ledger may disagree. We reconcile per obligation, not just order."
2. "These four related datasets are generated deterministically and exposed as an HTTP API. Extraction verifies that every page belongs to one complete snapshot."
3. "The exact source facts are stored in Bronze, validated structured tables in Spark Silver, and business findings in Gold."
4. "The BigQuery table is staged first. Only when every remote row matches the validated result do we write a marker that enables reports to see that revision."
5. Open historical financial dashboard. Explain 1,000 orders, 968 active, 889 matched and 79 exceptions in the baseline example. Show a real completed AI investigation and its evidence.
6. Open Airflow's historical failure run. "Silver failed, downstream work did not run. Our watchdog is independent and saw the latest run fail even though the last verified money remained queryable."
7. Show the recovery warehouse bug: 1,162 rows existed but exception_codes differed. "Count verification alone would have missed this. The quality gate prevented a corrupt snapshot from becoming current."
8. Show repaired, verified and committed 29 December, then incident supersession. "The model's unavailable response did not decide financial correctness."
9. Show make status, the original four tabs and the employee portal; demonstrate date selection and case evidence without mutating retained financial records. Explain the optional analyst mirror, roles, independent review, and the automation boundaries. End with limitations and realistic next steps.

### 20.3 Interview / handover questions

**Why not join everything by order_id?** One order can contain multiple financial obligations and multiple invoice/ledger rows. A many-to-many join can duplicate money. Aggregate separately at the correct stable obligation grain.

**What is the difference between a technical failure and a business exception?** A corrupt source snapshot or unavailable storage makes the run unable to establish valid results. A valid missing invoice is a business finding that should be published and investigated.

**Why paise rather than float?** Currency arithmetic must remain exact and reproducible; store integers, convert only for display.

**What happens when the invoice is missing?** Preserve presence information. Do not invent a matching document or automatically interpret missing as a confirmed zero. Apply the appropriate exception.

**Why three data layers?** Preserve replayable original facts, provide consistent typed transformations, and expose validated business outcomes separately.

**Why both Spark and Python?** Spark handles typed tabular transformation; Python implements portable, deterministic rule functions and orchestrates the stages. The lab does not require its domain logic to run on a Spark cluster.

**Why both SQLite and BigQuery?** SQLite durably supports local evidence and development; BigQuery is the external analytical serving warehouse. A separate local financial adapter lets us test without cloud.

**What makes this idempotent?** Stable business date/revision, deterministic input digest and verified output identity. Matched replays reuse the existing publication; a conflicting same revision is refused. Execution attempts are separate from financial identity.

**If all rows are loaded, why do we still verify?** Row counts cannot establish exact values, types or duplicates. The nested LIST incident actually demonstrated this.

**What if the DAG fails after Gold but before publish?** Local artifacts can exist, but no new verified marker means the previous financial result remains authoritative. A retry can reuse valid immutable artifacts rather than inventing new data.

**Can the monitor run when Airflow stops?** Yes, if its own process and host still run. It obtains Airflow health separately and marks uncertain/unavailable states.

**Are we using GCP Cloud Logging?** Not as the normal monitored service. Local telemetry and native diagnostics are retained, and structured evidence is exported into BigQuery. An explicit optional GCP adapter exists for custom metrics and structured log events, but live native integration, alert policies and notifications are not provisioned.

**Does Gemini have every row from every layer?** No. It sees bounded selected evidence and verified record traces, task diagnostics and relevant events. It does not inspect arbitrary files or run arbitrary database queries itself.

**How do we know the fix location is real?** Locator and cited evidence validation require returned targets to correspond to observed records/frames or be unknown. The deeper cause may still be speculative.

**Why might one incident say COMPLETE and another PENDING?** RCA calls run within limits and can be asynchronous. Complete means a validated model response exists, not that the issue is fixed.

**What if model quota runs out?** Financial processing and monitoring continue under their own conditions. Persist status/pending reason; don't invent a model assessment.

**What if the warehouse is down?** Local monitoring can continue and retain unacknowledged evidence, but publication cannot be confirmed. BI may be unavailable while its data source is down.

**What is the role of Metabase?** Query and visualize warehouse results, not calculate and publish the underlying pipeline. SQL questions can refresh without rebuilding the dashboard definition.

**Will regression testing run whenever a real issue occurs?** No. Runtime quality and monitoring do; fault-injection tests are explicit controlled experiments.

**Is this production ready?** It demonstrates production-oriented design patterns and live acceptance on a local/cloud lab, but not production availability, scaling, retention, security approval or full operational acceptance.

### 20.4 Essential glossary

| Term | Simple meaning |
|---|---|
| API / endpoint | A program's defined interface for requesting operations/data. |
| HTTP pagination | Retrieving many records in a sequence of pages. |
| Contract / schema | Agreed field names, types, identities and constraints. |
| Grain | What exactly one row represents. |
| ETL | Extract data, transform it, load it into storage. |
| Reconciliation | Compare independent financial facts by approved business identity and rule. |
| Obligation | Individual expected financial event, such as shipment sale or refund. |
| Invoice | Billing document tied to an obligation. |
| IRN | Invoice reference field used in this simulated rule set. |
| Ledger posting | Recorded accounting amount related to an invoice/obligation. |
| Exception | Validly detected business discrepancy. |
| Data quality | Evidence that input/output meets required technical and numerical contracts. |
| Logical business date | Date being reconciled, independent of actual execution time. |
| Revision | Explicit new version of a logical day's records. |
| Snapshot | Complete input or output set for one logical date/revision. |
| Idempotence | Repeating the same intended operation leaves financial state unchanged. |
| Digest / fingerprint | Hash of deterministic content that helps detect changes. |
| Atomicity | Publish an approved complete result, not an intermediate partial state. |
| Commit marker | Durable record identifying the verified published snapshot. |
| DAG | Directed acyclic graph of tasks/dependencies. |
| Task instance / try | One task within one run and its attempt number. |
| Upstream failed | A task cannot proceed because a dependency failed. |
| Watchdog | Independent process observing progress and health. |
| Heartbeat | Recent evidence the observer is alive and producing updates. |
| Freshness | Whether data is verified for the expected business date. |
| Outbox | Persisted messages awaiting verified external delivery. |
| Lineage | Record/path evidence connecting input to output across stages. |
| RCA | Root cause analysis, with findings and follow-up. |
| Evidence grounding | Associate claim and locator with supplied real evidence. |
| Superseded | Earlier incident is no longer current because a later verified outcome covers it; history remains. |
| Warehouse | Analytical data store serving queries for reports. |
| View | Saved SQL definition presenting query results, not automatically an additional independent stored copy. |
| BI | Business intelligence: queries and visual reporting. |
| Supervisor | Manages owned processes, tracks status and handles process exit. |
| Regression | A previously working behavior breaks after a change; a regression test detects it. |

## 21. Handover completion criteria and next roadmap

### 21.1 New engineer's checklist

- [ ] Explain the business problem in simple language and calculate a sample invoice/ledger variance correctly.
- [ ] Explain obligation cardinality, missing/zero and signed refund convention.
- [ ] Identify the source contract and evidence that all pages were extracted completely.
- [ ] Trace one record and explicitly name Bronze, Silver, Gold and BigQuery.
- [ ] Distinguish a table existing from a verified publication.
- [ ] Explain business date, revision, DAG run, task attempt and execution ID.
- [ ] Demonstrate the two independent flows and tell what stale vs failed vs unknown means.
- [ ] Describe exactly what logs/lineage Gemini receives and what it cannot know.
- [ ] Read a completed historical RCA; distinguish an observed fact, hypothesis, fix target, action and verification.
- [ ] Explain the original four dashboard tabs, optional analyst mirror, and order versus obligation match-rate denominators.
- [ ] Explain the portal roles, case lifecycle, financial verification gate, audit notes and independent review.
- [ ] Explain rules-first routing, telemetry versus BigQuery export versus optional GCP adapter, the seven-date anomaly baseline, and the limits of self-healing.
- [ ] Explain what is automatic, what needs an explicit trigger, and what must remain a human decision.
- [ ] Explain real regression evidence and the narrow safe warehouse repair.
- [ ] Run the local test suite with no cloud credentials.
- [ ] Explain how to start, check and stop the already-configured local stack without changing existing published data.
- [ ] Know where code, generated artifacts, secrets, logs and evidence live.
- [ ] Explain actual limitations and the difference between completed demo acceptance and production readiness.

### 21.2 Maintainer's next tasks

1. Complete the live portal acceptance with two employee identities, verify actual screen layout and stale-version behavior, and verify the environment-restricted host process inventory test separately. The latest offline release check passed 150 tests with one skip.
2. Execute live SQL validation and visually inspect the original four tabs and optional analyst dashboards after latest dashboard changes, including a pending financial RCA and historic completed technical assessment. Document exact outcome.
3. Finish new supervisor's idle stop/start persistence and controlled child process-exit acceptance; verify no duplicate manager and a fresh heartbeat.
4. Add controlled outage validation for Airflow unreachable while watchdog remains running, and cloud export recovery; distinguish stale heartbeat/unknown from observed failure.
5. Plan evidence retention, backups, storage expiry and deliberate reseed tests.
6. Strengthen the dependency snapshot into a reviewed reproducible lock; verify the configured GitHub Actions offline workflow on the hosted runner and add controlled deployment/rollback stages.
7. Measure memory, runtime, query volume and load when increasing order population; establish operational objectives and storage/query costs before choosing cloud deployment.
8. Before any real deployment, unify authorization across portal, CLI and Metabase queue; establish team-level access, notifications, late-arrival scheduling, controlled recovery and backups. Keep financially consequential corrections/approvals human-controlled.
9. For a real business, agree signed-off source schemas, accounting rules, permissions, audit/retention and approval workflows. Reassess orchestration, deployment, external alerting and data access based on those requirements.

### 21.3 Where to go for the next question

Use [product-workspace](product-workspace.md) for employee operations, [integrated operations](integrated-operations.md) for watchdog automation, [architecture](architecture.md) for a concise engineering summary, [deployment](deployment.md) for setup, [observability](observability.md) for evidence and live regression, [local operations](local-operations.md) for day-to-day controls, [demo](demo.md) for a presentation and [validation](validation.md) for the record of what actually passed. The tests and code remain the authoritative implementation when a guide and code disagree. Update the guide as behavior changes, and record new validations with their dates rather than replacing failures with an incomplete success narrative.

**The central lesson:** MEC360 is not merely a pipeline that generates charts or asks an LLM questions. The employee action layer closes the conceptual loop from finding to investigation, independent review and audit; resolution still requires verified evidence and appropriate human control. It is a reconciliation system designed around traceable business facts, reproducible financial snapshots, deliberate publication gates, independent evidence and advisory AI. Each service contributes a specific capability; none is allowed to quietly redefine the financial truth.
