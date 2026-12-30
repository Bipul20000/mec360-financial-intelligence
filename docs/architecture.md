# MEC360 2.0 — System architecture

## 1. Goal and system boundaries

A finance analyst needs to know whether the expected obligation amount was
invoiced and posted correctly, and whether the result is fresh enough to use.
A data engineer needs to know whether the pipeline ran, which stage failed,
what evidence supports the failure, and what to inspect next. MEC360 handles
these as two independent workflows.

The application is a synthetic order-to-ledger reconciliation simulation.
It does not implement real Flipkart or regulatory policy, true month-end
accounting close, external source remediation, or a full double-entry ledger.

## 2. Actual deployed architecture

```mermaid
flowchart LR
  subgraph MAC["Mac host — local lab"]
    S["Service supervisor<br/>Makefile + stack.py"]
    A["Airflow scheduler / API / DAG processor"]
    API["FastAPI synthetic sources<br/>orders · obligations · invoices · ledger"]
    B["Bronze<br/>immutable JSON"]
    SI["Silver<br/>PySpark typed Parquet"]
    G["Gold<br/>validated obligation findings"]
    L["SQLite observability<br/>events · lineage · reports · outbox"]
    W["Independent watchdog"]
    M["Metabase<br/>Docker"]
    P["PostgreSQL metadata<br/>named Docker volume"]
    S -. starts and supervises .-> A
    S -. starts .-> W
    S -. starts Compose .-> M
    A -->|"orchestrates"| API
    API -->|"paginated logical snapshot"| B
    B --> SI --> G
    API -. correlated requests .-> L
    B -. stage evidence .-> L
    SI -. stage evidence .-> L
    G -. checks and lineage .-> L
    A -->|"REST task state and attempt logs"| W
    W <--> L
    M --- P
  end
  subgraph CLOUD["Google Cloud — BigQuery Sandbox"]
    X["Staging snapshot<br/>explicit schema"]
    C["Verified commit marker"]
    F["verified_findings<br/>verified_orders · revision history"]
    O["Immutable monitoring shards<br/>operational and RCA views"]
    X -->|"exact remote multiset verification"| C
    X --> F
    C -->|"visibility gate"| F
  end
  AI["Gemini API<br/>structured advisory assessment"]
  G --> X
  C -. verification evidence .-> L
  W -->|"read commit markers"| C
  W -->|"retryable outbox export"| O
  W -->|"bounded synthetic evidence"| AI
  AI -->|"validated report"| W
  F -->|"read-only queries"| M
  O -->|"read-only queries"| M
```

Solid arrows show data/control interactions; dashed arrows show supervision or
evidence. The supervisor is not a dependency of the financial business rules.
PostgreSQL stores Metabase application metadata, **not** financial results.
The local SQLite CLI demo financial adapter is also not the cloud warehouse.

## 3. Financial pipeline

| Layer | Code | Contract |
| --- | --- | --- |
| Source | synthetic, API, models | Explicit business date, revision, paginated counts, unique source IDs |
| Bronze | ingest, lake | Complete immutable JSON snapshot |
| Silver | silver | Typed validated Parquet datasets |
| Gold | reconcile, quality, lake | Stable obligation grain, named checks, immutable result |
| Publish | cloud | Exact warehouse row multiset verification, then immutable marker |
| Serve | verified BigQuery views | Latest verified revision per date; history retained |

The DAG tasks are `extract_bronze` → `spark_silver` →
`reconcile_quality_gold` → `publish_bigquery`. Schedule: 04:00 IST,
T-1; catchup disabled, one active DAG run, two retries with two-minute delay
for retryable failures. Manual replay takes explicit date and revision.

### Business rules and numerical correctness

Every shipment or refund obligation has a stable ID. A split shipment is
another obligation; a cancelled order may have zero obligations. Refunds are
negative. Expected, invoiced and posted amounts are integer INR paise;
conversion to rupees is for presentation only. Invoice/ledger data is aggregated
independently at obligation grain to avoid join multiplication.

Exception codes include missing/duplicate invoice, missing IRN under the
synthetic `irn_required` flag, invoice amount mismatch, missing/posting amount
mismatch, invalid posting reference, orphan obligation and cross-ledger
mismatches. Preserve all codes; priority is policy version 1.0.0. A valid
business exception is a published finding, whereas incomplete extraction,
invalid source identities, invalid signs or non-conserved control totals are
technical quality failures.

### Publication and idempotency

Identity is (business date, revision, input digest, rule version); execution
UUID identifies an attempt, not a new financial revision. Bronze and Gold
artifacts reject changed content under the same path. Before publishing, Gold
is re-derived against actual Silver. BigQuery uses a fixed schema with
`exception_codes STRING REPEATED` and `WRITE_EMPTY` for new immutable snapshots.
Verify row count and complete canonical row multiset. Only then create
`publication_commit_YYYYMMDD_rN`; `verified_revisions` joins marker and snapshot
identity and `verified_findings` chooses latest revision per date.

Retries of identical input reuse the snapshot and marker. Failed staging
snapshots have no commit marker; the only deliberate replacement path is a
paused, idle, **uncommitted** known-format repair with exact content proof.
A malformed wildcard table schema can still disrupt warehouse view queries
until repaired, so the commit gate is a financial visibility guarantee, not
a general guarantee of dashboard availability. Demo scale is 1,000 orders.

## 4. Independent operational workflow

The watchdog runs outside Airflow, polls health, DAG runs and tasks, retrieves
bounded native attempt logs, reads verified warehouse commits, classifies
freshness, persists observations, and exports them through a durable outbox.
Native logs are transformed into allowlisted exception types, signals and
project-relative frames, not arbitrary raw text or secrets.

Operational identity: observation ID, stable execution UUID, task/attempt,
business date, revision, stage checkpoint and source/obligation identifiers.
The monitor independently tracks latest run state, financial publication
freshness and heartbeat freshness. Unknown/unavailable states are not assumed
to be success. Monitor failure can leave BigQuery stale and is distinguishable
from financial failure when the BI warehouse remains available.

```mermaid
sequenceDiagram
    participant A as Airflow
    participant B as BigQuery financial
    participant W as Independent watchdog
    participant L as SQLite / outbox
    participant G as Gemini
    participant M as Metabase
    A->>A: Bronze succeeds; Silver fails
    A-->>W: Failed task / native log diagnostics
    W->>B: Read verified commit markers
    B-->>W: Previous date remains latest verified
    W->>L: Persist FAILED / STALE evidence
    W->>G: Bounded grounded evidence
    G-->>W: Structured finding, fix target, action
    W->>L: Validate and store report
    L->>B: Export operational shard
    M->>B: Query financial and operational views
    Note over M: Old verified financial data + current technical incident
    A->>B: Corrected run uploads and verifies new snapshot
    A->>B: Commit marker
    W->>B: Observe new publication
    W->>L: SUCCESS / CURRENT; supersede incidents
    L->>B: Export recovery observation and incident state
    M->>B: Refresh latest verified publication
```

## 5. Gemini RCA

Financial RCA traces verified exceptions across source records, pages, Bronze,
Silver, Gold and publication checkpoints. Technical RCA uses execution/task
state, structured stage events, native log frames and timing/quality signals.
The model returns structured summary, findings, confidence, cause certainty,
unknowns, evidence IDs, suggested fix target/location/owner, action and
validation step. Financial impact is measured deterministically, not estimated
by the model. Citation and target/location validation rejects unsupported
references; semantic correctness still requires human review. Gemini can
return 503 or exhaust quota independently of a healthy financial pipeline.
Reports are immutable historic attempts; recovery supersedes incidents.
No AI access to write financial data, execute commands or change code.

## 6. Analyst experience

| Tab | Purpose |
| --- | --- |
| Overview | Latest independent service health, financial freshness, current technical AI insight, financial KPIs and completed financial AI summaries |
| Exception workbench | Revision comparison, high priority obligations, posting variance and full exception tracker |
| Financial RCA | Investigation queue, selected obligation's completed assessment and evidence |
| Operations & RCA | Native attempt diagnostics, task state/timing, latest technical RCA and investigation history |

Financial filters select verified business dates; live monitoring does not use
that filter. Match rate uses matched active orders / orders with obligations;
categories may overlap. Net posting gap is expected minus posted; absolute
posting variance sums obligation-level absolute gaps. A zero posting gap does
not eliminate invoice defects.

## 7. Host and cloud responsibilities

Local Airflow standalone, Spark, source API and watchdog are development services;
Metabase/PostgreSQL run using Docker caps on an 8 GB M3 laptop. BigQuery is real
cloud storage/serving; the local supervisor cannot ensure availability while
the Mac sleeps or is powered off. The sandbox expires tables/views; local lake
and evidence are the retention source, and controlled reseeding is required
for expired exports. All service endpoints bind to loopback; private .env and
ADC are not committed. The billing guard fails closed. Gemini plan/quota is
separate. Read-only BI credentials do not grant publication rights by design.

## 8. Production roadmap (not implemented)

A real deployment would require always-on compute, managed Airflow metadata,
distributed durable object storage, genuine source authentication and CDC,
partitioned/clustered warehouse tables, secret manager, least-privilege review,
data retention and backup/recovery, external alert delivery, on-call workflow,
period close authorization, CI/CD, full dependency locks, monitoring SLAs,
load and cost benchmarks, and explicit financial policy approval. The local
lab does not claim 24/7 availability, production financial compliance or
real customer-data safety.
