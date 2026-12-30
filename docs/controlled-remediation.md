# Controlled remediation — allowlisted recovery operations

This independent local module adds a recovery approval/audit workflow. It does not
alter the existing stack lifecycle, Airflow DAG, financial reconciliation rules,
publication gate, dashboard, case state, RCA, or regular outbox worker. It is not
an autonomous repair agent. An operator explicitly executes a plan; no LLM receives
shell or write access.

## Operations and risk policy 1.0.0

| Action | Risk | Actual behaviour |
|---|---|---|
| `CHECK_AIRFLOW` | Read-only | Probe fixed local health API; verify scheduler and metadata DB, plus DAG processor when present |
| `CHECK_METABASE` | Read-only | Probe fixed local API and check `status=ok` |
| `REPLAY_MONITOR_BATCH` | Approval required | Re-export exactly one existing reserved monitoring shard, verify remote rows via the existing immutable loader, then acknowledge locally |

Local probes allow up to three attempts with 1s and 2s backoffs, bounded HTTP request
timeouts, no redirects or proxy environment use; authentication denials stop retries.
Airflow auth-required is not healthy and no tokens are collected by this command.
A healthy probe verifies service health only, not the Financial DAG or publication.
The outbox action performs one application-level export attempt per approved plan;
its existing cloud client/job timeout and retry behavior still applies, not a hard
end-to-end wall-clock deadline. It preserves the existing fail-closed billing guard.
No new batch is reserved, no financial snapshots or views are changed, no billing/API
configuration is changed. A verified remote mismatch or failure never acknowledges
local pending data. Already-completed batches are checked against their local export
acknowledgment records (not a fresh remote availability check).

Not allowlisted: arbitrary shell commands, automatic service restarts, Airflow task
clears or DAG reruns, financial adjustments, deleting or overwriting data, changing
billing, weakening validations or marking a business case resolved.

## Lifecycle and controls

- `PLANNED`: a stable ID binds versioned action, logical business date, fixed evidence
  path, actor, request ID and (if relevant) exact reserved batch digest. The business
  date labels the operational request; an existing outbox batch may contain records
  across dates, and the action never selects or republishes financial records.
- `APPROVED`: only for a write-bearing cloud action, a different local operator label
  must approve. Approval expires after 30 minutes. Read-only probes need no second
  approval, but still require an explicit execute action.
- `RUNNING`: saved transactionally before side effects, preventing concurrent execution
  of the same plan. A crash leaves it RUNNING for manual review; no automatic takeover.
- `SUCCEEDED`/`FAILED`: records actual verification result; repeated execution of a
  terminal plan returns the existing result instead of repeating operations. A new
  deliberate request ID is required for another attempt. All transitions are recorded
  in the independent `data/remediation.db` audit history.

Actor labels are self-identified local strings, not authenticated identities. This is
an educational separation-of-duties workflow, not production RBAC, tamper-proof audit
or signed authorization. No service or financial recovery is inferred from a batch
replay. The regular watchdog may independently acknowledge the same immutable batch;
that race is safe because the record identities and payloads are rechecked before ack.

## Commands

Inspect existing pending batches without creating a plan or writing data:

```sh
.venv/bin/python -m mec360.remediation pending
```

Plan a read-only local service health check, then use the returned plan ID:

```sh
.venv/bin/python -m mec360.remediation plan --action CHECK_METABASE \
  --date 2026-12-29 --actor engineer
.venv/bin/python -m mec360.remediation execute --plan-id PLAN_ID --actor engineer
.venv/bin/python -m mec360.remediation history --plan-id PLAN_ID
```

If the existing outbox has a pending batch and the operator has authorization for
cloud access:

```sh
.venv/bin/python -m mec360.remediation plan --action REPLAY_MONITOR_BATCH \
  --date 2026-12-29 --batch-id BATCH_ID --actor engineer
.venv/bin/python -m mec360.remediation approve --plan-id PLAN_ID --actor reviewer
.venv/bin/python -m mec360.remediation execute --plan-id PLAN_ID --actor engineer
```

The second sequence can perform actual BigQuery monitoring-shard writes, using the
existing Sandbox adapter and guard. Do not execute solely for a demonstration. The
unit tests use fake cloud clients and HTTP responses, including partial failures,
invalid batches, approval expiration, duplicate execution and interrupted operations.
Automatic scheduling, authenticated approvals, cloud live verification and additional
recovery scripts remain future work. No changes to `.env` or `make start` are needed.
