# MEC360 2.0 — Validation and acceptance record

Recorded from the project workspace and host terminal output on
30 December 2026 IST. These are synthetic demonstration results, not
production benchmarks or financial assurances.

## Implementation checks

- `ruff check .`: passed.
- `ruff format --check .`: passed.
- `pytest`: 69 tests passed at the latest implementation checkpoint.
- User-host BigQuery SQL dry-run validation passed for the earlier dashboard
  query variants; visual dashboard verified with financial and monitoring
  data. The current-pipeline-insight card was also visually confirmed after recovery
  (NO ACTIVE INCIDENT). The subsequent historical completed-assessment and
  pending-reason dashboard changes require a fresh live SQL validation.

Tests cover source contracts, reconciliation and numerical controls, immutable
artifacts and replay, lineage and source evidence, publication marker gating,
remote comparison, known malformed LIST repair refusal/eligibility, durable
outbox, independent monitor states, native log sanitization, RCA grounding
and deduplication, dashboard layout/query scope, and service supervisor
locking/restart backoff/shutdown guards.

## Live regression record

| Check | Evidence / result |
| --- | --- |
| Baseline publication | 2026-12-28 revisions 1 and 2, each 1,162 Gold rows |
| Fault injection | Silver failed; Bronze succeeded; Gold and publish upstream_failed |
| Independent monitor | FAILED / STALE, previous verified date and revision retained |
| Native diagnostics | Explicit AirflowFailException, regression fault signal, project frame |
| Gemini technical report | COMPLETE / HIGH; exact injected line cited; cloud export acknowledged |
| Real schema discrepancy | 1,162 rows loaded but all exception_codes encoded as nested LIST; no commit |
| Guarded repair | Exact match for 1,162 rows; no marker created during repair |
| Corrected publication | 2026-12-29 revision 1, recovery execution, SUCCESS / CURRENT |
| Historical integrity | Existing commit markers preserved, new marker verified |
| RCA lifecycle | Original and recovery technical incidents SUPERSEDED; cloud export acknowledged |
| Model availability | One later HTTP 503; model failure isolated from financial pipeline |
| Managed startup | User confirmed working; local state showed managed RUNNING, Airflow HEALTHY, monitor CURRENT, Metabase HEALTHY |

The live fault test deliberately failed in the DAG before Spark processing.
It proves detection and recovery behavior for that scenario, not every
possible real-world failure. The real warehouse bug was independently
caught by exact row verification. The repair used explicit warehouse types,
not a weakened equality check.

## Still to verify or implement

Live stop/start persistence cycle and forced process-exit restart smoke test
under the new supervisor; full-state outage testing, storage expiration and
reseed; external alert delivery and reboot launch; formal CI pipeline and
dependency lock, multi-user access control and production-scale performance,
cost and retention. No 24/7 availability or production compliance claim.
