# MEC360 local service operations

This runbook is for the existing macOS development lab, not a cloud or
production deployment. The supervisor does not reinstall the project, regenerate
inputs, trigger a batch itself, change DAG pause state, or enable billing.

## One-time transition

1. Confirm the current DAG run has reached a terminal state. In each existing
   foreground Airflow and watchdog terminal press Ctrl-C; leave Docker Desktop
   open. The old monitor may be pinned to the regression date. Do not start a
   second watchdog against the same database.
2. Keep the existing Metabase containers and volume; the manager adopts **only**
   the MEC360 Docker Compose project.
3. Install the pinned lifecycle dependency if upgrading an existing environment:
   `.venv/bin/python -m pip install psutil==7.0.0`.
4. Ensure the private `.env` contains the existing Airflow password or token.
   A password enables token refresh. Do not paste credentials into shell history.
   Initial Airflow and Metabase setup must already have been completed.
5. Run `make stop` first if upgrading a previously managed stack, and confirm
   STOPPED. Run `make start`, then `make status` after initialization. Check the scheduler,
   metadata DB, monitor heartbeat and Metabase HTTP health.
6. Open Airflow at http://127.0.0.1:8088 and Metabase at
   http://127.0.0.1:3001/dashboard/3.

The new monitor follows the normal 04:00 IST T-1 schedule. Before the following
04:00 slot the expected business date may differ from the manually tested future
slot; a pinned regression date is intentionally not propagated to the managed
watchdog. The scheduled DAG will publish or replay revision 1 for its own
logical date, if unpaused.

## Commands

| Command | Effect |
| --- | --- |
| `make start` | Preflight existing environments, Docker and disabled billing; start a detached supervisor. |
| `make status` | Inspect live ownership, Docker containers, port availability and last component health/heartbeat. |
| `make logs SERVICE=airflow` | Tail local managed Airflow output. |
| `make logs SERVICE=monitor` | Tail watchdog observations. |
| `make logs SERVICE=metabase` | Tail project-scoped Metabase container logs. |
| `make logs` | Tail supervisor startup/restart/stop log. |
| `make stop` | Request shutdown; refuses if an active DAG is found. Stops verified managed processes and MEC360 Compose containers; verifies shutdown. |
| `make stop FORCE=1` | Emergency stop, potentially interrupting active work. Use only when needed; review recovery. |
| `make restart` | Stop then start; preserve all persistent storage. |
| `make config` | Redacted configuration readiness. |
| `make test` | Lint, format check and automated tests (no cloud calls). |
| `make dashboard` | Dry-run SQL and upgrade the existing Metabase dashboard (interactive login). |

## Lifecycle and limits

- A lifetime supervisor lock and a separate lifecycle control lock serialize
  start, stop and restart. Restart holds the control lock across BOTH operations;
  it cannot start unless shutdown succeeded. A repeated start is a no-op while
  the supervisor owns its lock. Stop/restart waits up to 180 seconds for an
  already-running lifecycle command; startup preflight includes bounded Docker
  (15 s), billing (30 s), Docker inventory (10 s) and supervisor handshake (5 s)
  calls. A command that cannot acquire the control lock fails, not duplicates work.
- The supervisor launches each service in its own session. Every managed
  process inherits a project-root, generation and role marker. State records
  PID, creation time, process group ID and session ID for the supervisor and
  discovered services/descendants. PID reuse is checked before signaling.
  Descendants in a validated session or parent tree are recognized even when
  their environment is unavailable. Only ownership marker and identity fields
  are retained; environment contents are never logged. A detached process that preserves its
  inherited marker can be found even after its parent or supervisor crashes.
  Zombie processes are treated as terminated (they cannot execute or bind ports).
- Existing scripts launch native Airflow and its source API, an independent
  watchdog, and a tracked, interruptible Compose launcher. The monitor and
  Metabase launcher start once Airflow is healthy or after the 180 s startup
  health window, retaining the existing startup order. Process
  exits trigger bounded-backoff restart while running; no restart is attempted
  after the shutdown request. Docker uses its existing `unless-stopped`
  policy, which respects explicit container stops.
- Normal shutdown asks the installed Airflow 3 API only for queued/running
  DAG runs, with `limit=1`. A nonempty result or nonzero filtered total blocks
  shutdown, regardless of historical pagination. Authentication/API errors
  and an inaccessible API while an Airflow process exists fail closed.
  This is a point-in-time check, not an atomic scheduler pause: avoid initiating
  a financial run or stopping at the scheduled slot. FORCE=1 deliberately
  bypasses this protection, but never bypasses ownership or verification.
- The controller writes an accepted stop request, sends TERM to the verified
  supervisor, waits for it to stop launching work, and then terminates the
  verified services and descendants. Supervisor TERM grace is 15 s and service
  TERM grace is 20 s, followed by up to 5 s of KILL escalation per phase.
  A legacy lock holder without an identity gets up to 15 s to release its lock.
  Container inventory/verification calls have 10 s timeouts; Docker stop
  has 20 s container grace and a 60 s CLI timeout. A short settle interval
  and final inventory/port checks follow. With no competing command, allow
  about three minutes for worst-case forced shutdown, plus OS inventory time;
  normal stop adds the bounded Airflow API check. A concurrent stop may wait
  up to another 180 s for the controller lock. Startup is not blocked by
  Compose health waits; the launcher is tracked and can be terminated.
- Docker shutdown uses only container IDs with project label `mec360`,
  service label `metabase` or `metabase-db`, and Compose working-directory
  label matching this checkout. No Docker prune, down, remove, or volume
  delete is issued. Docker unavailable or a port that cannot be verified
  available is a shutdown failure, even if the supervisor is gone.
- A failed or interrupted shutdown leaves the accepted stop request and
  recoverable identities. Repeat `make stop` to finish the same accepted
  operation, even if the API is now unavailable. New startup is blocked
  until recovery succeeds. No state is marked STOPPED merely because
  the supervisor lock was released.
- Older supervisor versions did not persist identities or tag children.
  If old, untagged Airflow/watchdog processes remain, the new manager reports
  them as unverified; it never guesses ownership by PID or process name.
  Stop those processes from their original terminals, verify any active
  financial work first, then retry. Processes that deliberately discard both
  their ownership marker and relationships before being observed cannot be
  safely attributed; do not use a broad kill command to recover them.
  If the runtime state is malformed, inspect and preserve it before attempting
  repair; never blindly remove lock or state files.
- Data under `data/lake`, `data/airflow`, `data/observability.db`, the named
  Compose PostgreSQL volume and all BigQuery tables are not deleted on stop.
  The watchdog outbox recovers unacknowledged exports on restart.
- Logs and state are local beneath `data/logs` and `data/runtime`. Logs append;
  inspect sizes periodically. Do not share credentials or native logs.
- This requires a logged-in host with Docker Desktop, reachable Airflow
  credentials and the existing gcloud/ADC configuration. Closing a terminal
  does not terminate the managed processes, but laptop sleep, logout or reboot
  can interrupt them. Automatic login/reboot launch and external notifications
  are not enabled. Inspect status before relying on unattended schedules.
- Monitor heartbeat is not independent proof of current financial publication.
  The dashboard distinguishes pipeline health, publication freshness and
  observation freshness. Gemini failure or quota exhaustion does not stop
  financial processing.
- M3/8 GB: keep 1,000-order demo scale, existing Spark driver memory and Docker
  caps; measure actual peak RAM and avoid simultaneous extra Spark workloads.

## Status semantics

| State | Meaning |
| --- | --- |
| RUNNING | Verified live supervisor lock and identities; fresh healthy observations, Airflow/watchdog present, both containers present and service ports reachable. |
| STOPPING | Accepted shutdown request while a lifecycle command holds the control lock. |
| STOPPED | No verified live managed processes, no target running containers, no unverified project processes, and both local ports tested available. |
| DEGRADED | Startup incomplete, unhealthy/stale service, unavailable OS/Docker inventory, unverified processes, occupied/unavailable ports or remaining supervisor with interrupted shutdown. |
| ORPHANED | Supervisor lock absent but verified managed processes or project containers remain. Recover with stop (normal DAG guard applies unless resuming an accepted request). |

`make status` displays live PID/session/group identities, container IDs,
`ports_open` (listener probe), `ports_available` (bind probe), and any
verification/shutdown errors. Health and heartbeat fields are the last
supervisor observations, not new API calls on every status invocation.

## Root cause and repair (2026-12-30)

The previous implementation assumed release of the supervisor lock meant all
services were stopped. A process-group signal/wait failure could abort its
cleanup before reaching Compose; even a Docker stop error was logged but
followed by a STOPPED state. Supervisor state contained no PID, start identity
or PGID, so a crash left no safe recovery record. Compose startup was a
blocking 180 s call. The Airflow safety check also compared a single 100-row
page to the total historical run count, refusing shutdown even when all runs
were terminal.

The new controller separates shutdown execution from the supervisor, tracks
and validates owner identities, waits for actual process termination before
Docker stop, and independently verifies processes, containers and ports.
It does not delete or modify financial data, DAG pause state, metadata,
dashboards, named volumes or BigQuery resources. The Makefile invokes a single
serialized restart transaction. The service launch scripts retain ownership
markers, bound source API probes and keep the Compose launcher trackable.

## Host acceptance test

Automated tests cover command dispatch, startup/restart serialization,
supervisor crashes, detached descendants, PID reuse, TERM/KILL escalation,
shutdown during startup, active-only DAG filtering, failed Docker/inventory
verification, repeated stop and Docker project scoping. A real subprocess
orphan test runs when host process inventory is available.

The development execution sandbox denied host process enumeration
(`sysctl(KERN_PROC_ALL)`), port binding and Docker API access. The real
`make status` returned DEGRADED and the real start, stop (including repeat)
and restart commands failed closed rather than claiming success. The
deterministic mocked-host command sequence completed successfully. Lifecycle
checks: 23 passed, 1 real-process test skipped; latest full suite: 95 passed,
1 skipped (including concurrently added diagnostic tests). Live
Airflow/Metabase acceptance remains to be performed in the normal Mac Terminal
with Docker Desktop running.

1. Confirm no financial run is queued or running. Stop any legacy foreground
   services in their original terminals. Open Docker Desktop.
2. Run `make stop` to recover any old state, then `make status`.
   Confirm STOPPED, empty identities/containers and both ports available.
3. Run `make start` twice. Check that only one generation exists. Wait until
   `make status` reports RUNNING; check the monitor heartbeat.
4. Run `make stop`, confirm STOPPED, and run `make stop` again.
   Confirm no services were restarted and both ports remain available.
5. Run `make restart` from STOPPED, verify RUNNING, then `make restart`
   again while idle. Verify a single new supervisor generation.
6. If needed, use `make stop FORCE=1` only after understanding the impact of
   interrupting a DAG. Review recovery and publication history before relying
   on subsequent results. Confirm STOPPED and persistent lake files, SQLite
   evidence, Airflow metadata and the existing Metabase dashboard survive.
7. Optional: in a controlled synthetic lab, test an abrupt supervisor exit
   and verify ORPHANED, then recover via stop. Do not interrupt financial work
   for this smoke test.

Do not claim production readiness or 24/7 availability from this local supervisor.
