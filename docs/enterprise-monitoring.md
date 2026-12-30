# Enterprise monitoring — additive foundation

This optional collector is independent of the financial DAG, watchdog and service
supervisor. It does not modify any existing database, dashboard, cloud publication,
schedule or financial policy. It is not yet a managed stack service. Existing logging,
lineage, RCA, outbox and BigQuery dashboards remain the authoritative operational and
financial workflows. On a laptop this collector cannot provide 24/7 uptime.

## Components

- `src/mec360/telemetry.py`: collects host resource utilization (psutil), reads the
  existing SQLite evidence store using a read-only connection and explicit logical
  business date, builds structured metrics, and commits samples plus alert lifecycle
  transitions atomically to a separate `data/enterprise_telemetry.db`.
- `src/mec360/telemetry_gcp.py`: optional Google Cloud Monitoring custom metric and
  Cloud Logging structured event exporter. Uses existing ADC, narrow OAuth scopes,
  fixed metric names and a low-cardinality instance label; no raw records, credentials,
  logs or financial amounts are sent. No cloud calls are made without `--gcp-project`.
- `tests/test_telemetry.py`: deterministic tests with synthetic evidence and mocked
  network transport.

## Local commands

Run from the project root using the expected logical date, not today's wall-clock date:

```sh
# Read only: no telemetry DB or cloud writes.
.venv/bin/python -m mec360.telemetry --date 2026-12-29 --dry-run
# Persist a sample and any newly opened/resolved alerts.
.venv/bin/python -m mec360.telemetry --date 2026-12-29
# Poll every 60 seconds (Ctrl-C to stop this independent process).
.venv/bin/python -m mec360.telemetry --date 2026-12-29 --loop
```

Loop mode is intentionally pinned to the supplied date; stop and restart with the next
expected business date at the schedule boundary. Do not monitor a historical date as if
it were a current production run. Missing or stale evidence produces a not-current
heartbeat rather than a healthy pipeline. Host metrics are always current measurements.

Metrics include CPU/memory/disk percentages, watchdog age/currentness, failure/missed
run and verified publication indicators, ingestion request attempts and retries, mean
latency, quality failure events and total selected execution events. Event counts are
execution-scoped gauges, not monotonic process counters. The collector does not treat
absent execution evidence as zero or interpret a historical quality failure as a new
incident. Freshness is based on 15-minute watchdog observations.

The first thresholds are illustrative: memory >=85%, disk >=90%, stale/missing watchdog,
failed or missed run, verified overdue publication and unavailable Airflow. Alerts are
immediate per sample, not sustained-duration SLO rules. `OPEN` and `RESOLVED` transitions
are deduplicated across collector restarts. Unknown observations never close existing
alerts. Pipeline alert state is scoped by business date; older dates retain history.

## Optional GCP adapter

Do not enable billing or change the existing BigQuery Sandbox guard. To use native
telemetry, an authorized separate project with appropriate API availability, ADC,
metrics writer and log writer access is required. Validate permissions and billing policy
before enabling. This upgrade does not provision a project, activate APIs, or change IAM.

```sh
.venv/bin/python -m mec360.telemetry --date 2026-12-29 \
  --gcp-project YOUR_AUTHORIZED_PROJECT --instance mec360-local
```

Use a distinct stable instance name for each collector in a GCP project. The adapter calls
`projects.timeSeries.create` and `entries.write`, using GAUGE metrics. A failure in either
channel is visible independently; local persistence precedes export. Remote export is
best-effort, not the existing BigQuery durable outbox: it currently does not retry missed
remote samples or synchronize alert state to GCP. No cloud calls are made in tests.

Official APIs:
- https://cloud.google.com/monitoring/api/ref_v3/rest/v3/projects.timeSeries/create
- https://cloud.google.com/logging/docs/reference/v2/rest/v2/entries/write

## Next steps

Live GCP verification and provisioning of alert policies and channels require an explicit
approved target project. Cloud Trace/OpenTelemetry service instrumentation, native log
collection, dashboard provisioning, sustained alert durations, remote delivery retry,
retention policy, managed lifecycle integration, additional process/container metrics,
financial and AI statistics remain future work. No claim of completed enterprise-wide
observability or external alert delivery is made.
