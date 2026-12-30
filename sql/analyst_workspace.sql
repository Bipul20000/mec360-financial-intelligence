-- Dedicated database only. This script never connects to the Metabase application database.
BEGIN;
CREATE SCHEMA IF NOT EXISTS analyst AUTHORIZATION metabase;
REVOKE ALL ON SCHEMA analyst FROM PUBLIC;
CREATE TABLE IF NOT EXISTS analyst.snapshot (
  id integer PRIMARY KEY CHECK(id=1),
  payload jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS analyst.case_requests (
  request_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  business_date date NOT NULL,
  case_id text NOT NULL CHECK(case_id ~ '^[0-9a-f]{64}$'),
  version integer NOT NULL CHECK(version > 0),
  action text NOT NULL CHECK(action IN ('start','assign','submit','close')),
  actor text NOT NULL CHECK(length(trim(actor)) BETWEEN 1 AND 100 AND upper(trim(actor)) <> 'SYSTEM'),
  note text NOT NULL CHECK(length(trim(note)) BETWEEN 1 AND 440),
  team text CHECK(team IN ('FINANCE_REVIEW','BILLING_OPERATIONS','FINANCE_ACCOUNTING','SOURCE_OPERATIONS')),
  status text NOT NULL DEFAULT 'QUEUED' CHECK(status IN ('QUEUED','APPLIED','REJECTED')),
  created_at timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz,
  CHECK((action='assign' AND team IS NOT NULL) OR (action<>'assign' AND team IS NULL))
);
CREATE OR REPLACE VIEW analyst.case_worklist AS
SELECT c->>'case_id' AS case_id, (c->>'business_date')::date AS business_date,
       c->>'obligation_id' AS obligation_id, c->>'priority' AS priority, c->>'state' AS state,
       c->>'assigned_team' AS assigned_team, (c->>'version')::integer AS version,
       (c->>'deadline')::timestamptz AS deadline,
       (c->>'escalated')::boolean AS escalated, c->>'evidence_state' AS evidence_state,
       (c->>'last_revision')::integer AS revision,
       (c->'finding'->>'expected_paise')::numeric/100 AS expected_inr,
       (c->'finding'->>'invoiced_paise')::numeric/100 AS invoiced_inr,
       (c->'finding'->>'posted_paise')::numeric/100 AS posted_inr,
       c->'finding'->'codes' AS exception_codes,
       (s.payload->>'synced_at')::timestamptz AS synced_at
FROM analyst.snapshot s CROSS JOIN LATERAL
jsonb_array_elements(CASE WHEN jsonb_typeof(s.payload->'cases')='array'
THEN s.payload->'cases' ELSE '[]'::jsonb END) c;
CREATE OR REPLACE VIEW analyst.case_history AS
SELECT e->>'case_id' AS case_id, e->>'event' AS event, e->>'actor' AS actor,
       (e->>'at')::timestamptz AS occurred_at
FROM analyst.snapshot s CROSS JOIN LATERAL
jsonb_array_elements(CASE WHEN jsonb_typeof(s.payload->'case_events')='array'
THEN s.payload->'case_events' ELSE '[]'::jsonb END) e;
CREATE OR REPLACE VIEW analyst.anomaly_metrics AS
SELECT (r->>'business_date')::date AS business_date, r->>'report_id' AS report_id,
       m.key AS metric, m.value->>'status' AS status,
       CASE WHEN jsonb_typeof(m.value->'value')='number' THEN
         CASE WHEN m.value->>'unit' IN ('bps','paise') THEN (m.value->>'value')::numeric/100
              ELSE (m.value->>'value')::numeric END END AS value,
       CASE m.value->>'unit' WHEN 'bps' THEN '%' WHEN 'paise' THEN 'INR'
         ELSE m.value->>'unit' END AS unit,
       (m.value->>'baseline_samples')::integer AS baseline_days
FROM analyst.snapshot s CROSS JOIN LATERAL
jsonb_array_elements(CASE WHEN jsonb_typeof(s.payload->'anomaly_reports')='array'
THEN s.payload->'anomaly_reports' ELSE '[]'::jsonb END) r
CROSS JOIN LATERAL jsonb_each(r->'metrics') m;
CREATE OR REPLACE VIEW analyst.monitor_samples AS
SELECT (samp->>'business_date')::date AS business_date,
       (samp->>'observed_at')::timestamptz AS observed_at,
       m.key AS metric, (m.value #>> '{}')::numeric AS value
FROM analyst.snapshot s CROSS JOIN LATERAL
jsonb_array_elements(CASE WHEN jsonb_typeof(s.payload->'samples')='array'
THEN s.payload->'samples' ELSE '[]'::jsonb END) samp
CROSS JOIN LATERAL jsonb_each(samp->'metrics') m
WHERE jsonb_typeof(m.value)='number';
CREATE OR REPLACE VIEW analyst.alert_history AS
SELECT (a->>'business_date')::date AS business_date,
       (a->>'observed_at')::timestamptz AS observed_at,
       a->>'code' AS alert, a->>'state' AS state, a->>'severity' AS severity
FROM analyst.snapshot s CROSS JOIN LATERAL
jsonb_array_elements(CASE WHEN jsonb_typeof(s.payload->'alert_events')='array'
THEN s.payload->'alert_events' ELSE '[]'::jsonb END) a;
CREATE OR REPLACE VIEW analyst.recovery_status AS
SELECT (r->>'business_date')::date AS business_date, r->>'plan_id' AS plan_id,
       r->>'action' AS action, r->>'status' AS status
FROM analyst.snapshot s CROSS JOIN LATERAL
jsonb_array_elements(CASE WHEN jsonb_typeof(s.payload->'recovery_plans')='array'
THEN s.payload->'recovery_plans' ELSE '[]'::jsonb END) r;
CREATE OR REPLACE VIEW analyst.source_status AS
SELECT (payload->>'synced_at')::timestamptz AS synced_at, k AS source,
       CASE WHEN v='null'::jsonb THEN 'NOT AVAILABLE' ELSE 'AVAILABLE' END AS status
FROM analyst.snapshot CROSS JOIN LATERAL jsonb_each(payload) t(k,v)
WHERE k<>'synced_at';
-- The role can read curated views and submit requests, not alter evidence or acknowledge requests.
GRANT USAGE ON SCHEMA analyst TO mec360_analyst_v1;
GRANT SELECT ON analyst.case_worklist, analyst.case_history, analyst.anomaly_metrics,
  analyst.monitor_samples, analyst.alert_history, analyst.recovery_status,
  analyst.source_status TO mec360_analyst_v1;
CREATE OR REPLACE VIEW analyst.request_status AS
SELECT request_id,business_date,case_id,version,action,status,created_at,finished_at
FROM analyst.case_requests;
GRANT SELECT ON analyst.request_status TO mec360_analyst_v1;
GRANT INSERT (business_date,case_id,version,action,actor,note,team)
ON analyst.case_requests TO mec360_analyst_v1;
COMMIT;
