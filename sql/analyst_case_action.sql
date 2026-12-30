-- Metabase custom model action on the dedicated Financial case model only.
-- All variables required except team (required when action = assign).
-- This inserts a request; it never changes the actual case or financial data.
INSERT INTO analyst.case_requests
 (business_date, case_id, version, action, actor, note, team)
VALUES
 (CAST({{business_date}} AS date), {{case_id}}, CAST({{version}} AS integer),
  {{action}}, {{actor}}, {{note}}, COALESCE([[{{team}},]] NULL));
