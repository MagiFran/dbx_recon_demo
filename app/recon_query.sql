-- Reconciliation demo: match-based GL vs external-system reconciliation.
-- Shared verbatim between src/Reconciliation Demo - Reconciliation (Spark) and the
-- Streamlit app's Run-reconciliation button (Databricks SDK statement execution).
-- Each statement is terminated by a single semicolon. Keep semicolons out of
-- comments and string literals so consumers can split on them safely.
-- Model: recon_matches links individual GL and external-system lines by their
-- line_ref primary keys. Every logical match carries a match_id and a
-- match_type of automatic or manual. The engine auto-matches only what it can
-- prove and only what is still open: a recon_key group whose unmatched lines
-- are present on both sides with exactly equal rounded totals. Everything
-- else stays open for a human to match in the app, which enforces that the
-- selected lines tie out to the cent. Source data arrives in numbered batches
-- from the data-generation notebook (Reset or Append); the engine matches
-- whatever has not been reconciled yet. Existing matches — automatic and
-- manual alike — are retained untouched until the notebook's Reset drops all
-- data, so reruns are naturally idempotent.

-- 1) Ensure the match table exists
CREATE TABLE IF NOT EXISTS workspace.recon_demo.recon_matches (
  match_id STRING,
  recon_key STRING,
  match_type STRING,
  side STRING,
  line_ref STRING,
  amount DOUBLE,
  matched_by STRING,
  matched_at TIMESTAMP
);

-- 2) Incremental automatic matching: INSERT matches for open lines only.
--    A group is auto-matched when its still-open GL and external lines are
--    present on both sides, their rounded totals are exactly equal, and the
--    recon_key does not already appear in recon_matches (automatic or manual).
--    No existing match row is ever rewritten, so retained matches keep their
--    original matched_at timestamps and reruns match nothing twice.
INSERT INTO workspace.recon_demo.recon_matches
WITH matched_keys AS (
  SELECT DISTINCT recon_key FROM workspace.recon_demo.recon_matches
),
gl_open AS (
  SELECT l.recon_key, l.line_ref, l.amount
  FROM workspace.recon_demo.gl_ledger l
  WHERE NOT EXISTS (SELECT 1 FROM workspace.recon_demo.recon_matches m
                    WHERE m.side = 'gl' AND m.line_ref = l.line_ref)
),
ext_open AS (
  SELECT l.recon_key, l.line_ref, l.amount
  FROM workspace.recon_demo.external_system l
  WHERE NOT EXISTS (SELECT 1 FROM workspace.recon_demo.recon_matches m
                    WHERE m.side = 'external' AND m.line_ref = l.line_ref)
),
gl_agg AS (
  SELECT recon_key,
         ROUND(SUM(amount), 2) AS gl_total
  FROM gl_open
  GROUP BY recon_key
),
ext_agg AS (
  SELECT recon_key,
         ROUND(SUM(amount), 2) AS ext_total
  FROM ext_open
  GROUP BY recon_key
),
candidates AS (
  SELECT gl_agg.recon_key AS recon_key
  FROM gl_agg
  JOIN ext_agg ON gl_agg.recon_key = ext_agg.recon_key
  WHERE gl_agg.gl_total = ext_agg.ext_total
    AND gl_agg.recon_key NOT IN (SELECT recon_key FROM matched_keys)
),
gl_lines AS (
  SELECT o.recon_key, o.line_ref, o.amount
  FROM gl_open o
  JOIN candidates c ON o.recon_key = c.recon_key
),
ext_lines AS (
  SELECT o.recon_key, o.line_ref, o.amount
  FROM ext_open o
  JOIN candidates c ON o.recon_key = c.recon_key
)
SELECT CONCAT('A-', regexp_replace(recon_key, '^RK-', '')) AS match_id,
       recon_key,
       'automatic' AS match_type,
       'gl' AS side,
       line_ref,
       amount,
       'system' AS matched_by,
       current_timestamp() AS matched_at
FROM gl_lines
UNION ALL
SELECT CONCAT('A-', regexp_replace(recon_key, '^RK-', '')) AS match_id,
       recon_key,
       'automatic' AS match_type,
       'external' AS side,
       line_ref,
       amount,
       'system' AS matched_by,
       current_timestamp() AS matched_at
FROM ext_lines;

-- 3) Live summary: a view over the current data, so the KPIs are correct at
--    all times — including right after a manual match, before the next run.
--    run_ts is the live compute time (each query evaluates current_timestamp()).
CREATE OR REPLACE VIEW workspace.recon_demo.recon_summary AS
WITH per_match AS (
  SELECT match_id,
         MAX(match_type) AS match_type,
         MAX(recon_key) AS recon_key,
         ROUND(SUM(CASE WHEN side = 'gl' THEN amount END), 2) AS gl_amount,
         ROUND(SUM(CASE WHEN side = 'external' THEN amount END), 2) AS ext_amount
  FROM workspace.recon_demo.recon_matches
  GROUP BY match_id
)
SELECT 'automatic_matches' AS bucket,
       COUNT(*) AS item_count,
       ROUND(SUM(gl_amount), 2) AS amount_total,
       current_timestamp() AS run_ts
FROM per_match WHERE match_type = 'automatic'
UNION ALL
SELECT 'manual_matches', COUNT(*), ROUND(SUM(gl_amount), 2), current_timestamp()
FROM per_match WHERE match_type = 'manual'
UNION ALL
SELECT 'open_gl_lines', COUNT(*), ROUND(SUM(amount), 2), current_timestamp()
FROM workspace.recon_demo.gl_ledger
WHERE NOT EXISTS (SELECT 1 FROM workspace.recon_demo.recon_matches m
                  WHERE m.side = 'gl' AND m.line_ref = gl_ledger.line_ref)
UNION ALL
SELECT 'open_external_lines', COUNT(*), ROUND(SUM(amount), 2), current_timestamp()
FROM workspace.recon_demo.external_system
WHERE NOT EXISTS (SELECT 1 FROM workspace.recon_demo.recon_matches m
                  WHERE m.side = 'external' AND m.line_ref = external_system.line_ref);