-- Reconciliation demo: match-based GL vs external-system reconciliation.
-- Shared verbatim between src/Reconciliation Demo - Reconciliation (Spark) and the
-- Streamlit app's Run-reconciliation button (Databricks SDK statement execution).
-- Each statement is terminated by a single semicolon. Keep semicolons out of
-- comments and string literals so consumers can split on them safely.
-- Model: recon_matches links individual GL and external-system lines by their
-- line_ref primary keys. Every logical match carries a match_id and a
-- match_type of automatic or manual. The engine auto-matches only what it can
-- prove: a recon_key group present on both sides with exactly equal totals.
-- Everything else stays open for a human to match in the app, which enforces
-- that the selected lines tie out to the cent. No flags are needed in the
-- source tables — what cannot be proven automatically is simply left open.
-- Manual matches are made in the app and are always preserved.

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

-- 2) Automatic matching: tie out every provable group, preserve manual matches.
--    A group is auto-matched when it exists on both sides, its GL and external
--    totals are exactly equal, and it does not already carry a manual match.
CREATE OR REPLACE TABLE workspace.recon_demo.recon_matches AS
WITH manual_rows AS (
  SELECT * FROM workspace.recon_demo.recon_matches WHERE match_type = 'manual'
),
manual_keys AS (
  SELECT DISTINCT recon_key FROM manual_rows
),
gl_agg AS (
  SELECT recon_key,
         ROUND(SUM(amount), 2) AS gl_total
  FROM workspace.recon_demo.gl_ledger
  GROUP BY recon_key
),
ext_agg AS (
  SELECT recon_key,
         ROUND(SUM(amount), 2) AS ext_total
  FROM workspace.recon_demo.external_system
  GROUP BY recon_key
),
candidates AS (
  SELECT gl_agg.recon_key AS recon_key
  FROM gl_agg
  JOIN ext_agg ON gl_agg.recon_key = ext_agg.recon_key
  WHERE gl_agg.gl_total = ext_agg.ext_total
    AND gl_agg.recon_key NOT IN (SELECT recon_key FROM manual_keys)
),
gl_lines AS (
  SELECT l.recon_key, l.line_ref, l.amount
  FROM workspace.recon_demo.gl_ledger l
  JOIN candidates c ON l.recon_key = c.recon_key
),
ext_lines AS (
  SELECT l.recon_key, l.line_ref, l.amount
  FROM workspace.recon_demo.external_system l
  JOIN candidates c ON l.recon_key = c.recon_key
)
SELECT * FROM manual_rows
UNION ALL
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

-- 3) Summarize matches and open items
CREATE OR REPLACE TABLE workspace.recon_demo.recon_summary AS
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