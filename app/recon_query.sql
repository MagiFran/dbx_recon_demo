-- Reconciliation demo: group-grain GL vs external-system reconciliation.
-- Shared verbatim between src/Reconciliation Demo - Reconciliation (Spark) and the
-- Streamlit app's Run-reconciliation button (Databricks SDK statement execution).
-- Each statement is terminated by a single semicolon. Keep semicolons out of
-- comments and string literals so consumers can split on them safely.
-- Classes: matched, amount_mismatch, missing_in_external, missing_in_gl,
--          duplicate_in_external, manual_review (recon_key does not follow the
--          standard RK-###### pattern, e.g. journal corrections — needs a human)

-- 1) Classify every recon_key group
CREATE OR REPLACE TABLE workspace.recon_demo.recon_exceptions AS
WITH gl AS (
  SELECT recon_key,
         COUNT(*) AS gl_line_count,
         ROUND(SUM(amount), 2) AS gl_amount
  FROM workspace.recon_demo.gl_ledger
  GROUP BY recon_key
),
ext AS (
  SELECT recon_key,
         COUNT(*) AS ext_line_count,
         COUNT(DISTINCT line_ref) AS ext_distinct_line_refs,
         ROUND(SUM(amount), 2) AS ext_amount
  FROM workspace.recon_demo.external_system
  GROUP BY recon_key
),
dup AS (
  SELECT DISTINCT recon_key
  FROM workspace.recon_demo.external_system
  GROUP BY recon_key, line_ref
  HAVING COUNT(*) > 1
),
joined AS (
  SELECT COALESCE(gl.recon_key, ext.recon_key) AS recon_key,
         gl.gl_line_count,
         gl.gl_amount,
         ext.ext_line_count,
         ext.ext_distinct_line_refs,
         ext.ext_amount,
         CASE
           WHEN COALESCE(gl.recon_key, ext.recon_key) NOT RLIKE '^RK-[0-9]{6}$'
                 THEN 'manual_review'
            WHEN dup.recon_key IS NOT NULL THEN 'duplicate_in_external'
           WHEN gl.recon_key IS NULL THEN 'missing_in_gl'
           WHEN ext.recon_key IS NULL THEN 'missing_in_external'
           WHEN gl.gl_amount <> ext.ext_amount THEN 'amount_mismatch'
           ELSE 'matched'
         END AS recon_class
  FROM gl
  FULL OUTER JOIN ext ON gl.recon_key = ext.recon_key
  LEFT JOIN dup ON COALESCE(gl.recon_key, ext.recon_key) = dup.recon_key
)
SELECT recon_key,
       recon_class,
       gl_line_count,
       ext_line_count,
       gl_amount,
       ext_amount,
       ROUND(COALESCE(gl_amount, 0) - COALESCE(ext_amount, 0), 2) AS amount_delta
FROM joined;

-- 2) Summarize per class
CREATE OR REPLACE TABLE workspace.recon_demo.recon_summary AS
SELECT recon_class,
       COUNT(*) AS group_count,
       ROUND(SUM(COALESCE(gl_amount, 0)), 2) AS gl_amount_total,
       ROUND(SUM(COALESCE(ext_amount, 0)), 2) AS ext_amount_total,
       current_timestamp() AS run_ts
FROM workspace.recon_demo.recon_exceptions
GROUP BY recon_class;