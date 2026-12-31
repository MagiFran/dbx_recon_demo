# Databricks notebook source
# MAGIC %md
# MAGIC # Reconciliation Demo — Reconciliation
# MAGIC
# MAGIC Runs the shared match-engine SQL (`app/recon_query.sql`) **incrementally**: every `recon_key` group whose still-open lines are present on both sides with exactly equal totals is matched automatically — one `recon_matches` row per line, linked by `line_ref` primary keys, all lines of a match sharing a `match_id`. Existing automatic and manual matches are retained untouched, so reruns only match newly appended data and are naturally idempotent. `recon_summary` is a **live view**, so KPIs are correct at all times, including right after a manual match. Everything the engine cannot prove (mismatched amounts, one-sided entries, duplicated settlements, key-mismatched adjustment pairs) stays open for a human to match in the app. The result is verified against the accumulated batch expectations recorded by the data-generation notebook (Reset/Append). DDL lives here only: this notebook creates `recon_matches` and the live view and restores the app principal's object-level grants (a Reset drops both objects and their grants). The shared SQL file — and the Streamlit app's Run button — contain the incremental INSERT only, so the app never needs schema CREATE privileges.

# COMMAND ----------

# DBTITLE 1,Load shared reconciliation SQL
from pathlib import Path

# Single source of truth: the Streamlit app's Run-reconciliation button executes this same file.
RECON_SQL_PATH = Path("/Workspace/Users/margaret.francisco@gmail.com/dbx_recon_demo/app/recon_query.sql")

# Drop comment lines, then split on the statement-terminating semicolons.
# The shared file holds the incremental INSERT only — its DDL lives in the
# execute cell below (notebook-only, so the app needs no CREATE privileges).
text = RECON_SQL_PATH.read_text()
lines = [ln for ln in text.splitlines() if not ln.strip().startswith("--")]
statements = [s.strip() for s in "\n".join(lines).split(";") if s.strip()]
assert len(statements) == 1, f"Expected 1 statement (the INSERT), found {len(statements)}"
print(f"{RECON_SQL_PATH.name}: {len(statements)} statements")
for i, s in enumerate(statements, 1):
    print(f"  {i}. {s.splitlines()[0]}")

# COMMAND ----------

# DBTITLE 1,Execute reconciliation
# DDL lives here, notebook-only: the shared recon_query.sql (and the app's Run
# button) contain the incremental INSERT only. A data-generation Reset drops
# recon_matches and recon_summary — and their grants — so recreate both here.
spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.recon_demo.recon_matches (
  match_id STRING,
  recon_key STRING,
  match_type STRING,
  side STRING,
  line_ref STRING,
  amount DOUBLE,
  matched_by STRING,
  matched_at TIMESTAMP
)
""")
print("recon_matches present (created if absent)")

spark.sql("""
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
                  WHERE m.side = 'external' AND m.line_ref = external_system.line_ref)
""")
print("Live summary view recon_summary present")

# The shared incremental INSERT — the exact statement the app's Run button runs
for stmt in statements:
    spark.sql(stmt)
    print(f"Executed: {stmt.splitlines()[0]}")

# Restore the app principal's object-level grants (dropped along with the
# objects by a Reset). Scoped to existing objects only: the app can read the
# sources and the view and read/append recon_matches — no CREATE privileges.
APP_PRINCIPAL = "5710d58a-0b43-4aae-ae8c-0687024b702b"  # app-149ycb recon-demo-app
for grant_sql in (
    f"GRANT SELECT, MODIFY ON TABLE workspace.recon_demo.recon_matches TO `{APP_PRINCIPAL}`",
    f"GRANT SELECT ON VIEW workspace.recon_demo.recon_summary TO `{APP_PRINCIPAL}`",
):
    try:
        spark.sql(grant_sql)
        print(f"Restored app grant: {grant_sql.split(' ON ')[1].split(' TO ')[0]}")
    except Exception as exc:  # noqa: BLE001 - non-owners can still reconcile
        print(f"WARNING: could not restore a grant ({exc}). The app may fail until "
              f"an owner re-grants SELECT/MODIFY to the app principal.")
print("Incremental reconciliation done: new automatic matches inserted, existing matches retained")

# COMMAND ----------

# DBTITLE 1,Verify against expected classification
import pyspark.sql.functions as F

matches = spark.table("workspace.recon_demo.recon_matches")

# Expectations come from the accumulated batch control table (written by the
# data-generation notebook's Reset/Append cells). Manual matches grow as
# humans pair open lines in the app, so the expected manual/open counts are
# the batch baselines minus what humans already matched.
exp_rows = spark.table("workspace.recon_demo.batch_expectations").orderBy("batch_no").collect()
assert exp_rows, "No batches recorded — run the data-generation Reset cell first"
tot = {c: sum(r[c] for r in exp_rows) for c in
       ("auto_groups", "open_gl", "open_ext", "m2o_gl_one", "m2o_gl_many", "adj_pairs")}

manual_rows = matches.where("match_type = 'manual'")
expected = {
    "automatic_matches": tot["auto_groups"],
    "manual_matches": manual_rows.select("match_id").distinct().count(),
    "open_gl_lines": tot["open_gl"] - manual_rows.where("side = 'gl'").count(),
    "open_external_lines": tot["open_ext"] - manual_rows.where("side = 'external'").count(),
}

# recon_summary is a live view — counts are current as of this query
summary = spark.table("workspace.recon_demo.recon_summary")
actual = {r["bucket"]: r["item_count"] for r in summary.collect()}
for bucket, exp in expected.items():
    act = actual.get(bucket, 0)
    assert act == exp, f"{bucket}: expected {exp}, got {act}"
print(f"Batches: {len(exp_rows)} | Match counts and open items match accumulated batch expectations")
display(summary.orderBy("bucket"))

# Amount enforcement: every match must tie out exactly between the two sides
per_match = matches.groupBy("match_id", "match_type").agg(
    F.round(F.sum(F.when(F.col("side") == "gl", F.col("amount"))), 2).alias("gl_amt"),
    F.round(F.sum(F.when(F.col("side") == "external", F.col("amount"))), 2).alias("ext_amt"),
    F.sum(F.when(F.col("side") == "gl", F.lit(1))).alias("gl_lines"),
    F.sum(F.when(F.col("side") == "external", F.lit(1))).alias("ext_lines"),
)
unbalanced = per_match.where("gl_amt <> ext_amt")
assert unbalanced.count() == 0, "Every match must have equal GL and external amounts"
no_ext = per_match.where("ext_lines IS NULL OR gl_lines IS NULL").count()
assert no_ext == 0, "Every match must have at least one line on each side"
print(f"Amount enforcement verified: all {per_match.count()} matches tie out")

# Many-to-one automatic matches (both directions), from the accumulated batches
m2o = per_match.where("match_type = 'automatic' AND gl_lines <> ext_lines")
m2o_expected = tot["m2o_gl_one"] + tot["m2o_gl_many"]
print(f"Many-to-one automatic matches: {m2o.count()} (expect {m2o_expected}: {tot['m2o_gl_one']} installments + {tot['m2o_gl_many']} split/corrected)")
assert m2o.count() == m2o_expected, "Many-to-one groups did not all match automatically"
assert m2o.where("gl_lines = 1 AND ext_lines > 1").count() == tot["m2o_gl_one"], "Installment matches wrong"
assert m2o.where("gl_lines > 1 AND ext_lines = 1").count() == tot["m2o_gl_many"], "Split-charge + corrected matches wrong"

# Key-mismatched adjustment pairs must stay open and be pairable by a human:
# equal amounts, but GL and external sides carry different recon keys
adj_open = spark.sql("""
    SELECT 'gl' AS side, line_ref, recon_key, amount FROM workspace.recon_demo.gl_ledger
    WHERE recon_key LIKE 'ADJ-GL-%'
      AND NOT EXISTS (SELECT 1 FROM workspace.recon_demo.recon_matches m
                      WHERE m.side = 'gl' AND m.line_ref = gl_ledger.line_ref)
    UNION ALL
    SELECT 'external', line_ref, recon_key, amount FROM workspace.recon_demo.external_system
    WHERE recon_key LIKE 'ADJ-EXT-%'
      AND NOT EXISTS (SELECT 1 FROM workspace.recon_demo.recon_matches m
                      WHERE m.side = 'external' AND m.line_ref = external_system.line_ref)
""")
matched_adj = spark.sql("""
    SELECT count(*) AS n FROM workspace.recon_demo.recon_matches m
    WHERE (m.side = 'gl' AND m.line_ref IN (SELECT line_ref FROM workspace.recon_demo.gl_ledger WHERE recon_key LIKE 'ADJ-GL-%'))
       OR (m.side = 'external' AND m.line_ref IN (SELECT line_ref FROM workspace.recon_demo.external_system WHERE recon_key LIKE 'ADJ-EXT-%'))
""").collect()[0]["n"]
expected_adj = 2 * tot["adj_pairs"] - matched_adj
print(f"Key-mismatched adjustment lines left open for the app: {adj_open.count()} (expect {expected_adj}: {tot['adj_pairs']} pairs x 2 minus {matched_adj} manually matched)")
assert adj_open.count() == expected_adj, "Unmatched key-mismatched adjustment lines must remain open"
gl_adj = sorted(r["amount"] for r in adj_open.where("side = 'gl'").collect())
ext_adj = sorted(r["amount"] for r in adj_open.where("side = 'external'").collect())
assert gl_adj == ext_adj, "Remaining adjustment amounts must pair up across sides"
print(f"Adjustment amounts still manually matchable: {gl_adj}")
display(adj_open.orderBy("amount", "side"))
