# Databricks notebook source
# MAGIC %md
# MAGIC # Reconciliation Demo — Reconciliation
# MAGIC
# MAGIC Runs the shared match-engine SQL (`app/recon_query.sql`): every group present on both sides whose GL and external totals tie exactly is matched automatically — one `recon_matches` row per line, linked by `line_ref` primary keys, all lines of a group sharing a `match_id`. Everything the engine cannot prove (mismatched amounts, one-sided entries, duplicated settlements, key-mismatched adjustment pairs) is left open for a human to match in the app; the source tables carry no flags. Manual matches are preserved across runs. Writes `recon_matches` and `recon_summary` in `workspace.recon_demo`, then verifies the result against the known-by-construction counts from the data-generation notebook. The Streamlit app re-runs the exact same SQL file on demand.

# COMMAND ----------

# DBTITLE 1,Load shared reconciliation SQL
from pathlib import Path

# Single source of truth: the Streamlit app's Run-reconciliation button executes this same file.
RECON_SQL_PATH = Path("/Workspace/Users/margaret.francisco@gmail.com/dbx_recon_demo/app/recon_query.sql")

# Drop comment lines, then split on the statement-terminating semicolons
text = RECON_SQL_PATH.read_text()
lines = [ln for ln in text.splitlines() if not ln.strip().startswith("--")]
statements = [s.strip() for s in "\n".join(lines).split(";") if s.strip()]
assert len(statements) == 3, f"Expected 3 statements, found {len(statements)}"
print(f"{RECON_SQL_PATH.name}: {len(statements)} statements")
for i, s in enumerate(statements, 1):
    print(f"  {i}. {s.splitlines()[0]}")

# COMMAND ----------

# DBTITLE 1,Execute reconciliation
# The match-based model replaces the retired exception classification
spark.sql("DROP TABLE IF EXISTS workspace.recon_demo.recon_exceptions")

for stmt in statements:
    spark.sql(stmt)
    print(f"Executed: {stmt.splitlines()[0]}")
print("Reconciliation tables refreshed")

# COMMAND ----------

# DBTITLE 1,Verify against expected classification
import pyspark.sql.functions as F

matches = spark.table("workspace.recon_demo.recon_matches")

# Manual matches grow as humans pair open lines in the app, so the expected
# manual/open counts are derived from the matches table against the
# known-by-construction baselines (which assume zero manual matches)
manual_rows = matches.where("match_type = 'manual'")
expected = {
    "automatic_matches": 4830,           # 4800 base + 15 installment + 10 split-charge + 5 journal-corrected groups
    "manual_matches": manual_rows.select("match_id").distinct().count(),
    "open_gl_lines": 63 - manual_rows.where("side = 'gl'").count(),           # 20 mismatch + 30 GL-only + 10 duplicate + 3 key-mismatched, minus manually matched
    "open_external_lines": 58 - manual_rows.where("side = 'external'").count(),  # 20 mismatch + 15 external-only + 20 duplicate + 3 key-mismatched, minus manually matched
}

summary = spark.table("workspace.recon_demo.recon_summary")
actual = {r["bucket"]: r["item_count"] for r in summary.collect()}
for bucket, exp in expected.items():
    act = actual.get(bucket, 0)
    assert act == exp, f"{bucket}: expected {exp}, got {act}"
print("Match counts and open items match the injected discrepancies")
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

# Many-to-one automatic matches (both directions)
m2o = per_match.where("match_type = 'automatic' AND gl_lines <> ext_lines")
m2o_count = m2o.count()
print(f"Many-to-one automatic matches: {m2o_count} (expect 30: 15 installments + 10 split charges + 5 corrected groups)")
assert m2o_count == 30, "Many-to-one groups did not all match automatically"
assert m2o.where("gl_lines = 1 AND ext_lines > 1").count() == 15, "Installment matches wrong"
assert m2o.where("gl_lines > 1 AND ext_lines = 1").count() == 15, "Split-charge + corrected matches wrong"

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
expected_adj = 6 - matched_adj
print(f"Key-mismatched adjustment lines left open for the app: {adj_open.count()} (expect {expected_adj}: 3 pairs x 2 minus {matched_adj} manually matched)")
assert adj_open.count() == expected_adj, "Unmatched key-mismatched adjustment lines must remain open"
gl_adj = {r["amount"] for r in adj_open.where("side = 'gl'").collect()}
ext_adj = {r["amount"] for r in adj_open.where("side = 'external'").collect()}
assert gl_adj == ext_adj, "Remaining adjustment amounts must pair up across sides"
print(f"Adjustment pairs still manually matchable: {sorted(gl_adj)}")
display(adj_open.orderBy("amount", "side"))
