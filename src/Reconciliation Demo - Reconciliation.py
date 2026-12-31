# Databricks notebook source
# MAGIC %md
# MAGIC # Reconciliation Demo — Reconciliation
# MAGIC
# MAGIC Runs the shared reconciliation SQL (`app/recon_query.sql`) at group grain: each side is aggregated by `recon_key`, FULL OUTER JOINed, and every group classified as `matched`, `amount_mismatch`, `missing_in_external`, `missing_in_gl`, or `duplicate_in_external`. Writes `recon_exceptions` and `recon_summary` in `workspace.recon_demo`, then verifies the result against the known-by-construction discrepancy counts from the data-generation notebook. The Streamlit app re-runs the exact same SQL file on demand.

# COMMAND ----------

# DBTITLE 1,Load shared reconciliation SQL
from pathlib import Path

# Single source of truth: the Streamlit app's Run-reconciliation button executes this same file.
RECON_SQL_PATH = Path("/Workspace/Users/margaret.francisco@gmail.com/dbx_recon_demo/app/recon_query.sql")

# Drop comment lines, then split on the statement-terminating semicolons
text = RECON_SQL_PATH.read_text()
lines = [ln for ln in text.splitlines() if not ln.strip().startswith("--")]
statements = [s.strip() for s in "\n".join(lines).split(";") if s.strip()]
print(f"{RECON_SQL_PATH.name}: {len(statements)} statements")
for i, s in enumerate(statements, 1):
    print(f"  {i}. {s.splitlines()[0]}")

# COMMAND ----------

# DBTITLE 1,Execute reconciliation
for stmt in statements:
    spark.sql(stmt)
    print(f"Executed: {stmt.splitlines()[0]}")
print("Reconciliation tables refreshed")

# COMMAND ----------

# DBTITLE 1,Verify against expected classification
# Expected counts mirror PARAMS in 'Reconciliation Demo - Data Generation'
expected = {
    "matched": 4825,                    # 4800 base + 15 installment + 10 split-charge groups
    "amount_mismatch": 20,
    "missing_in_external": 30,
    "missing_in_gl": 15,
    "duplicate_in_external": 10,
    "manual_review": 8,                  # 5 journal corrections + 3 manual adjustments (non-standard keys)
}

summary = spark.table("workspace.recon_demo.recon_summary")
actual = {r["recon_class"]: r["group_count"] for r in summary.collect()}
for cls, exp in expected.items():
    act = actual.get(cls, 0)
    assert act == exp, f"{cls}: expected {exp} groups, got {act}"
print("All class counts match the injected discrepancies")
display(summary.orderBy("recon_class"))

# Manual-review groups must be exactly the non-standard recon keys
manual = spark.table("workspace.recon_demo.recon_exceptions").where("recon_class = 'manual_review'")
assert manual.where("recon_key RLIKE '^RK-[0-9]{6}$'").count() == 0, "manual_review must only contain non-standard keys"
display(manual.orderBy("recon_key"))

# Many-to-one groups (both directions) must classify as matched with differing line counts
m2o = spark.table("workspace.recon_demo.recon_exceptions").where(
    "recon_class = 'matched' AND gl_line_count <> ext_line_count"
)
m2o_count = m2o.count()
print(f"Many-to-one matched groups: {m2o_count} (expect 25: 15 installments + 10 split charges)")
assert m2o_count == 25, "Many-to-one groups did not all classify as matched"
assert m2o.where("gl_line_count = 1 AND ext_line_count > 1").count() == 15, "Installment groups wrong"
assert m2o.where("gl_line_count > 1 AND ext_line_count = 1").count() == 10, "Split-charge groups wrong"
display(m2o.orderBy("recon_key").limit(10))
