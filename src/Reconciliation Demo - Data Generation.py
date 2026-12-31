# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Reconciliation Demo — Data Generation
# MAGIC
# MAGIC Seeded synthetic data for the GL vs external-system reconciliation demo: creates schema `workspace.recon_demo` and writes `gl_ledger` plus `external_system` with parameterized, known-by-construction discrepancies (amount mismatches, one-sided entries, duplicated settlements) and many-to-one groups in both directions. Lines flagged `requires_manual` (journal corrections, manual adjustments) are left for a human to match in the app. Fully rerunnable — each run regenerates both tables.

# COMMAND ----------

# DBTITLE 1,Parameters
import random
from datetime import date, timedelta

SEED = 42
rng = random.Random(SEED)

# Group counts. The reconciliation notebook is verified against these numbers.
PARAMS = {
    "n_base_one_to_one": 4800,       # ordinary 1:1 groups (matched)
    "n_amount_mismatch": 20,         # both sides present, totals differ
    "n_missing_in_external": 30,    # groups only in the GL
    "n_missing_in_gl": 15,           # groups only in the external system (fees, chargebacks)
    "n_duplicate_in_external": 10,   # external side repeats a line_ref (true duplicate)
    "n_installments": 15,            # 1 GL line settled by 2-4 external lines
    "n_split_charges": 10,           # 2-3 GL lines (split across accounts) settle 1 external line
    "n_corrected_groups": 5,         # GL posted wrong, then journal-corrected in the GL; human matches in app
    "n_manual_adjustments": 3,       # adjustment lines on both systems; human matches in app
}
print(PARAMS)

# COMMAND ----------

# DBTITLE 1,Create schema
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.recon_demo")
print("Schema workspace.recon_demo ready")

# COMMAND ----------

# DBTITLE 1,Generate GL and external-system data
GL_ACCOUNTS = ["4000-Sales", "4100-Services", "5000-Marketing", "6000-Operations",
                "6100-IT", "6200-Facilities", "7000-Travel"]
DEPARTMENTS = ["Finance", "Marketing", "Operations", "IT", "HR", "Sales"]
PROCESSORS = ["Stripe", "Adyen", "PayPal", "Worldpay", "Checkout.com"]
VENDORS = ["Acme Corp", "Globex", "Initech", "Umbrella Ltd", "Soylent Green",
           "Hooli", "Pied Piper", "Vandelay Industries"]

key_seq = 0
gl_seq = 0
ext_seq = 0
gl_rows = []
ext_rows = []

def new_recon_key():
    global key_seq
    key_seq += 1
    return f"RK-{key_seq:06d}"

def random_date():
    return date.today() - timedelta(days=rng.randint(1, 365))

def money(cents):
    """Integer cents -> dollar amount, so split parts sum back to the total."""
    return round(cents / 100.0, 2)

def split_cents(total, k):
    """Split an integer-cents total into k near-equal integer-cents parts."""
    base = total // k
    parts = [base] * k
    parts[-1] += total - base * k
    return parts

def gl_line(recon_key, amount, account, requires_manual=False, description=None):
    global gl_seq
    gl_seq += 1
    return (recon_key, f"GL-{gl_seq:06d}", account, rng.choice(DEPARTMENTS),
            description or f"GL entry for {rng.choice(VENDORS)}", amount, random_date(), requires_manual)

def ext_line(recon_key, line_ref, amount, requires_manual=False, description=None):
    return (recon_key, line_ref, rng.choice(PROCESSORS),
            description or f"Processor settlement {rng.choice(VENDORS)}", amount, random_date(), requires_manual)

# 1) Ordinary 1:1 groups
for _ in range(PARAMS["n_base_one_to_one"]):
    key = new_recon_key()
    cents = rng.randint(2000, 500000)
    gl_rows.append(gl_line(key, money(cents), rng.choice(GL_ACCOUNTS)))
    ext_seq += 1
    ext_rows.append(ext_line(key, f"EX-{ext_seq:06d}", money(cents)))

# 2) Amount mismatches: external total differs from the GL line
for _ in range(PARAMS["n_amount_mismatch"]):
    key = new_recon_key()
    cents = rng.randint(2000, 500000)
    gl_rows.append(gl_line(key, money(cents), rng.choice(GL_ACCOUNTS)))
    ext_seq += 1
    delta = rng.choice([-1, 1]) * rng.randint(50, 5000)
    ext_rows.append(ext_line(key, f"EX-{ext_seq:06d}", money(cents + delta)))

# 3) GL-only groups (missing on the external side)
for _ in range(PARAMS["n_missing_in_external"]):
    key = new_recon_key()
    cents = rng.randint(2000, 500000)
    gl_rows.append(gl_line(key, money(cents), rng.choice(GL_ACCOUNTS)))

# 4) External-only groups (missing in the GL): processor fees, chargebacks
for _ in range(PARAMS["n_missing_in_gl"]):
    key = new_recon_key()
    cents = rng.randint(1500, 40000)
    ext_seq += 1
    ext_rows.append(ext_line(key, f"EX-{ext_seq:06d}", money(cents)))

# 5) Duplicated settlements: the processor settles the same charge twice
#    (two distinct settlement lines, equal amounts, one GL booking)
for _ in range(PARAMS["n_duplicate_in_external"]):
    key = new_recon_key()
    cents = rng.randint(2000, 500000)
    gl_rows.append(gl_line(key, money(cents), rng.choice(GL_ACCOUNTS)))
    for _dup in range(2):
        ext_seq += 1
        ext_rows.append(ext_line(key, f"EX-{ext_seq:06d}", money(cents),
                                  description="Duplicated settlement"))

# 6) Many-to-one: one GL line settled by 2-4 external installments (sums equal)
for _ in range(PARAMS["n_installments"]):
    key = new_recon_key()
    cents = rng.randint(20000, 500000)
    gl_rows.append(gl_line(key, money(cents), rng.choice(GL_ACCOUNTS)))
    for part in split_cents(cents, rng.randint(2, 4)):
        ext_seq += 1
        ext_rows.append(ext_line(key, f"EX-{ext_seq:06d}", money(part)))

# 7) Many-to-one the other way: 2-3 GL lines (charge split across accounts) settle one external line
for _ in range(PARAMS["n_split_charges"]):
    key = new_recon_key()
    cents = rng.randint(20000, 500000)
    k = rng.randint(2, 3)
    accounts = rng.sample(GL_ACCOUNTS, k)
    for account, part in zip(accounts, split_cents(cents, k)):
        gl_rows.append(gl_line(key, money(part), account))
    ext_seq += 1
    ext_rows.append(ext_line(key, f"EX-{ext_seq:06d}", money(cents)))

# 8) Corrected groups: the GL posted the wrong amount, then a journal
#    correction was made IN THE GL (a separate negative line) so the group
#    ties out. Flagged requires_manual so the match engine leaves them for a
#    human to match in the app (corrections happen in the GL, not in the app).
for _ in range(PARAMS["n_corrected_groups"]):
    key = new_recon_key()
    total = rng.randint(20000, 500000)
    delta = rng.randint(1, 5000)
    gl_rows.append(gl_line(key, money(total + delta), rng.choice(GL_ACCOUNTS)))
    gl_rows.append(gl_line(key, money(-delta), "4100-Services", requires_manual=True,
                           description=f"Journal correction for {key}"))
    ext_seq += 1
    ext_rows.append(ext_line(key, f"EX-{ext_seq:06d}", money(total),
                             requires_manual=True))

# 9) Manual adjustments: posted on both systems with non-standard keys and
#    equal amounts; flagged so only a human can match them in the app.
for j in range(PARAMS["n_manual_adjustments"]):
    key = f"MANUAL-{j + 1:04d}"
    cents = rng.randint(2000, 50000)
    gl_rows.append(gl_line(key, money(cents), "4100-Services", requires_manual=True,
                           description="Manual adjustment"))
    ext_seq += 1
    ext_rows.append(ext_line(key, f"EX-{ext_seq:06d}", money(cents),
                             requires_manual=True, description="Manual adjustment"))

print(f"GL lines: {len(gl_rows)} | External lines: {len(ext_rows)} | "
      f"Recon groups: {key_seq + PARAMS['n_manual_adjustments']}")

# COMMAND ----------

# DBTITLE 1,Write source tables to Unity Catalog
gl_schema = "recon_key STRING, line_ref STRING, gl_account STRING, department STRING, description STRING, amount DOUBLE, entry_date DATE, requires_manual BOOLEAN"
ext_schema = "recon_key STRING, line_ref STRING, processor STRING, description STRING, amount DOUBLE, settled_date DATE, requires_manual BOOLEAN"

gl_df = spark.createDataFrame(gl_rows, gl_schema)
ext_df = spark.createDataFrame(ext_rows, ext_schema)

gl_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.recon_demo.gl_ledger")
ext_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.recon_demo.external_system")

print("Wrote workspace.recon_demo.gl_ledger and workspace.recon_demo.external_system")

# COMMAND ----------

# DBTITLE 1,Verify written data
gl_written = spark.table("workspace.recon_demo.gl_ledger").count()
ext_written = spark.table("workspace.recon_demo.external_system").count()
print(f"gl_ledger rows:        {gl_written} (expected {len(gl_rows)})")
print(f"external_system rows: {ext_written} (expected {len(ext_rows)})")
assert gl_written == len(gl_rows) and ext_written == len(ext_rows), "Row counts do not match what was generated"

# Expected state after the AUTOMATIC reconciliation (recon_query.sql):
# clean groups whose totals tie are auto-matched
expected = {
    "auto_matched_groups": (PARAMS["n_base_one_to_one"] + PARAMS["n_installments"]
                            + PARAMS["n_split_charges"]),
    "open_gl_lines": (
        PARAMS["n_amount_mismatch"]              # GL lines of mismatch groups
        + PARAMS["n_missing_in_external"]        # GL-only groups
        + PARAMS["n_duplicate_in_external"]      # one GL booking per duplicated settlement
        + 2 * PARAMS["n_corrected_groups"]        # original + correction lines
        + PARAMS["n_manual_adjustments"]          # adjustment GL lines
    ),
    "open_external_lines": (
        PARAMS["n_amount_mismatch"]
        + PARAMS["n_missing_in_gl"]
        + 2 * PARAMS["n_duplicate_in_external"]  # both duplicate settlement lines
        + PARAMS["n_corrected_groups"]
        + PARAMS["n_manual_adjustments"]
    ),
}
display(expected)
display(spark.table("workspace.recon_demo.gl_ledger").limit(5))
