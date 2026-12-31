# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Reconciliation Demo — Data Generation
# MAGIC
# MAGIC Seeded synthetic data for the GL vs external-system reconciliation demo: creates schema `workspace.recon_demo` and writes `gl_ledger` plus `external_system` with parameterized, known-by-construction discrepancies (amount mismatches, one-sided entries, true duplicates) and many-to-one groups in both directions. Fully rerunnable — each run regenerates both tables.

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
    "n_manual_review": 8,            # non-standard recon keys (journal corrections, manual adjustments)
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

def gl_line(recon_key, amount, account):
    global gl_seq
    gl_seq += 1
    return (recon_key, f"GL-{gl_seq:06d}", account, rng.choice(DEPARTMENTS),
            f"GL entry for {rng.choice(VENDORS)}", amount, random_date())

def ext_line(recon_key, line_ref, amount):
    return (recon_key, line_ref, rng.choice(PROCESSORS),
            f"Processor settlement {rng.choice(VENDORS)}", amount, random_date())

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

# 5) True duplicates on the external side: the same line_ref settles twice
for _ in range(PARAMS["n_duplicate_in_external"]):
    key = new_recon_key()
    cents = rng.randint(2000, 500000)
    gl_rows.append(gl_line(key, money(cents), rng.choice(GL_ACCOUNTS)))
    ext_seq += 1
    ref = f"EX-{ext_seq:06d}"
    ext_rows.append(ext_line(key, ref, money(cents)))
    ext_rows.append(ext_line(key, ref, money(cents)))  # duplicated settlement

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

# 8) Manual-review groups: recon keys that do not follow the standard pattern
#    (journal corrections, manual adjustments) cannot be auto-matched. The
#    reconciliation flags them for a human to reconcile.
#    a) Journal corrections: a GL line "<orig_key>-CORR" that clears the amount
#       of an existing (otherwise matched) base group.
#    b) Manual adjustments posted with free-form MANUAL-xxxx keys.
n_corrections = 5
for i in rng.sample(range(PARAMS["n_base_one_to_one"]), n_corrections):
    orig_key, _ref, account, _dept, _desc, amount, _entry = gl_rows[i]
    gl_seq += 1
    gl_rows.append((
        f"{orig_key}-CORR",
        f"GL-{gl_seq:06d}",
        account,
        "Finance",
        f"Journal correction clearing {orig_key}",
        -amount,
        date.today() - timedelta(days=rng.randint(0, 30)),
    ))
for j in range(PARAMS["n_manual_review"] - n_corrections):
    gl_seq += 1
    gl_rows.append((
        f"MANUAL-{j + 1:04d}",
        f"GL-{gl_seq:06d}",
        "4100-Services",
        "Finance",
        "Manual adjustment pending reconciliation",
        money(rng.choice([-1, 1]) * rng.randint(2000, 50000)),
        date.today() - timedelta(days=rng.randint(0, 30)),
    ))

print(f"GL lines: {len(gl_rows)} | External lines: {len(ext_rows)} | Recon groups: {key_seq + PARAMS['n_manual_review']}")

# COMMAND ----------

# DBTITLE 1,Write source tables to Unity Catalog
gl_schema = "recon_key STRING, line_ref STRING, gl_account STRING, department STRING, description STRING, amount DOUBLE, entry_date DATE"
ext_schema = "recon_key STRING, line_ref STRING, processor STRING, description STRING, amount DOUBLE, settled_date DATE"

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

# Expected classification the reconciliation notebook is verified against
expected = {
    "matched": PARAMS["n_base_one_to_one"] + PARAMS["n_installments"] + PARAMS["n_split_charges"],
    "amount_mismatch": PARAMS["n_amount_mismatch"],
    "missing_in_external": PARAMS["n_missing_in_external"],
    "missing_in_gl": PARAMS["n_missing_in_gl"],
    "duplicate_in_external": PARAMS["n_duplicate_in_external"],
    "manual_review": PARAMS["n_manual_review"],
}
assert sum(expected.values()) == key_seq + PARAMS["n_manual_review"], "Expected class counts must cover every group"
display(expected)
display(spark.table("workspace.recon_demo.gl_ledger").limit(5))
