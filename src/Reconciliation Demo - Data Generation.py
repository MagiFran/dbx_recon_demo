# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Reconciliation Demo — Data Generation
# MAGIC
# MAGIC Seeded synthetic data for the GL vs external-system reconciliation demo. The object lifecycle AND data lifecycle are controlled **only from this notebook**:
# MAGIC
# MAGIC * **Setup — Drop / Create** — the object lifecycle: **Drop** removes ALL demo objects (source tables, the match table — manual matches included — the summary view and the batch control table); **Create** rebuilds the EMPTY tables and the live summary view, and restores the app principal's object-level grants. Objects are created here only, never during data generation or reconciliation.
# MAGIC * **Reset** — rebuilds a fresh backlog with parameterized scenario counts, known by construction — WITHOUT dropping or creating objects: source tables are overwritten, the match table is truncated (manual matches included), and batch numbering restarts at 0.
# MAGIC * **Append** — adds a new numbered batch of transactions to both source tables, continuing line-ref and recon-key numbering so every batch uses fresh keys. Seed = SEED + batch number, so each batch's content is deterministic.
# MAGIC
# MAGIC Appended data stays unreconciled until the next reconciliation run, which matches only open lines; existing automatic and manual matches are retained until a Reset clears them. The Streamlit app can only run the automatic reconciliation and create manual matches — it never creates, drops, or regenerates data or objects.

# COMMAND ----------

# DBTITLE 1,Parameters
import random
from datetime import date, timedelta

SEED = 42  # backlog seed; each appended batch uses SEED + batch_no

# Backlog scenarios — rebuilt only by the Reset cell (which clears ALL data,
# manual matches included). Counts are known by construction.
PARAMS = {
    "n_base_one_to_one": 4800,       # ordinary 1:1 groups (auto-matched)
    "n_amount_mismatch": 20,         # both sides present, totals differ
    "n_missing_in_external": 30,    # groups only in the GL
    "n_missing_in_gl": 15,           # groups only in the external system (fees, chargebacks)
    "n_duplicate_in_external": 10,   # external side settles the same charge twice
    "n_installments": 15,            # 1 GL line settled by 2-4 external lines
    "n_split_charges": 10,           # 2-3 GL lines settle 1 external line
    "n_corrected_groups": 5,         # journal-corrected groups; tie out and auto-match
    "n_key_mismatched": 3,           # equal amounts under different recon keys per side; human matches in app
}

# Incremental batch scenarios — appended by the Append cell, one batch per run
APPEND_PARAMS = {
    "n_base_one_to_one": 30,        # ordinary 1:1 groups (auto-matched)
    "n_amount_mismatch": 1,         # both sides present, totals differ
    "n_missing_in_external": 1,    # GL-only group
    "n_missing_in_gl": 1,           # external-only group
    "n_duplicate_in_external": 1,  # settled twice on the external side
    "n_installments": 1,           # 1 GL line, 2-4 external lines
    "n_split_charges": 1,           # 2-3 GL lines, 1 external line
    "n_corrected_groups": 1,        # journal-corrected; ties out and auto-matches
    "n_key_mismatched": 1,          # human-only pair
}
print(f"SEED {SEED} | Backlog: {sum(PARAMS.values())} groups | Append batch: {sum(APPEND_PARAMS.values())} groups")
print(PARAMS)
print(APPEND_PARAMS)

# COMMAND ----------

# DBTITLE 1,Generation helpers
from datetime import datetime

SCHEMA = "workspace.recon_demo"

GL_ACCOUNTS = ["4000-Sales", "4100-Services", "5000-Marketing", "6000-Operations",
               "6100-IT", "6200-Facilities", "7000-Travel"]
DEPARTMENTS = ["Finance", "Marketing", "Operations", "IT", "HR", "Sales"]
PROCESSORS = ["Stripe", "Adyen", "PayPal", "Worldpay", "Checkout.com"]
VENDORS = ["Acme Corp", "Globex", "Initech", "Umbrella Ltd", "Soylent Green",
           "Hooli", "Pied Piper", "Vandelay Industries"]

GL_SCHEMA_DDL = "recon_key STRING, line_ref STRING, gl_account STRING, department STRING, description STRING, amount DOUBLE, entry_date DATE"
EXT_SCHEMA_DDL = "recon_key STRING, line_ref STRING, processor STRING, description STRING, amount DOUBLE, settled_date DATE"
BATCH_EXP_DDL = ("batch_no INT, gl_lines INT, ext_lines INT, auto_groups INT, "
                 "open_gl INT, open_ext INT, m2o_gl_one INT, m2o_gl_many INT, "
                 "adj_pairs INT, created_at TIMESTAMP")
MATCH_SCHEMA_DDL = ("match_id STRING, recon_key STRING, match_type STRING, side STRING, "
                    "line_ref STRING, amount DOUBLE, matched_by STRING, matched_at TIMESTAMP")

# Live summary view over the current data — KPIs are correct at all times,
# including right after a manual match. run_ts is the live compute time.
# Created only by the Setup (Create) cell in this notebook.
SUMMARY_VIEW_DDL = f"""CREATE OR REPLACE VIEW {SCHEMA}.recon_summary AS
WITH per_match AS (
  SELECT match_id,
         MAX(match_type) AS match_type,
         MAX(recon_key) AS recon_key,
         ROUND(SUM(CASE WHEN side = 'gl' THEN amount END), 2) AS gl_amount,
         ROUND(SUM(CASE WHEN side = 'external' THEN amount END), 2) AS ext_amount
  FROM {SCHEMA}.recon_matches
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
FROM {SCHEMA}.gl_ledger
WHERE NOT EXISTS (SELECT 1 FROM {SCHEMA}.recon_matches m
                  WHERE m.side = 'gl' AND m.line_ref = gl_ledger.line_ref)
UNION ALL
SELECT 'open_external_lines', COUNT(*), ROUND(SUM(amount), 2), current_timestamp()
FROM {SCHEMA}.external_system
WHERE NOT EXISTS (SELECT 1 FROM {SCHEMA}.recon_matches m
                  WHERE m.side = 'external' AND m.line_ref = external_system.line_ref)"""


def batch_expectations(params, gl_rows, ext_rows):
    """Known-by-construction reconciliation expectations for one batch of `params`."""
    return {
        "gl_lines": len(gl_rows),
        "ext_lines": len(ext_rows),
        # groups whose GL and external totals tie: auto-matched by the engine
        "auto_groups": (params["n_base_one_to_one"] + params["n_installments"]
                        + params["n_split_charges"] + params["n_corrected_groups"]),
        "open_gl": (params["n_amount_mismatch"] + params["n_missing_in_external"]
                    + params["n_duplicate_in_external"] + params["n_key_mismatched"]),
        "open_ext": (params["n_amount_mismatch"] + params["n_missing_in_gl"]
                     + 2 * params["n_duplicate_in_external"] + params["n_key_mismatched"]),
        "m2o_gl_one": params["n_installments"],                       # 1 GL line, many external
        "m2o_gl_many": params["n_split_charges"] + params["n_corrected_groups"],  # many GL, 1 external
        "adj_pairs": params["n_key_mismatched"],
    }


def generate_batch(params, seed, counters):
    """Generate one batch of GL and external-system lines.

    `seed` makes the batch deterministic; `counters` (key_seq, gl_seq, ext_seq,
    adj_seq) continue the recon-key and line-ref numbering so every batch uses
    fresh keys and never lands inside an already-matched group. Returns
    (gl_rows, ext_rows, counters, expectations).
    """
    rng = random.Random(seed)
    key_seq, gl_seq, ext_seq, adj_seq = counters
    gl_rows, ext_rows = [], []

    def new_recon_key():
        nonlocal key_seq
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

    def gl_line(recon_key, amount, account, description=None):
        nonlocal gl_seq
        gl_seq += 1
        return (recon_key, f"GL-{gl_seq:06d}", account, rng.choice(DEPARTMENTS),
                description or f"GL entry for {rng.choice(VENDORS)}", amount, random_date())

    def ext_line(recon_key, line_ref, amount, description=None):
        return (recon_key, line_ref, rng.choice(PROCESSORS),
                description or f"Processor settlement {rng.choice(VENDORS)}", amount, random_date())

    # 1) Ordinary 1:1 groups
    for _ in range(params["n_base_one_to_one"]):
        key = new_recon_key()
        cents = rng.randint(2000, 500000)
        gl_rows.append(gl_line(key, money(cents), rng.choice(GL_ACCOUNTS)))
        ext_seq += 1
        ext_rows.append(ext_line(key, f"EX-{ext_seq:06d}", money(cents)))

    # 2) Amount mismatches: external total differs from the GL line
    for _ in range(params["n_amount_mismatch"]):
        key = new_recon_key()
        cents = rng.randint(2000, 500000)
        gl_rows.append(gl_line(key, money(cents), rng.choice(GL_ACCOUNTS)))
        ext_seq += 1
        delta = rng.choice([-1, 1]) * rng.randint(50, 5000)
        ext_rows.append(ext_line(key, f"EX-{ext_seq:06d}", money(cents + delta)))

    # 3) GL-only groups (missing on the external side)
    for _ in range(params["n_missing_in_external"]):
        key = new_recon_key()
        cents = rng.randint(2000, 500000)
        gl_rows.append(gl_line(key, money(cents), rng.choice(GL_ACCOUNTS)))

    # 4) External-only groups (missing in the GL): processor fees, chargebacks
    for _ in range(params["n_missing_in_gl"]):
        key = new_recon_key()
        cents = rng.randint(1500, 40000)
        ext_seq += 1
        ext_rows.append(ext_line(key, f"EX-{ext_seq:06d}", money(cents)))

    # 5) Duplicated settlements: the processor settles the same charge twice
    #    (two distinct settlement lines, equal amounts, one GL booking)
    for _ in range(params["n_duplicate_in_external"]):
        key = new_recon_key()
        cents = rng.randint(2000, 500000)
        gl_rows.append(gl_line(key, money(cents), rng.choice(GL_ACCOUNTS)))
        for _dup in range(2):
            ext_seq += 1
            ext_rows.append(ext_line(key, f"EX-{ext_seq:06d}", money(cents),
                                      description="Duplicated settlement"))

    # 6) Many-to-one: one GL line settled by 2-4 external installments (sums equal)
    for _ in range(params["n_installments"]):
        key = new_recon_key()
        cents = rng.randint(20000, 500000)
        gl_rows.append(gl_line(key, money(cents), rng.choice(GL_ACCOUNTS)))
        for part in split_cents(cents, rng.randint(2, 4)):
            ext_seq += 1
            ext_rows.append(ext_line(key, f"EX-{ext_seq:06d}", money(part)))

    # 7) Many-to-one the other way: 2-3 GL lines (charge split across accounts) settle one external line
    for _ in range(params["n_split_charges"]):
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
    #    ties out — the match engine settles these automatically.
    for _ in range(params["n_corrected_groups"]):
        key = new_recon_key()
        total = rng.randint(20000, 500000)
        delta = rng.randint(1, 5000)
        gl_rows.append(gl_line(key, money(total + delta), rng.choice(GL_ACCOUNTS)))
        gl_rows.append(gl_line(key, money(-delta), "4100-Services",
                               description=f"Journal correction for {key}"))
        ext_seq += 1
        ext_rows.append(ext_line(key, f"EX-{ext_seq:06d}", money(total)))

    # 9) Key-mismatched adjustment pairs: posted on both systems with equal
    #    amounts but DIFFERENT recon keys per side, so the match engine can never
    #    pair them — only a human can, in the app's two-table matcher.
    for _ in range(params["n_key_mismatched"]):
        adj_seq += 1
        gl_key = f"ADJ-GL-{adj_seq:04d}"
        ext_key = f"ADJ-EXT-{adj_seq:04d}"
        cents = rng.randint(2000, 50000)
        gl_rows.append(gl_line(gl_key, money(cents), "4100-Services",
                               description="Manual adjustment"))
        ext_seq += 1
        ext_rows.append(ext_line(ext_key, f"EX-{ext_seq:06d}", money(cents),
                                 description="Manual adjustment"))

    return gl_rows, ext_rows, (key_seq, gl_seq, ext_seq, adj_seq), batch_expectations(params, gl_rows, ext_rows)

# COMMAND ----------

# DBTITLE 1,Setup — drop all demo objects
# SETUP (object lifecycle) — drop ALL demo objects: source tables, the match
# table (automatic AND manual matches included), the summary view, and the
# batch control table. Run this only to tear the environment down; the Create
# cell below rebuilds the empty objects. Data generation never drops objects.
def _drop(name):
    for ddl in (f"DROP TABLE IF EXISTS {SCHEMA}.{name}", f"DROP VIEW IF EXISTS {SCHEMA}.{name}"):
        try:
            spark.sql(ddl)
        except Exception:
            pass  # object is of the other kind (table vs view) or already gone

for obj in ("gl_ledger", "external_system", "recon_matches", "recon_summary", "batch_expectations"):
    _drop(obj)
print("Dropped all recon_demo objects — run the Create cell to rebuild them empty")

# COMMAND ----------

# DBTITLE 1,Setup — create empty tables and views
# SETUP (object lifecycle) — create the EMPTY demo objects. Tables and views
# are created here only: the Reset and Append cells just write data, and the
# reconciliation notebook and app only add match rows. Also restores the app
# principal's object-level grants (dropped along with the objects above) —
# scoped to existing objects, never CREATE privileges.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")

for table, ddl in (
    ("gl_ledger", GL_SCHEMA_DDL),
    ("external_system", EXT_SCHEMA_DDL),
    ("recon_matches", MATCH_SCHEMA_DDL),
    ("batch_expectations", BATCH_EXP_DDL),
):
    spark.sql(f"CREATE TABLE IF NOT EXISTS {SCHEMA}.{table} ({ddl})")
    print(f"Empty table {table} present (created if absent)")

spark.sql(SUMMARY_VIEW_DDL)
print("Live summary view recon_summary present")

APP_PRINCIPAL = "5710d58a-0b43-4aae-ae8c-0687024b702b"  # app-149ycb recon-demo-app
for grant_sql in (
    f"GRANT SELECT ON TABLE {SCHEMA}.gl_ledger TO `{APP_PRINCIPAL}`",
    f"GRANT SELECT ON TABLE {SCHEMA}.external_system TO `{APP_PRINCIPAL}`",
    f"GRANT SELECT, MODIFY ON TABLE {SCHEMA}.recon_matches TO `{APP_PRINCIPAL}`",
    f"GRANT SELECT ON VIEW {SCHEMA}.recon_summary TO `{APP_PRINCIPAL}`",
):
    try:
        spark.sql(grant_sql)
        print(f"Restored app grant: {grant_sql.split(' ON ')[1].split(' TO ')[0]}")
    except Exception as exc:  # noqa: BLE001 - non-owners can still generate data
        print(f"WARNING: could not restore a grant ({exc}). The app may fail until "
              f"an owner re-grants its object-level privileges.")

# COMMAND ----------

# DBTITLE 1,Reset — rebuild the backlog
# RESET — rebuild the backlog WITHOUT dropping or creating objects (the Setup
# cells above own the object lifecycle): source tables are overwritten with a
# fresh backlog, the match table is truncated (automatic AND manual matches
# cleared), and batch numbering restarts at 0.
assert spark.catalog.tableExists(f"{SCHEMA}.gl_ledger"), "Objects missing — run the Setup (Create) cell first"
assert spark.catalog.tableExists(f"{SCHEMA}.recon_matches"), "Objects missing — run the Setup (Create) cell first"

spark.sql(f"TRUNCATE TABLE {SCHEMA}.recon_matches")
print("Match table truncated (manual matches included)")

gl_rows, ext_rows, counters, exp = generate_batch(PARAMS, SEED, (0, 0, 0, 0))

spark.createDataFrame(gl_rows, GL_SCHEMA_DDL).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SCHEMA}.gl_ledger")
spark.createDataFrame(ext_rows, EXT_SCHEMA_DDL).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SCHEMA}.external_system")

row = (0, exp["gl_lines"], exp["ext_lines"], exp["auto_groups"], exp["open_gl"], exp["open_ext"],
       exp["m2o_gl_one"], exp["m2o_gl_many"], exp["adj_pairs"], datetime.now())
spark.createDataFrame([row], BATCH_EXP_DDL).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SCHEMA}.batch_expectations")

print(f"Backlog (batch 0) written: {exp['gl_lines']} GL lines, {exp['ext_lines']} external lines")
print("Run the reconciliation (notebook or the app's Run button) to match the backlog")

# COMMAND ----------

# DBTITLE 1,Append — add a new batch
# APPEND — add a new numbered batch of transactions to both source tables.
# Every run adds a fresh batch (no replace semantics); all existing data,
# automatic matches and manual matches are retained. Seed = SEED + batch_no,
# so each batch's content is deterministic and reproducible.
def _max_counter(sql):
    return int(spark.sql(sql).collect()[0]["n"] or 0)

assert spark.catalog.tableExists(f"{SCHEMA}.gl_ledger"), "No backlog — run the Reset cell first"

batch_no = _max_counter(f"SELECT MAX(batch_no) AS n FROM {SCHEMA}.batch_expectations") + 1

# Continue numbering from what is already in the tables (fresh keys, no reuse)
key_seq = _max_counter(
    f"SELECT MAX(CAST(regexp_replace(recon_key, '^RK-', '') AS INT)) AS n FROM "
    f"(SELECT recon_key FROM {SCHEMA}.gl_ledger UNION ALL SELECT recon_key FROM {SCHEMA}.external_system) "
    f"WHERE recon_key LIKE 'RK-%'")
gl_seq = _max_counter(f"SELECT MAX(CAST(regexp_replace(line_ref, '^GL-', '') AS INT)) AS n FROM {SCHEMA}.gl_ledger")
ext_seq = _max_counter(f"SELECT MAX(CAST(regexp_replace(line_ref, '^EX-', '') AS INT)) AS n FROM {SCHEMA}.external_system")
adj_seq = _max_counter(f"SELECT MAX(CAST(regexp_replace(recon_key, '^ADJ-GL-', '') AS INT)) AS n FROM {SCHEMA}.gl_ledger WHERE recon_key LIKE 'ADJ-GL-%'")

gl_rows, ext_rows, counters, exp = generate_batch(APPEND_PARAMS, SEED + batch_no, (key_seq, gl_seq, ext_seq, adj_seq))

spark.createDataFrame(gl_rows, GL_SCHEMA_DDL).write.mode("append").saveAsTable(f"{SCHEMA}.gl_ledger")
spark.createDataFrame(ext_rows, EXT_SCHEMA_DDL).write.mode("append").saveAsTable(f"{SCHEMA}.external_system")

row = (batch_no, exp["gl_lines"], exp["ext_lines"], exp["auto_groups"], exp["open_gl"], exp["open_ext"],
       exp["m2o_gl_one"], exp["m2o_gl_many"], exp["adj_pairs"], datetime.now())
spark.createDataFrame([row], BATCH_EXP_DDL).write.mode("append").saveAsTable(f"{SCHEMA}.batch_expectations")

print(f"Appended batch {batch_no}: {exp['gl_lines']} GL lines, {exp['ext_lines']} external lines")
print("Run the reconciliation (notebook or the app's Run button) to match the new batch")
display(spark.table(f"{SCHEMA}.batch_expectations"))

# COMMAND ----------

# DBTITLE 1,Verify written data
# Verify the source tables against the accumulated batch control table
exp_rows = spark.table(f"{SCHEMA}.batch_expectations").orderBy("batch_no").collect()
assert exp_rows, "No batches recorded — run the Reset cell first"

cols = ("gl_lines", "ext_lines", "auto_groups", "open_gl", "open_ext", "m2o_gl_one", "m2o_gl_many", "adj_pairs")
tot = {c: sum(r[c] for r in exp_rows) for c in cols}

gl_count = spark.table(f"{SCHEMA}.gl_ledger").count()
ext_count = spark.table(f"{SCHEMA}.external_system").count()
print(f"gl_ledger rows:        {gl_count} (expected {tot['gl_lines']})")
print(f"external_system rows: {ext_count} (expected {tot['ext_lines']})")
assert gl_count == tot["gl_lines"] and ext_count == tot["ext_lines"], "Row counts do not match accumulated batches"

# Appended numbering must never collide: line refs unique per side
for table in ("gl_ledger", "external_system"):
    dupes = spark.sql(
        f"SELECT count(*) AS c FROM (SELECT line_ref FROM {SCHEMA}.{table} "
        f"GROUP BY line_ref HAVING count(*) > 1)"
    ).collect()[0]["c"]
    assert dupes == 0, f"Duplicate line_ref values in {table}"
print("Line refs unique per side — batch numbering never collides")

# Expected state after the NEXT automatic reconciliation (recon_query.sql)
print(f"Batches: {len(exp_rows)} | Expected after next run: auto-matched groups {tot['auto_groups']}, "
      f"open GL lines {tot['open_gl']}, open external lines {tot['open_ext']}")
display(spark.table(f"{SCHEMA}.batch_expectations"))
