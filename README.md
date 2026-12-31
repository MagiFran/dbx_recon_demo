# Reconciliation Demo (dbx_recon_demo)

A self-contained Databricks reconciliation demo: a seeded synthetic **general ledger (GL)** is reconciled against an **external system feed** (e.g. a payment processor), with known-by-construction discrepancies and many-to-one groups in both directions. Data arrives in **numbered batches** (notebook Reset or Append), the match engine is **incremental** (matches only unreconciled lines, never rewrites existing matches), and `recon_summary` is a **live view**. Results persist to Unity Catalog, and a Streamlit Databricks App (deployed Git-backed from this repo) provides an interactive demo.

## How it works

* `src/Reconciliation Demo - Data Generation` — controls the whole data lifecycle from the notebook (the app never creates, drops, or regenerates data). Cells:
  * **Parameters** — `SEED`, backlog scenario counts `PARAMS`, and per-batch counts `APPEND_PARAMS` (all parameterizable).
  * **Reset** — drops ALL demo data (`gl_ledger`, `external_system`, `recon_matches`, the `recon_summary` view, `batch_expectations` — manual matches included) and rebuilds a fresh backlog, recording its expectations as batch 0.
  * **Append** — adds a new numbered batch to both source tables. `line_ref` (GL-/EX-) and `recon_key` (RK-) numbering continue from each table's current max, so every batch uses fresh keys and never lands inside a partially matched group. Seed = `SEED + batch_no`, so each batch's content is deterministic.
  * Source tables: `gl_ledger` (GL line items) and `external_system` (external settlement lines). Reconciliation unit is the `recon_key` group; `line_ref` is each line's primary key. The source tables carry no flags — in a real reconciliation you cannot know in advance which lines will need a human.
  * `workspace.recon_demo.batch_expectations` — control table, one row per batch with known-by-construction counts (lines per side, auto-matchable groups, open deltas per side, many-to-one splits, key-mismatched pairs); the reconciliation notebook verifies results against its accumulated sum.
  * Injected, parameterized scenarios: amount mismatches, one-sided entries, duplicated settlements (processor settles twice), many-to-one groups (one GL line settled by 2–4 external installments; and 2–3 GL lines splitting one external charge), journal-corrected groups (GL posted wrong, then a negative correction line makes the group tie out — auto-matched), and key-mismatched adjustment pairs (equal amounts posted under different recon keys on each side, so only a human can match them). All counts are known by construction, so results are verifiable after any sequence of appends.
* `src/Reconciliation Demo - Reconciliation` — match engine (shared SQL in `app/recon_query.sql`), **incremental**: it auto-matches only what it can prove and only what is still open — every `recon_key` group whose still-unmatched lines are present on both sides with **exactly equal rounded totals** — INSERTing into `recon_matches`, which links the two tables' line primary keys: one row per line, all lines of a match sharing a `match_id`, with `match_type` `automatic` or `manual`. Existing matches — automatic and manual alike — are retained untouched (original `matched_at` timestamps preserved), so reruns only match newly appended data and are naturally idempotent. Everything else (mismatched amounts, one-sided entries, duplicated settlements, key-mismatched pairs) stays open for a human. The shared file holds the **INSERT only** — this notebook alone creates `recon_matches` and the live `recon_summary` view and restores the app principal's object-level grants (a Reset drops both objects and their grants), so the app never needs schema CREATE privileges. Objects:
  * `workspace.recon_demo.recon_matches` — one row per matched line (match_id, recon_key, match_type, side, line_ref, amount, matched_by, matched_at)
  * `workspace.recon_demo.recon_summary` — a **live view** (automatic/manual match counts, open-line counts); KPIs are correct at all times, including right after a manual match, before the next engine run
* `app/` — Streamlit Databricks App with KPI tiles, a workbench of open (unmatched) lines, a **manual-match** view with two side-by-side tables — open GL lines on the left, open external lines on the right — where a human selects rows on each side to pair them (the app enforces that the two selections tie out to the cent; corrections and adjustments are made in the source systems, never in the app), a matches browser, a many-to-one view, and a Run-reconciliation button that re-executes the reconciliation SQL (shared verbatim in `app/recon_query.sql` — the INSERT only; the app never runs DDL, so its service principal needs only SELECT/MODIFY on existing objects, no CREATE privileges) via the Databricks SDK — incrementally matching only unreconciled lines while retaining all existing matches.

## Running the demo

1. Run `src/Reconciliation Demo - Data Generation` — **Reset** (drops all demo data and rebuilds the backlog) or **Append** (adds one new batch; repeatable).
2. Run `src/Reconciliation Demo - Reconciliation` — creates the match table and live summary view, restores the app's object-level grants, and runs the incremental engine (the app re-runs the same INSERT on demand).
3. Open the deployed app URL for the interactive view. Repeat 1 (Append only) and 2 (or the app's Run button) to see new batches reconciled incrementally while existing matches are retained.

## Repo layout

```text
src/    # Data-generation and reconciliation notebooks
app/    # Streamlit Databricks App (app.py, app.yaml, requirements.txt, recon_query.sql)
```