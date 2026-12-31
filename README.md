# Reconciliation Demo (dbx_recon_demo)

A self-contained Databricks reconciliation demo: a seeded synthetic **general ledger (GL)** is reconciled against an **external system feed** (e.g. a payment processor), with known-by-construction discrepancies and many-to-one groups in both directions. Results persist to Unity Catalog, and a Streamlit Databricks App (deployed Git-backed from this repo) provides an interactive demo.

## How it works

* `src/Reconciliation Demo - Data Generation` — creates schema `workspace.recon_demo` and writes two source tables:
  * `gl_ledger` — GL line items
  * `external_system` — external settlement lines
  * Reconciliation unit is the `recon_key` group; `line_ref` is each line's primary key. The source tables carry no flags — in a real reconciliation you cannot know in advance which lines will need a human.
  * Injected, parameterized scenarios: amount mismatches, one-sided entries, duplicated settlements (processor settles twice), many-to-one groups (one GL line settled by 2–4 external installments; and 2–3 GL lines splitting one external charge), journal-corrected groups (GL posted wrong, then a negative correction line makes the group tie out — auto-matched), and key-mismatched adjustment pairs (equal amounts posted under different recon keys on each side, so only a human can match them). All counts are known by construction, so results are verifiable.
* `src/Reconciliation Demo - Reconciliation` — match engine (shared SQL in `app/recon_query.sql`): it auto-matches only what it can prove — every `recon_key` group present on both sides whose GL and external totals are **exactly equal** — into `recon_matches`, which links the two tables' line primary keys: one row per line, all lines of a match sharing a `match_id`, with `match_type` `automatic` or `manual`. Everything else (mismatched amounts, one-sided entries, duplicated settlements, key-mismatched pairs) stays open. Manual matches are created in the app and always preserved by the engine. Writes:
  * `workspace.recon_demo.recon_matches` — one row per matched line (match_id, recon_key, match_type, side, line_ref, amount, matched_by, matched_at)
  * `workspace.recon_demo.recon_summary` — automatic/manual match counts and open-line counts with a run timestamp
* `app/` — Streamlit Databricks App with KPI tiles, a workbench of open (unmatched) lines, a **manual-match** view with two side-by-side tables — open GL lines on the left, open external lines on the right — where a human selects rows on each side to pair them (the app enforces that the two selections tie out to the cent; corrections and adjustments are made in the source systems, never in the app), a matches browser, a many-to-one view, and a Run-reconciliation button that re-executes the reconciliation SQL (shared verbatim in `app/recon_query.sql`) via the Databricks SDK, recomputing automatic matches while preserving manual ones.

## Running the demo

1. Run `src/Reconciliation Demo - Data Generation` (fully rerunnable; regenerates both source tables).
2. Run `src/Reconciliation Demo - Reconciliation` (writes the results tables; the app re-runs this same SQL on demand).
3. Open the deployed app URL for the interactive view.

## Repo layout

```text
src/    # Data-generation and reconciliation notebooks
app/    # Streamlit Databricks App (app.py, app.yaml, requirements.txt, recon_query.sql)
```