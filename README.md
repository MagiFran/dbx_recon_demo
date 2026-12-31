# Reconciliation Demo (dbx_recon_demo)

A self-contained Databricks reconciliation demo: a seeded synthetic **general ledger (GL)** is reconciled against an **external system feed** (e.g. a payment processor), with known-by-construction discrepancies and many-to-one groups in both directions. Results persist to Unity Catalog, and a Streamlit Databricks App (deployed Git-backed from this repo) provides an interactive demo.

## How it works

* `src/Reconciliation Demo - Data Generation` — creates schema `workspace.recon_demo` and writes two source tables:
  * `gl_ledger` — GL line items
  * `external_system` — external settlement lines
  * Reconciliation unit is the `recon_key` group (shared by both sides); `line_ref` identifies individual lines, and a repeated `line_ref` on the external side marks a **true duplicate**.
  * Injected, parameterized discrepancies: amount mismatches, one-sided entries, duplicates, plus many-to-one groups (one GL line settled by 2–4 external installments; and 2–3 GL lines splitting one external charge), and manual-review entries whose `recon_key` does not follow the standard pattern (journal corrections clearing a prior group, free-form manual adjustments). All counts are known by construction, so results are verifiable.
* `src/Reconciliation Demo - Reconciliation` — group-grain reconciliation (aggregate each side by `recon_key`, FULL OUTER JOIN) classifying every group as `matched`, `amount_mismatch`, `missing_in_external`, `missing_in_gl`, `duplicate_in_external`, or `manual_review` (a non-standard `recon_key` that the automated rules cannot match — e.g. a journal correction — and a human must reconcile), and writing:
  * `workspace.recon_demo.recon_exceptions` — one row per group with per-side line counts and amount delta
  * `workspace.recon_demo.recon_summary` — per-class counts and totals with a run timestamp
* `app/` — Streamlit Databricks App with KPI tiles, an exception browser, a many-to-one view, and a Run-reconciliation button that re-executes the reconciliation SQL (shared verbatim in `app/recon_query.sql`) via the Databricks SDK.

## Running the demo

1. Run `src/Reconciliation Demo - Data Generation` (fully rerunnable; regenerates both source tables).
2. Run `src/Reconciliation Demo - Reconciliation` (writes the results tables; the app re-runs this same SQL on demand).
3. Open the deployed app URL for the interactive view.

## Repo layout

```text
src/    # Data-generation and reconciliation notebooks
app/    # Streamlit Databricks App (app.py, app.yaml, requirements.txt, recon_query.sql)
```