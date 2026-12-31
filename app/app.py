"""Streamlit app for the GL vs external-system reconciliation demo.

Match-based reconciliation over workspace.recon_demo:
  - KPI overview from recon_summary (automatic/manual matches, open lines)
  - Workbench: every open (unmatched) line on either side, with filters
  - Manual match: two side-by-side tables of open GL and external lines; the
    app enforces that the two selections tie out exactly before a match can
    be created
  - Matches browser and many-to-one view
  - Run-reconciliation button that re-executes app/recon_query.sql verbatim
    (the same SQL the reconciliation notebook runs) via the Databricks SDK.
    Incremental: matches only unreconciled (open) lines; existing automatic
    and manual matches are retained. The file holds the INSERT only — no DDL,
    so the app never creates or replaces tables or views and needs no schema
    CREATE privileges. recon_summary is a live view, so the KPIs are correct
    at all times.
"""

import time
from pathlib import Path

import pandas as pd
import streamlit as st
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementParameterListItem

SCHEMA = "workspace.recon_demo"
WAREHOUSE_ID = "04f0c8748565a668"  # Serverless Starter Warehouse (Pro SQL)
RECON_SQL_PATH = Path(__file__).parent / "recon_query.sql"
NUMERIC_TYPES = {
    "DOUBLE", "FLOAT", "LONG", "INT", "SHORT", "BIGINT", "SMALLINT", "TINYINT", "DECIMAL", "NUMERIC",
}

st.set_page_config(page_title="GL vs External System Reconciliation", page_icon="🧾", layout="wide")


@st.cache_resource
def get_client() -> WorkspaceClient:
    # In Databricks Apps the SDK picks up the app's OAuth credentials automatically.
    return WorkspaceClient()


def _state_of(resp) -> str:
    """The SDK returns an enum for status.state; normalize it to a plain string."""
    state = resp.status.state
    return state.value if hasattr(state, "value") else str(state)


def _base_type(t) -> str:
    """The SDK also returns an enum for column type_name; normalize it to an
    upper-case base type (e.g. DECIMAL(20,2) -> DECIMAL)."""
    s = t.value if hasattr(t, "value") else str(t)
    return s.split("(")[0].strip().upper()


def execute(sql: str, row_limit: int | None = None, parameters: list | None = None) -> pd.DataFrame:
    """Run one SQL statement on the warehouse and return its result as a DataFrame.

    Dynamic values must be passed via `parameters` (named, typed) so they are
    never interpolated into the SQL text itself.
    """
    kwargs = {"statement": sql, "warehouse_id": WAREHOUSE_ID, "wait_timeout": "50s"}
    if row_limit is not None:
        kwargs["row_limit"] = row_limit
        kwargs["byte_limit"] = 25 * 1024 * 1024  # API maximum is 26,214,400 bytes
    if parameters:
        kwargs["parameters"] = [
            p if isinstance(p, StatementParameterListItem) else StatementParameterListItem(**p)
            for p in parameters
        ]
    resp = get_client().statement_execution.execute_statement(**kwargs)
    # The API waits at most 50s; if the warehouse is still starting or the
    # query runs longer, poll until it finishes (bounded at 5 minutes).
    deadline = time.time() + 300
    while _state_of(resp) in ("PENDING", "RUNNING") and time.time() < deadline:
        time.sleep(3)
        resp = get_client().statement_execution.get_statement(resp.statement_id)
    if _state_of(resp) != "SUCCEEDED":
        error = getattr(resp.status, "error", None)
        detail = error.message if error else "unknown error"
        raise RuntimeError(f"Statement failed ({_state_of(resp)}): {detail}")
    if resp.result is None or not resp.result.data_array:
        # Zero rows: keep the column schema so empty DataFrames still carry
        # their columns. A bare pd.DataFrame() has none, which crashes any
        # later matches["match_type"]-style access with a confusing KeyError
        # (e.g. right after a rebuild, before the first reconciliation run).
        columns = []
        if resp.manifest is not None and resp.manifest.schema is not None:
            columns = [c.name for c in resp.manifest.schema.columns]
        return pd.DataFrame(columns=columns)
    columns = [c.name for c in resp.manifest.schema.columns]
    types = {c.name: c.type_name for c in resp.manifest.schema.columns}
    df = pd.DataFrame([tuple(row) for row in resp.result.data_array], columns=columns)
    for name, col_type in types.items():
        if _base_type(col_type) in NUMERIC_TYPES:
            df[name] = pd.to_numeric(df[name])
    return df


def load_recon_statements() -> list[str]:
    """Same statement-splitting logic as the reconciliation notebook."""
    text = RECON_SQL_PATH.read_text()
    lines = [ln for ln in text.splitlines() if not ln.strip().startswith("--")]
    return [s.strip() for s in "\n".join(lines).split(";") if s.strip()]


@st.cache_data(ttl=60)
def get_summary() -> pd.DataFrame:
    sql = (
        "SELECT bucket, item_count, amount_total, run_ts "
        "FROM " + SCHEMA + ".recon_summary"
    )
    return execute(sql, row_limit=1000)


@st.cache_data(ttl=60)
def get_open_items() -> pd.DataFrame:
    sql = (
        "SELECT side, line_ref, recon_key, amount, description FROM ("
        "  SELECT 'gl' AS side, line_ref, recon_key, amount, description"
        "  FROM " + SCHEMA + ".gl_ledger"
        "  WHERE NOT EXISTS (SELECT 1 FROM " + SCHEMA + ".recon_matches m"
        "                    WHERE m.side = 'gl' AND m.line_ref = gl_ledger.line_ref)"
        "  UNION ALL"
        "  SELECT 'external', line_ref, recon_key, amount, description"
        "  FROM " + SCHEMA + ".external_system"
        "  WHERE NOT EXISTS (SELECT 1 FROM " + SCHEMA + ".recon_matches m"
        "                    WHERE m.side = 'external' AND m.line_ref = external_system.line_ref)"
        ") ORDER BY recon_key, side, line_ref"
    )
    return execute(sql, row_limit=100000)


@st.cache_data(ttl=60)
def get_matches() -> pd.DataFrame:
    sql = (
        "SELECT match_id, MAX(match_type) AS match_type, MAX(recon_key) AS recon_key, "
        "       COUNT(CASE WHEN side = 'gl' THEN 1 END) AS gl_lines, "
        "       COUNT(CASE WHEN side = 'external' THEN 1 END) AS external_lines, "
        "       ROUND(SUM(CASE WHEN side = 'gl' THEN amount END), 2) AS gl_amount, "
        "       ROUND(SUM(CASE WHEN side = 'external' THEN amount END), 2) AS ext_amount, "
        "       MAX(matched_by) AS matched_by "
        "FROM " + SCHEMA + ".recon_matches GROUP BY match_id ORDER BY match_id"
    )
    return execute(sql, row_limit=100000)


@st.cache_resource
def get_current_user() -> str:
    """Who creates manual matches (the app principal when no user context is available)."""
    try:
        return get_client().current_user.me().user_name or "unknown"
    except Exception:  # noqa: BLE001 - identity is informational only
        return "unknown"


@st.cache_data(ttl=60)
def get_many_to_one() -> pd.DataFrame:
    matches = get_matches()
    df = matches[
        (matches["match_type"] == "automatic") & (matches["gl_lines"] != matches["external_lines"])
    ].copy()
    if not df.empty:
        df["direction"] = df.apply(
            lambda r: "1 GL line ↔ N external installments"
            if r["gl_lines"] == 1
            else "N GL lines (split charge) ↔ 1 external line",
            axis=1,
        )
    return df


st.title("🧾 GL vs External System Reconciliation")
st.caption(
    "Synthetic demo in `workspace.recon_demo`: a general ledger matched against an "
    "external payment-processor feed. The engine auto-matches only what it can prove; "
    "everything else stays open until a human matches it in the app. Data arrives in "
    "numbered batches from the *Reconciliation Demo - Data Generation* notebook "
    "(Reset or Append) — this app only reconciles; it never creates or drops data."
)

with st.sidebar:
    st.header("Controls")
    if st.button("▶ Run reconciliation", type="primary", help="Re-runs app/recon_query.sql incrementally: matches only unreconciled (open) lines; existing automatic and manual matches are retained"):
        with st.spinner("Running reconciliation..."):
            try:
                for statement in load_recon_statements():
                    execute(statement)
                st.cache_data.clear()
                st.success("Reconciliation run complete — open lines matched, existing matches retained")
                st.rerun()
            except Exception as exc:  # noqa: BLE001 - surfaced to the user in the UI
                st.error(f"Reconciliation failed: {exc}")
    st.divider()
    st.markdown(
        "**Repo:** `dbx_recon_demo`  \n"
        "**Tables:** `gl_ledger`, `external_system`, `batch_expectations`, `recon_matches` + `recon_summary` (live view)"
    )

try:
    summary = get_summary()
    if summary.empty:
        st.warning("No reconciliation results found. Run the two notebooks in src/ first.")
        st.stop()
except Exception as exc:  # noqa: BLE001
    st.warning(
        "Could not read the reconciliation tables. Run *Reconciliation Demo - Data "
        "Generation* and *Reconciliation Demo - Reconciliation* in src/ first."
    )
    st.exception(exc)
    st.stop()

# --- KPI overview -----------------------------------------------------------
by_bucket = summary.set_index("bucket")


def _bucket_count(bucket: str) -> int:
    return int(by_bucket.loc[bucket, "item_count"]) if bucket in by_bucket.index else 0


auto_matches = _bucket_count("automatic_matches")
manual_matches = _bucket_count("manual_matches")
open_gl_lines = _bucket_count("open_gl_lines")
open_external_lines = _bucket_count("open_external_lines")

c1, c2, c3, c4 = st.columns(4)
c1.metric("Automatic matches", f"{auto_matches:,}")
c2.metric("Manual matches", f"{manual_matches:,}")
c3.metric("Open GL lines", f"{open_gl_lines:,}")
c4.metric("Open external lines", f"{open_external_lines:,}")

open_items = get_open_items()
matches = get_matches()
m2o = get_many_to_one()

tab_workbench, tab_manual, tab_matches, tab_m2o, tab_summary = st.tabs(
    ["🧰 Workbench", "🤝 Manual match", "✅ Matches", "🔀 Many-to-one view", "📊 Summary"]
)

with tab_workbench:
    st.markdown(
        "Open items — source lines with no match yet. Corrections and adjustments are made "
        "in the source systems (the GL or the external feed), never here; once the underlying "
        "data is right, the lines can be paired in **Manual match**."
    )
    f1, f2, f3 = st.columns(3)
    with f1:
        side_options = sorted(open_items["side"].unique().tolist())
        selected_sides = st.multiselect("Side", side_options, default=side_options, key="wb_side")
    with f2:
        key_contains = st.text_input("recon_key contains", "", key="wb_key")
    with f3:
        min_amount = st.number_input("Min |amount| ($)", 0.0, step=10.0, value=0.0, key="wb_amt")

    filtered = open_items[open_items["side"].isin(selected_sides)]
    if key_contains:
        filtered = filtered[filtered["recon_key"].str.contains(key_contains, case=False)]
    filtered = filtered[filtered["amount"].abs() >= min_amount]

    st.markdown(f"**{len(filtered):,} open lines**")
    st.dataframe(
        filtered.sort_values(["recon_key", "side"]),
        use_container_width=True,
        column_config={"amount": st.column_config.NumberColumn(format="%,.2f")},
    )

with tab_manual:
    st.markdown(
        "Select rows in the two tables below — GL lines on the left, external lines on the "
        "right — to pair them into one manual match. **The app enforces amounts**: a match "
        "can only be created when the two selections tie out to the cent. If they do not, "
        "the GL (or the feed) must be corrected first — corrections are not made in this app."
    )
    gl_open = open_items[open_items["side"] == "gl"].reset_index(drop=True)
    ext_open = open_items[open_items["side"] == "external"].reset_index(drop=True)
    if gl_open.empty or ext_open.empty:
        st.info("Nothing to match: open lines must exist on both sides.")
    else:
        # Two side-by-side selectable tables: pick rows on each side to pair them
        table_cfg = {"amount": st.column_config.NumberColumn(format="%,.2f")}
        col_gl, col_ext = st.columns(2)
        with col_gl:
            st.markdown(f"**GL ledger — {len(gl_open):,} open lines**")
            gl_event = st.dataframe(
                gl_open.drop(columns=["side"]),
                on_select="rerun",
                selection_mode="multi-row",
                hide_index=True,
                use_container_width=True,
                column_config=table_cfg,
            )
        with col_ext:
            st.markdown(f"**External system — {len(ext_open):,} open lines**")
            ext_event = st.dataframe(
                ext_open.drop(columns=["side"]),
                on_select="rerun",
                selection_mode="multi-row",
                hide_index=True,
                use_container_width=True,
                column_config=table_cfg,
            )
        gl_rows = gl_event.selection.rows
        ext_rows = ext_event.selection.rows
        gl_sel_df = gl_open.iloc[gl_rows]
        ext_sel_df = ext_open.iloc[ext_rows]
        gl_sum = round(float(gl_sel_df["amount"].sum()), 2)
        ext_sum = round(float(ext_sel_df["amount"].sum()), 2)

        c1, c2, c3 = st.columns(3)
        c1.metric("GL total", f"{gl_sum:,.2f}")
        c2.metric("External total", f"{ext_sum:,.2f}")
        c3.metric("Difference", f"{gl_sum - ext_sum:,.2f}")

        amounts_tie = bool(gl_rows) and bool(ext_rows) and gl_sum == ext_sum
        if (gl_rows or ext_rows) and not amounts_tie:
            st.error(
                "Amounts do not tie out — a manual match requires equal totals. "
                "Correct the source data first, then match here."
            )
        if st.button("🤝 Create manual match", type="primary", disabled=not amounts_tie):
            match_id = f"M-{time.strftime('%Y%m%d%H%M%S')}"
            recon_key = gl_sel_df["recon_key"].iloc[0]
            matched_by = get_current_user()
            selected = [("gl", (r.line_ref, r.recon_key, r.amount)) for r in gl_sel_df.itertuples()]
            selected += [("external", (r.line_ref, r.recon_key, r.amount)) for r in ext_sel_df.itertuples()]
            # Typed, named parameters — runtime values are never interpolated into SQL
            parameters = [
                {"name": "match_id", "value": match_id, "type": "STRING"},
                {"name": "recon_key", "value": recon_key, "type": "STRING"},
                {"name": "matched_by", "value": matched_by, "type": "STRING"},
            ]
            rows_sql = []
            for i, (side, (line_ref, _key, amount)) in enumerate(selected):
                parameters.append({"name": f"line_ref_{i}", "value": line_ref, "type": "STRING"})
                parameters.append({"name": f"amount_{i}", "value": str(amount), "type": "DOUBLE"})
                rows_sql.append(
                    f"(:match_id, :recon_key, 'manual', '{side}', :line_ref_{i}, :amount_{i}, "
                    ":matched_by, current_timestamp())"
                )
            insert = "INSERT INTO " + SCHEMA + ".recon_matches VALUES " + ", ".join(rows_sql)
            try:
                with st.spinner("Creating manual match..."):
                    execute(insert, parameters=parameters)
                st.cache_data.clear()
                st.success(f"Created manual match {match_id}")
                st.rerun()
            except Exception as exc:  # noqa: BLE001 - surfaced to the user in the UI
                st.error(f"Creating the match failed: {exc}")

with tab_matches:
    if matches.empty:
        st.info(
            "No matches yet — run the reconciliation first (sidebar ▶ Run "
            "reconciliation, or the Reconciliation notebook in src/)."
        )
    type_options = sorted(matches["match_type"].unique().tolist())
    selected_types = st.multiselect("Match type", type_options, default=type_options, key="mt_type")
    filtered_matches = matches[matches["match_type"].isin(selected_types)]
    st.markdown(f"**{len(filtered_matches):,} matches**")
    st.dataframe(
        filtered_matches,
        use_container_width=True,
        column_config={
            "gl_amount": st.column_config.NumberColumn(format="%,.2f"),
            "ext_amount": st.column_config.NumberColumn(format="%,.2f"),
        },
    )

with tab_m2o:
    st.markdown(
        "Automatic matches where the line counts differ per side — a single GL line settled "
        "by several external installments, or one external charge split across several GL "
        "accounts. Match totals are compared, so these tie out exactly."
    )
    if m2o.empty:
        if matches.empty:
            st.info(
                "No many-to-one matches yet — no matches exist at all. Run the "
                "reconciliation first (sidebar ▶ Run reconciliation, or the "
                "Reconciliation notebook in src/)."
            )
        else:
            st.info("No many-to-one matches among the current matches.")
    st.markdown(f"**{len(m2o):,} many-to-one matches**")
    st.dataframe(
        m2o,
        use_container_width=True,
        column_config={
            "gl_amount": st.column_config.NumberColumn(format="%,.2f"),
            "ext_amount": st.column_config.NumberColumn(format="%,.2f"),
        },
    )

with tab_summary:
    st.dataframe(summary, use_container_width=True)
    if not summary.empty and "run_ts" in summary.columns:
        st.caption(f"Live view — computed at query time: {summary['run_ts'].iloc[0]}")