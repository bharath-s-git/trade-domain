"""Single-page Streamlit dashboard over the trade platform's MART/AUDIT
layer. Run locally with `streamlit run app.py` -- not Streamlit-in-Snowflake
-- against a live Snowflake account.

Connects as REPORTER via snowflake.connector directly, the same env-var
pattern (SNOWFLAKE_ORGANIZATION_NAME/ACCOUNT_NAME/USER/PASSWORD or
SNOWFLAKE_PRIVATE_KEY) every other script in this repo uses, rather than
Streamlit's own st.connection/secrets.toml mechanism -- keeping one auth
story across the whole repo instead of splitting it in two (same reasoning
as trade_pipeline_dag.py's own connection helper).

REPORTER sees notional/counterparty masked on both CORE.TRADES_CURRENT and
AUDIT.REJECTED_TRADES (snowflake_setup/masking_policies.sql v3/v4) -- this
app never queries those two row-level columns directly; it only reads
trade_status_summary's pre-aggregated total_notional (computed before
masking applies, so the rollup stays meaningful) and rejected_trades'
non-confidential columns (trade_id, rejection_code, rejected_at, ...).
"""

from __future__ import annotations

import os

import pandas as pd
import snowflake.connector
import streamlit as st

DATABASE = "TRADE_PLATFORM"
CACHE_TTL_SECONDS = 30  # short on purpose -- acceptance criteria compares this app's counts against a direct SELECT "at the same instant"


@st.cache_resource
def get_connection():
    org = os.environ["SNOWFLAKE_ORGANIZATION_NAME"]
    account_name = os.environ["SNOWFLAKE_ACCOUNT_NAME"]
    user = os.environ["SNOWFLAKE_USER"]

    kwargs = dict(
        account=f"{org}-{account_name}",
        user=user,
        role="REPORTER",
        warehouse=os.environ.get("SNOWFLAKE_REPORTER_WAREHOUSE", "WH_REPORT"),
        database=DATABASE,
    )

    private_key_pem = os.environ.get("SNOWFLAKE_PRIVATE_KEY")
    if private_key_pem:
        from cryptography.hazmat.primitives import serialization

        key = serialization.load_pem_private_key(private_key_pem.encode(), password=None)
        kwargs["private_key"] = key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
    else:
        kwargs["password"] = os.environ["SNOWFLAKE_PASSWORD"]

    return snowflake.connector.connect(**kwargs)


@st.cache_data(ttl=CACHE_TTL_SECONDS)
def run_query(sql: str) -> pd.DataFrame:
    con = get_connection()
    cur = con.cursor()
    try:
        cur.execute(sql)
        columns = [c[0].lower() for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=columns)
    finally:
        cur.close()


st.set_page_config(page_title="Trade Platform Dashboard", layout="wide")
st.title("Trade Platform Dashboard")

if st.button("Refresh now"):
    run_query.clear()

status_summary = run_query("SELECT * FROM MART.TRADE_STATUS_SUMMARY")
rejected = run_query(
    "SELECT trade_id, rejection_code, rejected_at FROM AUDIT.REJECTED_TRADES"
)
last_run = run_query(
    "SELECT MAX(logged_at) AS last_refreshed_at FROM CONTROL.PIPELINE_RUN_LOG"
)

last_refreshed_at = last_run["last_refreshed_at"].iloc[0] if not last_run.empty else None
st.caption(
    f"Last pipeline run logged at: {last_refreshed_at}"
    if last_refreshed_at is not None
    else "Last pipeline run logged at: no runs recorded yet"
)

# ---- Status counts (valid / expired / rejected) ----
active_count = int(status_summary.loc[status_summary["status"] == "ACTIVE", "trade_count"].sum())
expired_count = int(status_summary.loc[status_summary["status"] == "EXPIRED", "trade_count"].sum())
rejected_count = len(rejected)  # rejection events, not deduplicated by trade_id -- see docs/adr's audit.yml note

col1, col2, col3 = st.columns(3)
col1.metric("Active (valid)", active_count)
col2.metric("Expired", expired_count)
col3.metric("Rejected (events)", rejected_count)

# ---- Notional exposure by instrument type ----
st.subheader("Notional Exposure by Instrument Type")
if not status_summary.empty:
    exposure = (
        status_summary.groupby("instrument_type", as_index=True)["total_notional"]
        .sum()
        .sort_values(ascending=False)
    )
    st.bar_chart(exposure)
else:
    st.info("No data in MART.TRADE_STATUS_SUMMARY yet.")

# ---- Rejection reasons ----
st.subheader("Rejection Reasons")
if not rejected.empty:
    reasons = rejected["rejection_code"].value_counts()
    st.bar_chart(reasons)
else:
    st.info("No rejected trades recorded yet.")

with st.expander("Raw trade_status_summary"):
    st.dataframe(status_summary)

with st.expander("Raw rejected_trades (non-confidential columns only)"):
    st.dataframe(rejected)
