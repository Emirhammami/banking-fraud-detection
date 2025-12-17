# streamlit_dashboard/app.py

import streamlit as st
import pandas as pd
import time

from hbase_reader import (
    read_fraud_transactions,
    read_non_fraud_transactions,
    read_fraud_stats
)

st.set_page_config(
    page_title="Real-Time Fraud Detection",
    layout="wide"
)

st.title("💳 Real-Time Banking Fraud Detection Dashboard")

# ======================================================
# KPIs
# ======================================================
stats = read_fraud_stats()

col1, col2, col3, col4 = st.columns(4)

col1.metric("Total Transactions", stats["total_transactions"])
col2.metric("Fraud Transactions", stats["fraud_transactions"])
col3.metric("Non-Fraud Transactions", stats["non_fraud_transactions"])
col4.metric("Fraud Rate (%)", f"{stats['fraud_rate']:.2f}")

st.divider()

# ======================================================
# Tables
# ======================================================
st.subheader("🔴 Fraud Transactions")
fraud_df = read_fraud_transactions()

if not fraud_df.empty:
    st.dataframe(
        fraud_df.style.apply(
            lambda _: ["background-color: #ffcccc"] * len(fraud_df.columns),
            axis=1
        ),
        use_container_width=True
    )
else:
    st.info("No fraud transactions detected yet.")

st.subheader("🟢 Non-Fraud Transactions")
non_fraud_df = read_non_fraud_transactions()

if not non_fraud_df.empty:
    st.dataframe(non_fraud_df, use_container_width=True)
else:
    st.info("No non-fraud transactions yet.")

st.caption("Dashboard refreshes on reload (can be upgraded to auto-refresh).")
