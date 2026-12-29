import pandas as pd
import streamlit as st

st.title("Live Sales")

@st.fragment(run_every=10)
def show():
    try:
        df = pd.read_parquet("data/clean")
    except Exception:
        st.info("Waiting for data...")
        return
    if df.empty:
        st.info("Waiting for data...")
        return
    df["sales"] = df["price"] * df["quantity"]
    left, right = st.columns(2)
    left.metric("Orders", len(df))
    right.metric("Total sales", f"{df['sales'].sum():,.0f}")
    st.bar_chart(df.groupby("product")["sales"].sum())

show()
