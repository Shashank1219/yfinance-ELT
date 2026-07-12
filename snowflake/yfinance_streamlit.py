from snowflake.snowpark.context import get_active_session
import streamlit as st
import plotly.express as px
import pandas as pd

st.set_page_config(page_title="yfinance ELT Dashboard", layout="wide")
session = get_active_session()

@st.cache_data(ttl=600)
def load_data():
    return session.sql("""
        SELECT ticker, company_name, trade_date, open, high, low, close,
               volume, daily_return, trading_volume_usd,
               moving_avg_20d, moving_avg_50d, volatility_20d
        FROM FINANCE_DW.MARTS.fct_daily_stock_performance
        ORDER BY trade_date
    """).to_pandas()

df = load_data()

st.title("yfinance ELT Dashboard")

tickers = sorted(df["TICKER"].unique())
selected = st.multiselect("Select tickers", tickers, default=tickers)
filtered = df[df["TICKER"].isin(selected)]

tab1, tab2, tab3, tab4 = st.tabs(
    ["Price Trends", "Rolling Volatility", "Top Movers", "Return Correlation"]
)

with tab1:
    st.subheader("Closing Price with Moving Averages")
    fig = px.line(
        filtered, x="TRADE_DATE", y="CLOSE", color="TICKER",
        labels={"TRADE_DATE": "Date", "CLOSE": "Close Price"}
    )
    st.plotly_chart(fig, use_container_width=True)

with tab2:
    st.subheader("20-Day Rolling Volatility")
    fig = px.line(
        filtered, x="TRADE_DATE", y="VOLATILITY_20D", color="TICKER",
        labels={"TRADE_DATE": "Date", "VOLATILITY_20D": "Volatility (20d stddev of return)"}
    )
    st.plotly_chart(fig, use_container_width=True)

with tab3:
    st.subheader("Top Movers — Most Recent Trading Day")
    latest_date = filtered["TRADE_DATE"].max()
    latest = filtered[filtered["TRADE_DATE"] == latest_date].sort_values(
        "DAILY_RETURN", ascending=False
    )
    fig = px.bar(
        latest, x="TICKER", y="DAILY_RETURN", color="DAILY_RETURN",
        color_continuous_scale="RdYlGn",
        labels={"DAILY_RETURN": "Daily Return"},
        title=f"Daily Return — {latest_date}"
    )
    st.plotly_chart(fig, use_container_width=True)
    st.dataframe(latest[["TICKER", "COMPANY_NAME", "CLOSE", "DAILY_RETURN"]])

with tab4:
    st.subheader("Return Correlation Across Tickers")
    pivot = filtered.pivot(index="TRADE_DATE", columns="TICKER", values="DAILY_RETURN")
    corr = pivot.corr()
    fig = px.imshow(
        corr, text_auto=".2f", color_continuous_scale="RdBu_r", zmin=-1, zmax=1,
        title="Daily Return Correlation Matrix"
    )
    st.plotly_chart(fig, use_container_width=True)