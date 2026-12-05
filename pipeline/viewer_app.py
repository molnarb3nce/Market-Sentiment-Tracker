"""Read-only local viewer for the warehouse database.

Start from the repo root:  streamlit run pipeline/viewer_app.py
It only reads: every query runs in a read-only transaction. Loaders are run
from the terminal (see pipeline/README.md); NiFi takes that over in Phase 4.
"""

from __future__ import annotations

import pandas as pd
import psycopg
import streamlit as st

from mst_pipeline.env import database_conninfo, load_env_file

st.set_page_config(page_title="Market Sentiment Tracker - data viewer", layout="wide")

TABLES = [
    "raw.yfinance_price_bar", "raw.alpaca_news_article", "raw.hf_multisource_row",
    "stage.stock_price_daily", "stage.news_article", "stage.article_company", "stage.article_sentiment",
    "dwh.fact_stock_price", "dwh.fact_news_sentiment", "dwh.fact_daily_sentiment",
    "etl.run", "etl.rejected_record",
]


@st.cache_resource
def conninfo() -> str:
    load_env_file()
    return database_conninfo()


_connection: psycopg.Connection | None = None


def query(sql: str, params: tuple = ()) -> pd.DataFrame:
    """Run a read-only query on this page render's single connection."""
    global _connection
    if _connection is None:
        _connection = psycopg.connect(conninfo(), autocommit=True)
        _connection.read_only = True
    cur = _connection.execute(sql, params)
    columns = [c.name for c in cur.description]
    return pd.DataFrame(cur.fetchall(), columns=columns)


def tickers() -> list[str]:
    return query("SELECT ticker FROM dwh.dim_stock ORDER BY ticker")["ticker"].tolist()


def overview() -> None:
    counts = pd.concat([query(f"SELECT '{t}' AS table_name, count(*) AS rows FROM {t}") for t in TABLES])
    st.subheader("Rows per table")
    st.dataframe(counts, hide_index=True)

    st.subheader("Latest runs")
    runs = query("""SELECT run_id, pipeline, step, source_code, status, started_at, finished_at,
                           records_read, records_written, records_rejected, error_message
                      FROM etl.run ORDER BY run_id DESC LIMIT 50""")
    st.dataframe(runs, hide_index=True)

    st.subheader("Quarantined records")
    rejected = query("""SELECT r.run_id, r.target_table, r.source_code, r.reason_code, r.reason_detail,
                               r.source_ref, r.rejected_at
                          FROM etl.rejected_record r ORDER BY r.rejected_id DESC LIMIT 200""")
    if rejected.empty:
        st.caption("None.")
    else:
        st.dataframe(rejected, hide_index=True)


def prices() -> None:
    ticker = st.selectbox("Stock", tickers(), key="price_ticker")
    data = query("""SELECT trade_date, open_price, high_price, low_price, close_price, adj_close_price,
                           volume, dividend, split_ratio
                      FROM stage.stock_price_daily WHERE ticker = %s ORDER BY trade_date""", (ticker,))
    if data.empty:
        st.info("No prices loaded for this stock yet. Run: python -m mst_pipeline.prices")
        return
    for col in data.columns[1:]:
        data[col] = pd.to_numeric(data[col])
    st.caption(f"{len(data)} trading days, {data.trade_date.min()} to {data.trade_date.max()}. "
               "Close is split-adjusted by Yahoo; Adj Close also includes dividends.")
    st.line_chart(data.set_index("trade_date")[["close_price", "adj_close_price"]])
    st.dataframe(data.sort_values("trade_date", ascending=False), hide_index=True)


def news() -> None:
    left, mid, right = st.columns(3)
    ticker = left.selectbox("Stock", tickers(), key="news_ticker")
    relevant_only = mid.checkbox("Relevant only (rule v1)", value=True)
    include_duplicates = right.checkbox("Include duplicates", value=False)
    data = query("""SELECT n.session_date, n.session_bucket, n.source_code, n.publisher, n.title,
                           c.is_provider_tagged AS tagged, c.name_in_title, c.name_in_lead, c.is_relevant,
                           n.source_time, n.published_date, n.duplicate_of_article_id IS NOT NULL AS duplicate,
                           n.url
                      FROM stage.article_company c
                      JOIN stage.news_article n USING (article_id)
                     WHERE c.ticker = %s
                       AND (c.is_relevant OR NOT %s)
                       AND (n.duplicate_of_article_id IS NULL OR %s)
                     ORDER BY n.published_date DESC, n.source_time DESC NULLS LAST
                     LIMIT 2000""", (ticker, relevant_only, include_duplicates))
    if data.empty:
        st.info("No articles for this selection. Run: python -m mst_pipeline.alpaca")
        return
    per_day = data.dropna(subset=["session_date"]).groupby("session_date").size().rename("articles")
    st.caption(f"{len(data)} articles shown (max 2000). Chart: articles per assigned trading session.")
    if not per_day.empty:
        st.bar_chart(per_day)
    st.dataframe(data, hide_index=True, column_config={"url": st.column_config.LinkColumn("url")})


st.title("Market Sentiment Tracker - data viewer")
try:
    target = conninfo()
except RuntimeError as exc:
    st.error(str(exc))
    st.stop()

try:
    tab_overview, tab_prices, tab_news = st.tabs(["Runs and counts", "Prices", "News"])
    with tab_overview:
        overview()
    with tab_prices:
        prices()
    with tab_news:
        news()
except psycopg.OperationalError as exc:
    st.error(f"Cannot reach the database. Is `docker compose up -d` running? ({exc.__class__.__name__})")
finally:
    if _connection is not None:
        _connection.close()
