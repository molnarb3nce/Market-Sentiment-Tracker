"""Read-only local viewer for the warehouse database.

Start from the repo root:  streamlit run pipeline/viewer_app.py
It only reads: every query runs in a read-only transaction. Loaders are run
from the terminal (see pipeline/README.md); NiFi takes that over in Phase 4.
"""

from __future__ import annotations

import pandas as pd
import psycopg
import streamlit as st

from mst_pipeline import decision, ml
from mst_pipeline.env import database_conninfo, load_env_file

st.set_page_config(page_title="Market Sentiment Tracker - data viewer", layout="wide")

TABLES = [
    "raw.yfinance_price_bar", "raw.alpaca_news_article", "raw.hf_multisource_row",
    "stage.stock_price_daily", "stage.news_article", "stage.article_company", "stage.article_sentiment",
    "dwh.fact_stock_price", "dwh.fact_news_sentiment", "dwh.fact_daily_sentiment",
    "dwh.dim_news", "dwh.fact_prediction", "etl.run", "etl.rejected_record", "etl.dq_check_result",
]


@st.cache_resource
def conninfo() -> str:
    load_env_file()
    return database_conninfo()


_connection: psycopg.Connection | None = None


def connection() -> psycopg.Connection:
    """This page render's single read-only connection."""
    global _connection
    if _connection is None:
        _connection = psycopg.connect(conninfo(), autocommit=True)
        _connection.read_only = True
    return _connection


def query(sql: str, params: tuple = ()) -> pd.DataFrame:
    """Run a read-only query on this page render's single connection."""
    cur = connection().execute(sql, params)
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


def decision_board() -> None:
    st.caption("For an analyst covering these ten stocks: which stocks need attention on a given session, "
               "and what the history says about acting on news. Sentiment is a FinBERT estimate on headlines; "
               "everything here is association, not causation.")
    left, right = st.columns(2)
    window = left.selectbox("News window", list(ml.WINDOWS), index=1, key="board_window",
                            format_func=lambda w: {"history_2021_2023": "History 2021-2023",
                                                   "live_alpaca": "Live (Alpaca, from 2026-04-29)",
                                                   "all_2021_today": "All 2021-today (news only in the two "
                                                                     "windows above)"}[w])
    try:
        model_key = ml.sentiment_model_key(connection(), "title")
    except SystemExit:
        st.info("No sentiment scores yet. Run: python -m mst_pipeline sentiment, then dwh.")
        return
    frame = ml.load_frame(connection(), model_key)
    first, last, *_ = ml.WINDOWS[window]
    in_window = frame[(frame["full_date"] >= first) & (frame["full_date"] <= last)]
    days = sorted(in_window.loc[in_window["news_count"] > 0, "full_date"].unique())
    if not days:
        st.info("No news in this window yet.")
        return
    as_of = right.selectbox("Session (as of its close)", days[::-1], index=0, key="board_day",
                            format_func=lambda d: pd.Timestamp(d).date().isoformat())

    st.subheader("1. Which stocks need attention?")
    table = decision.attention_table(frame, as_of)
    flagged = int(table["needs_attention"].sum()) if not table.empty else 0
    st.caption(f"{flagged} of {len(table)} stocks flagged. Normal = the stock's own previous "
               f"{decision.LOOKBACK} sessions. Flag: articles >= {decision.VOLUME_FLAG:g}x normal, or "
               f"sentiment more than {decision.SENTIMENT_FLAG:g} standard deviations from normal, or "
               f"Wikipedia views on the session's UTC day >= {decision.ATTENTION_FLAG:g}x the previous 60 days.")
    st.dataframe(table, hide_index=True)

    st.subheader("2. Sentiment and price over time")
    ticker = st.selectbox("Stock", sorted(in_window["ticker"].unique()), key="board_ticker")
    g = in_window[in_window["ticker"] == ticker].set_index("full_date").sort_index()
    roll_n = g["news_count"].rolling(20, min_periods=1).sum()
    chart = pd.DataFrame({
        "sentiment (20-session, article-weighted)": g["sum_score"].rolling(20, min_periods=1).sum()
        / roll_n.where(roll_n > 0),
        "adj close / first day": g["adj_close"] / g["adj_close"].iloc[0] - 1,
    })
    st.line_chart(chart)
    st.bar_chart(g["news_count"].rename("articles per session"))

    features = ml.build_features(frame)
    features = features[(features["full_date"] >= first) & (features["full_date"] <= last)]
    st.subheader("3. Do heavy-news days move more?")
    st.caption("Mean absolute return by news volume relative to the stock's own recent normal. If the "
               "highest bucket moves clearly more than the others, news volume is a risk signal even "
               "though it does not tell the direction.")
    st.dataframe(decision.volume_vs_move(features), hide_index=True)
    st.caption("The same question with Wikipedia attention, which also covers days without news. "
               "'same UTC day' ends after the close, so those views can be a reaction to the move; "
               "'days before session' is known before the open.")
    st.dataframe(decision.attention_vs_move(features), hide_index=True)

    st.subheader("4. Can I trade on the direction?")
    metrics = query("""SELECT m.model_name, m.feature_set,
                              max(f.metric_value) FILTER (WHERE f.metric_name = 'accuracy') AS accuracy,
                              max(f.metric_value) FILTER (WHERE f.metric_name = 'roc_auc') AS roc_auc,
                              max(f.metric_value) FILTER (WHERE f.metric_name = 'n_test') AS n_test
                         FROM dwh.fact_model_metric f JOIN dwh.dim_ml_model m USING (ml_model_key)
                        WHERE f.fold = 0 AND f.experiment_key =
                              (SELECT max(experiment_key) FROM dwh.ml_experiment WHERE news_window = %s)
                        GROUP BY 1, 2 ORDER BY 3 DESC""", (window,))
    if metrics.empty:
        st.info("No experiment for this window yet. Run: python -m mst_pipeline ml --window " + window)
    else:
        n = float(metrics["n_test"].max())
        st.caption(f"Next-session direction, walk-forward test on {int(n)} stock-days. An accuracy within "
                   f"about {2 * (0.25 / n) ** 0.5:.3f} of the baselines is noise. Beating "
                   "baseline_previous_day by more than that would be needed before acting on it.")
        st.dataframe(metrics, hide_index=True)

    st.subheader("5. Which source can I trust?")
    st.caption("Average sentiment per source and stock. Large gaps between sources on the same stocks "
               "point to the source's style (press releases, headline tone), not the company.")
    src = query("""SELECT src.source_name AS source, s.ticker,
                          round(sum(f.sum_sentiment_score) / sum(f.news_count), 3) AS avg_sentiment,
                          sum(f.news_count) AS articles
                     FROM dwh.fact_daily_sentiment f
                     JOIN dwh.dim_source src USING (source_key) JOIN dwh.dim_stock s USING (stock_key)
                     JOIN dwh.dim_date d USING (date_key)
                    WHERE f.model_key = %s AND d.full_date BETWEEN %s AND %s
                    GROUP BY 1, 2""", (model_key, first, last))
    if not src.empty:
        src["avg_sentiment"] = pd.to_numeric(src["avg_sentiment"])
        st.dataframe(src.pivot(index="source", columns="ticker", values="avg_sentiment"))
        st.caption("Articles per source: " + ", ".join(
            f"{k} {int(v):,}" for k, v in src.groupby("source")["articles"].sum().items()))


st.title("Market Sentiment Tracker - data viewer")
try:
    target = conninfo()
except RuntimeError as exc:
    st.error(str(exc))
    st.stop()

try:
    tab_board, tab_overview, tab_prices, tab_news = st.tabs(
        ["Decision board", "Runs and counts", "Prices", "News"])
    with tab_board:
        decision_board()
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
