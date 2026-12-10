"""FinBERT scoring (fake model) and the DWH load against a fresh database."""

from datetime import date
from decimal import Decimal

import psycopg
import pytest

from mst_pipeline import alpaca, dwh, hf_news, sentiment
from mst_pipeline.sentiment import Scored
from tests.test_alpaca_db import ARTICLES, END, START, FakeAlpaca
from tests.test_hf_news import FILES, FakeReader, load_days


def fake_scorer(texts):
    out = []
    for t in texts:
        if "beats" in t:
            p = {"positive": 0.9, "negative": 0.05, "neutral": 0.05}
        elif "broken" in t.lower() or "NaN" in t:
            p = {"positive": float("nan"), "negative": 0.5, "neutral": 0.5}
        else:
            p = {"positive": 0.1, "negative": 0.2, "neutral": 0.7}
        out.append(Scored(p, truncated=len(t) > 40))
    return out


def q(url, sql, *params):
    with psycopg.connect(url) as conn:
        return conn.execute(sql, params).fetchall()


@pytest.mark.parametrize("probs, expected", [
    ({"positive": 0.7, "negative": 0.2, "neutral": 0.1}, "positive"),
    ({"positive": 0.2, "negative": 0.2, "neutral": 0.6}, "neutral"),
    ({"positive": 0.4, "negative": 0.4, "neutral": 0.2}, "positive"),  # tie -> first class, still an argmax
])
def test_to_row_label_is_argmax(probs, expected):
    pos, neg, neu, label = sentiment.to_row(probs)
    assert label == expected
    assert abs(pos + neg + neu - 1) <= Decimal("0.00001")


@pytest.mark.parametrize("probs", [
    {"positive": 0.5, "negative": 0.5},
    {"positive": 1.2, "negative": -0.2, "neutral": 0.0},
    {"positive": 0.5, "negative": 0.5, "neutral": 0.5},
    {"positive": float("nan"), "negative": 0.5, "neutral": 0.5},
])
def test_to_row_rejects(probs):
    with pytest.raises(sentiment.InvalidScore):
        sentiment.to_row(probs)


def test_input_text_variants():
    assert sentiment.input_text("title", " Apple  up ", "sum", "body") == "Apple up"
    assert sentiment.input_text("title_lead", "Apple up", None, "Body " * 200).startswith("Apple up. Body Body")
    assert len(sentiment.input_text("title_lead", "T", None, "x" * 2000)) == len("T. ") + sentiment.LEAD_CHARS
    assert sentiment.input_text("title_lead", "Apple up", "", None) == "Apple up"
    with pytest.raises(ValueError):
        sentiment.input_text("body", "t", None, None)


def build(url):
    load_days(url)
    # Alpaca days in late Nov 2026 need their own trading days.
    from tests.test_alpaca_db import load_trading_days
    load_trading_days(url)
    alpaca.run(url, START, END, fetch=FakeAlpaca(ARTICLES))
    hf_news.run(url, FakeReader({k: dict(v) for k, v in FILES.items()}), list(FILES))


def test_score_and_load(migrated_db):
    build(migrated_db)
    assert sentiment.run(migrated_db, scorer=fake_scorer) == "succeeded"
    scored = q(migrated_db, "SELECT count(*) FROM stage.article_sentiment")[0][0]
    # canonical + relevant: alpaca 1, 2, 3 (MSFT/NVDA via lead); hf #0, #6, headline -> 6 articles
    assert scored == 6
    # Rerun scores nothing new.
    assert sentiment.run(migrated_db, scorer=fake_scorer) == "succeeded"
    assert q(migrated_db, "SELECT records_read FROM etl.run WHERE step = 'finbert_score' ORDER BY run_id DESC")[0][0] == 0
    stored = q(migrated_db, """SELECT s.sentiment_score, s.predicted_label, s.model_revision
                                 FROM stage.article_sentiment s JOIN stage.news_article n USING (article_id)
                                WHERE n.title = 'Apple beats estimates' AND n.source_code = 'alpaca_news'""")
    assert stored == [(Decimal("0.85000000"), "positive", sentiment.MODEL_REVISION)]

    assert dwh.run(migrated_db) == "succeeded"
    first = q(migrated_db, "SELECT records_written FROM etl.run WHERE step = 'load_dwh'")[0][0]
    assert first > 0
    # Idempotent: second load changes nothing.
    assert dwh.run(migrated_db) == "succeeded"
    assert q(migrated_db, "SELECT records_written FROM etl.run WHERE step = 'load_dwh' ORDER BY run_id DESC")[0][0] == 0

    # Multi-company article (Alpaca #3: MSFT + NVDA; headline: GOOGL + MSFT) is one row per company.
    pairs = q(migrated_db, """SELECT s.ticker, f.companies_in_article, d.full_date
                                FROM dwh.fact_news_sentiment f JOIN dwh.dim_stock s USING (stock_key)
                                JOIN dwh.dim_date d USING (date_key) JOIN dwh.dim_news n USING (news_key)
                               WHERE n.title = 'Stocks to watch' ORDER BY 1""")
    assert pairs == [("MSFT", 2, date(2026, 11, 30)), ("NVDA", 2, date(2026, 11, 30))]

    daily = q(migrated_db, """SELECT news_count, positive_count, avg_sentiment_score
                                FROM dwh.fact_daily_sentiment f JOIN dwh.dim_stock s USING (stock_key)
                               WHERE s.ticker = 'AAPL' AND date_key = 20230302""")
    assert daily == [(1, 1, Decimal("0.85000000"))]

    # Trading-day flags: weekend inside the loaded range is false, days after it unknown.
    flags = dict(q(migrated_db, """SELECT full_date, is_trading_day FROM dwh.dim_date
                                    WHERE full_date IN ('2023-03-01', '2023-03-04', '2027-01-04')"""))
    assert flags == {date(2023, 3, 1): True, date(2023, 3, 4): False, date(2027, 1, 4): None}

    returns = q(migrated_db, """SELECT daily_return_pct FROM dwh.fact_stock_price f JOIN dwh.dim_stock s
                                USING (stock_key) WHERE s.ticker = 'AAPL' ORDER BY date_key LIMIT 2""")
    assert returns[0][0] is None and returns[1][0] == Decimal("0")

    checks = dict(q(migrated_db, """SELECT check_name, passed FROM etl.dq_check_result
                                     WHERE run_id = (SELECT max(run_id) FROM etl.dq_check_result)"""))
    assert checks["daily_counts_match_articles"] and checks["duplicate_in_dim_news"]
    assert checks["session_not_trading_day"] and checks["news_unscored"]
    # The view sums sources and leaves no-news days NULL instead of 0.
    view = q(migrated_db, """SELECT news_count, avg_sentiment_score FROM dwh.v_stock_day v
                              JOIN dwh.dim_stock s USING (stock_key)
                             WHERE s.ticker = 'AAPL' AND date_key IN (20230301, 20230302) ORDER BY date_key""")
    assert view == [(0, None), (1, Decimal("0.85000000"))]


def test_invalid_probabilities_quarantined(migrated_db):
    build(migrated_db)

    def broken(texts):
        return [Scored({"positive": float("nan"), "negative": 0.5, "neutral": 0.5}, False) for _ in texts]

    assert sentiment.run(migrated_db, scorer=broken) == "partial"
    assert q(migrated_db, "SELECT count(*) FROM etl.rejected_record WHERE reason_code = 'invalid_probabilities'")[0][0] == 6
    # Quarantined articles are not retried endlessly; the next run reads nothing.
    sentiment.run(migrated_db, scorer=broken)
    assert q(migrated_db, "SELECT records_read FROM etl.run WHERE step = 'finbert_score' ORDER BY run_id DESC")[0][0] == 0


def test_dq_error_marks_run_partial(migrated_db):
    build(migrated_db)
    sentiment.run(migrated_db, scorer=fake_scorer)
    dwh.run(migrated_db)
    with psycopg.connect(migrated_db) as conn:
        conn.execute("UPDATE dwh.fact_daily_sentiment SET news_count = news_count + 1, "
                     "neutral_count = neutral_count + 1 WHERE date_key = 20230302")
    assert dwh.run(migrated_db) == "succeeded"  # the load repairs the aggregate from article rows
    with psycopg.connect(migrated_db) as conn:
        news_key = conn.execute("SELECT min(news_key) FROM dwh.dim_news").fetchone()[0]
        conn.execute("UPDATE stage.news_article SET duplicate_of_article_id = "
                     "(SELECT max(article_id) FROM stage.news_article) "
                     "WHERE article_id = (SELECT article_id FROM dwh.dim_news WHERE news_key = %s)", (news_key,))
    assert dwh.run(migrated_db) == "partial"
    assert q(migrated_db, """SELECT check_name FROM etl.dq_check_result
                              WHERE run_id = (SELECT max(run_id) FROM etl.dq_check_result) AND NOT passed
                                AND severity = 'error'""") == [("duplicate_in_dim_news",)]


def test_relevance_sample(migrated_db):
    from mst_pipeline.relevance_sample import sample

    build(migrated_db)
    with psycopg.connect(migrated_db) as conn:
        rows = sample(conn, per_group=1)
        again = sample(conn, per_group=1)
    groups = {(r[0], r[1]) for r in rows}
    assert len(rows) == len(groups)  # one pair per source x decision
    assert ("hf_fnspid_news", False) in groups and ("alpaca_news", True) in groups
    assert rows == again  # fixed seed


@pytest.mark.parametrize("statuses, expected", [
    (["succeeded"] * 5, 0),
    (["succeeded", "partial", "succeeded", "succeeded", "succeeded"], 1),
    (["succeeded", RuntimeError("down"), "succeeded", "succeeded", "partial"], 2),
])
def test_daily_exit_code(monkeypatch, statuses, expected):
    from mst_pipeline import __main__ as cli, prices, wikipedia

    calls = []

    def fake(name, result):
        def run(*args, **kwargs):
            calls.append(name)
            if isinstance(result, Exception):
                raise result
            return result
        return run

    for (module, name), result in zip([(prices, "prices"), (alpaca, "alpaca"), (wikipedia, "attention"),
                                       (sentiment, "sentiment"), (dwh, "dwh")], statuses, strict=True):
        monkeypatch.setattr(module, "run", fake(name, result))
    monkeypatch.setenv("MST_DATABASE_URL", "host=unused")
    assert cli.daily() == expected
    assert calls == ["prices", "alpaca", "attention", "sentiment", "dwh"]  # a failed step does not stop later steps


@pytest.mark.parametrize("window_index", [0, 1])
def test_viewer_decision_board_with_data(migrated_db, monkeypatch, window_index):
    testing = pytest.importorskip("streamlit.testing.v1")
    from pathlib import Path

    import streamlit

    streamlit.cache_resource.clear()  # the cached connection string points at an earlier test database

    build(migrated_db)
    sentiment.run(migrated_db, scorer=fake_scorer)
    dwh.run(migrated_db)
    monkeypatch.setenv("MST_DATABASE_URL", migrated_db)
    app_path = str(Path(__file__).resolve().parents[1] / "viewer_app.py")
    app = testing.AppTest.from_file(app_path, default_timeout=60).run()
    app.selectbox(key="board_window").set_value(
        ["history_2021_2023", "live_alpaca"][window_index]).run()
    assert not app.exception, app.exception
    assert not app.error, [e.value for e in app.error]
    assert any("flagged" in c.value for c in app.caption)
