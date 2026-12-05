"""Alpaca runs against a fresh, migrated database with a fake API (no network)."""

from datetime import datetime, timezone

import psycopg
import pytest

from mst_pipeline import alpaca, prices
from tests.fixtures import yf_frame

START = datetime(2026, 11, 24, tzinfo=timezone.utc)
END = datetime(2026, 12, 1, tzinfo=timezone.utc)


def article(id_, headline, created_at, symbols, summary="", url=None):
    return {"id": id_, "headline": headline, "summary": summary, "content": "", "author": "",
            "created_at": created_at, "updated_at": created_at, "url": url or f"https://news.example/{id_}",
            "images": [], "symbols": symbols, "source": "fiscal.ai"}


class FakeAlpaca:
    """Serves articles by symbol, one per page, and records each request."""

    def __init__(self, articles):
        self.articles = articles
        self.calls = []

    def __call__(self, params):
        self.calls.append(params)
        wanted = set(params["symbols"].split(","))
        matching = [a for a in self.articles if wanted & set(a.get("symbols") or [])]
        offset = int(params.get("page_token", 0))
        page = matching[offset:offset + 1]
        token = str(offset + 1) if offset + 1 < len(matching) else None
        return {"news": page, "next_page_token": token}


def load_trading_days(url):
    bar = (100.0, 101.0, 99.0, 100.5, 100.4, 1000.0, 0.0, 0.0)
    frame = yf_frame({"AAPL": [(d, *bar) for d in ("2026-11-25", "2026-11-27", "2026-11-30")]})
    assert prices.run(url, "2026-11-01", None, ["AAPL"], fetch=lambda *a: frame) == "succeeded"


def rows(url, sql, *params):
    with psycopg.connect(url) as conn:
        return conn.execute(sql, params).fetchall()


ARTICLES = [
    article(1, "Apple beats estimates", "2026-11-25T15:01:10Z", ["AAPL"]),            # regular session
    article(2, "Alphabet unveils new Gemini model", "2026-11-25T21:31:00Z", ["GOOG"]), # after close
    article(3, "Stocks to watch", "2026-11-28T15:01:00Z", ["MSFT"],
            summary="Microsoft and Nvidia lead the list."),                            # weekend, lead match
    article(4, "Apple beats estimates!", "2026-11-25T15:31:10Z", ["AAPL"],
            url="https://www.news.example/1/?utm_source=feed"),                        # same URL as 1
    article(5, "", "2026-11-25T15:01:10Z", ["NVDA"]),                                  # no headline
    article(6, "Nvidia earnings preview", "2026-11-26 10:00", ["NVDA"]),               # no timezone
    article(7, "Market wrap", "2026-11-25T15:01:10Z", ["TSLA"]),                       # tag only
]


def test_alpaca_load(migrated_db):
    load_trading_days(migrated_db)
    fake = FakeAlpaca(ARTICLES)
    status = alpaca.run(migrated_db, START, END, fetch=fake)
    assert status == "partial"

    # GOOGL is queried together with its alias GOOG.
    assert any(c["symbols"] == "GOOGL,GOOG" for c in fake.calls)
    # Pagination followed for AAPL (2 articles, 1 per page).
    assert sum(1 for c in fake.calls if c["symbols"] == "AAPL") == 2

    run = rows(migrated_db, """SELECT status, records_read, records_written, records_rejected
                                 FROM etl.run WHERE source_code = 'alpaca_news'""")[0]
    assert run == ("partial", 7, 5, 2)
    reasons = sorted(r[0] for r in rows(migrated_db, "SELECT reason_code FROM etl.rejected_record"))
    assert reasons == ["bad_timestamp", "missing_title"]
    # Rejected articles are still preserved in RAW.
    assert rows(migrated_db, "SELECT count(*) FROM raw.alpaca_news_article")[0][0] == 7

    sessions = dict((r[0], r[1:]) for r in rows(migrated_db, """
        SELECT source_article_id, session_date::text, session_bucket, source_time_kind
          FROM stage.news_article"""))
    assert sessions["1"] == ("2026-11-25", "regular", "provider_ingestion")
    assert sessions["2"] == ("2026-11-27", "after_hours", "provider_ingestion")
    assert sessions["3"] == ("2026-11-30", "non_trading_day", "provider_ingestion")

    links = sorted(rows(migrated_db, """
        SELECT n.source_article_id, c.ticker, c.is_provider_tagged, c.name_in_title, c.name_in_lead, c.is_relevant
          FROM stage.article_company c JOIN stage.news_article n USING (article_id)"""))
    assert ("2", "GOOGL", True, True, False, True) in links           # GOOG tag mapped to GOOGL
    assert ("3", "MSFT", True, False, True, True) in links
    assert ("3", "NVDA", False, False, True, True) in links
    assert ("7", "TSLA", True, False, False, False) in links          # tag alone is not relevant

    dup = rows(migrated_db, """SELECT d.source_article_id, c.source_article_id
                                 FROM stage.news_article d JOIN stage.news_article c
                                   ON d.duplicate_of_article_id = c.article_id""")
    assert dup == [("4", "1")]


def test_rerun_is_idempotent_and_incremental(migrated_db):
    load_trading_days(migrated_db)
    good = [a for a in ARTICLES if a["id"] in (1, 2, 3)]
    assert alpaca.run(migrated_db, START, END, fetch=FakeAlpaca(good)) == "succeeded"
    assert alpaca.run(migrated_db, START, END, fetch=FakeAlpaca(good)) == "succeeded"
    last = rows(migrated_db, "SELECT records_read, records_written FROM etl.run ORDER BY run_id DESC LIMIT 1")[0]
    assert last == (3, 0)
    assert rows(migrated_db, "SELECT count(*) FROM raw.alpaca_news_article")[0][0] == 3
    assert rows(migrated_db, "SELECT count(*) FROM stage.news_article")[0][0] == 3

    # Default start is one day before the newest stored article.
    fake = FakeAlpaca(good)
    alpaca.run(migrated_db, None, END, fetch=fake)
    assert fake.calls[0]["start"] == "2026-11-27T15:01:00+00:00"


def test_edited_article_updates_stage_and_keeps_raw_versions(migrated_db):
    load_trading_days(migrated_db)
    first = [article(1, "Apple beats estimates", "2026-11-25T15:01:10Z", ["AAPL"])]
    edited = [article(1, "Apple beats estimates, raises buyback", "2026-11-25T15:01:10Z", ["AAPL"])]
    alpaca.run(migrated_db, START, END, fetch=FakeAlpaca(first))
    alpaca.run(migrated_db, START, END, fetch=FakeAlpaca(edited))
    assert rows(migrated_db, "SELECT title, session_date::text FROM stage.news_article") == [
        ("Apple beats estimates, raises buyback", "2026-11-25")]
    assert rows(migrated_db, "SELECT count(*) FROM raw.alpaca_news_article")[0][0] == 2


def test_session_assigned_later_when_prices_arrive(migrated_db):
    load_trading_days(migrated_db)
    late = [article(9, "Tesla recalls cars", "2026-11-30T22:00:00Z", ["TSLA"])]  # after Monday close
    alpaca.run(migrated_db, START, END, fetch=FakeAlpaca(late))
    assert rows(migrated_db, "SELECT session_date FROM stage.news_article")[0][0] is None

    bar = (100.0, 101.0, 99.0, 100.5, 100.4, 1000.0, 0.0, 0.0)
    frame = yf_frame({"AAPL": [("2026-12-01", *bar)]})
    prices.run(migrated_db, "2026-12-01", None, ["AAPL"], fetch=lambda *a: frame)
    alpaca.run(migrated_db, START, END, fetch=FakeAlpaca([]))
    assert rows(migrated_db, "SELECT session_date::text, session_bucket FROM stage.news_article")[0] == (
        "2026-12-01", "after_hours")


def test_bad_response_shape_fails_run(migrated_db):
    with pytest.raises(RuntimeError):
        alpaca.run(migrated_db, START, END, fetch=lambda params: {"message": "forbidden"})
    assert rows(migrated_db, "SELECT status FROM etl.run")[0][0] == "failed"
