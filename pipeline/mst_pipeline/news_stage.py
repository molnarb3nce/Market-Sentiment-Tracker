"""STAGE writes shared by all news sources: articles, company links, sessions, duplicates."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime

import psycopg

from mst_pipeline.companies import RELEVANCE_RULE_VERSION, CompanyLink
from mst_pipeline.sessions import SESSION_RULE_VERSION, TradingCalendar, session_for_day, session_for_instant


@dataclass(frozen=True)
class StageArticle:
    source_code: str
    source_article_id: str
    url: str | None
    url_normalized: str | None
    publisher: str | None
    title: str
    title_normalized: str
    summary: str | None
    body: str | None
    source_time: datetime | None
    source_time_kind: str | None
    published_date: date
    published_precision: str
    provider_trading_date: date | None
    retrieved_at: datetime
    raw_alpaca_id: int | None = None
    raw_hf_id: int | None = None
    has_encoding_damage: bool = False


def load_calendar(conn: psycopg.Connection) -> TradingCalendar:
    return TradingCalendar(r[0] for r in conn.execute("SELECT DISTINCT trade_date FROM stage.stock_price_daily"))


def tracked_tickers(conn: psycopg.Connection) -> dict[str, list[str]]:
    """ticker -> aliases, from dwh.dim_stock."""
    rows = conn.execute("SELECT ticker, ticker_aliases FROM dwh.dim_stock ORDER BY ticker").fetchall()
    if not rows:
        raise RuntimeError("dwh.dim_stock is empty: apply db/migrations/005_reference_data.sql first")
    return {t: list(a or []) for t, a in rows}


def upsert_article(conn: psycopg.Connection, run_id: int, a: StageArticle) -> tuple[int, bool]:
    """Insert or update by (source_code, source_article_id). Returns (article_id, changed).

    A content change clears the session so it is reassigned under the current rule.
    """
    row = conn.execute(
        """INSERT INTO stage.news_article AS n
               (source_code, source_article_id, url, url_normalized, publisher, title, title_normalized,
                summary, body, source_time, source_time_kind, published_date, published_precision,
                provider_trading_date, retrieved_at, raw_alpaca_id, raw_hf_id, has_encoding_damage, run_id)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT (source_code, source_article_id) DO UPDATE
              SET url = EXCLUDED.url, url_normalized = EXCLUDED.url_normalized,
                  publisher = EXCLUDED.publisher, title = EXCLUDED.title,
                  title_normalized = EXCLUDED.title_normalized, summary = EXCLUDED.summary,
                  body = EXCLUDED.body, source_time = EXCLUDED.source_time,
                  source_time_kind = EXCLUDED.source_time_kind, published_date = EXCLUDED.published_date,
                  published_precision = EXCLUDED.published_precision,
                  provider_trading_date = EXCLUDED.provider_trading_date,
                  retrieved_at = EXCLUDED.retrieved_at, raw_alpaca_id = EXCLUDED.raw_alpaca_id,
                  raw_hf_id = EXCLUDED.raw_hf_id,
                  has_encoding_damage = EXCLUDED.has_encoding_damage, run_id = EXCLUDED.run_id, loaded_at = now(),
                  session_date = NULL, session_bucket = NULL, session_rule_version = NULL
            WHERE (n.url, n.title, n.summary, n.body, n.source_time, n.published_date, n.provider_trading_date)
                  IS DISTINCT FROM
                  (EXCLUDED.url, EXCLUDED.title, EXCLUDED.summary, EXCLUDED.body, EXCLUDED.source_time,
                   EXCLUDED.published_date, EXCLUDED.provider_trading_date)
           RETURNING article_id""",
        (a.source_code, a.source_article_id, a.url, a.url_normalized, a.publisher, a.title,
         a.title_normalized, a.summary, a.body, a.source_time, a.source_time_kind, a.published_date,
         a.published_precision, a.provider_trading_date, a.retrieved_at, a.raw_alpaca_id, a.raw_hf_id,
         a.has_encoding_damage, run_id),
    ).fetchone()
    if row:
        return row[0], True
    existing = conn.execute(
        "SELECT article_id FROM stage.news_article WHERE source_code = %s AND source_article_id = %s",
        (a.source_code, a.source_article_id),
    ).fetchone()
    return existing[0], False


def write_company_links(conn: psycopg.Connection, run_id: int, article_id: int, links: list[CompanyLink]) -> None:
    """Upsert the article's candidate companies. Links are never removed here: an
    edited article that stops naming a company keeps its old row, which is
    visible through run_id and relevance_rule_version."""
    for link in links:
        conn.execute(
            """INSERT INTO stage.article_company
                   (article_id, ticker, is_provider_tagged, name_in_title, name_in_lead, is_relevant,
                    relevance_rule_version, run_id)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (article_id, ticker) DO UPDATE
                  SET is_provider_tagged = EXCLUDED.is_provider_tagged, name_in_title = EXCLUDED.name_in_title,
                      name_in_lead = EXCLUDED.name_in_lead, is_relevant = EXCLUDED.is_relevant,
                      relevance_rule_version = EXCLUDED.relevance_rule_version, run_id = EXCLUDED.run_id""",
            (article_id, link.ticker, link.is_provider_tagged, link.name_in_title, link.name_in_lead,
             link.is_relevant, RELEVANCE_RULE_VERSION, run_id),
        )


def assign_pending_sessions(conn: psycopg.Connection, cal: TradingCalendar) -> int:
    """Give every article without a session one, where the calendar allows it."""
    pending = conn.execute(
        """SELECT article_id, source_time, published_date, published_precision
             FROM stage.news_article WHERE session_date IS NULL"""
    ).fetchall()
    assigned = 0
    for article_id, source_time, published_date, precision in pending:
        if precision == "day":
            session, bucket = session_for_day(published_date, cal)
        else:
            session, bucket = session_for_instant(source_time, cal)
        if session is None:
            continue
        conn.execute(
            """UPDATE stage.news_article
                  SET session_date = %s, session_bucket = %s, session_rule_version = %s
                WHERE article_id = %s""",
            (session, bucket, SESSION_RULE_VERSION, article_id),
        )
        assigned += 1
    return assigned


def mark_duplicates(conn: psycopg.Connection, run_id: int, min_article_id: int = 0) -> int:
    """Flag articles of this run that repeat an earlier canonical article by
    normalised URL, or by normalised title on the same published date. The
    earliest-loaded article stays canonical. min_article_id limits the check to
    articles inserted after a known point (the HF loader calls this per file)."""
    return conn.execute(
        """UPDATE stage.news_article a
              SET duplicate_of_article_id = d.canonical_id
             FROM (SELECT n.article_id,
                          least((SELECT min(b.article_id)
                                   FROM stage.news_article b
                                  WHERE n.url_normalized IS NOT NULL
                                    AND b.url_normalized = n.url_normalized
                                    AND b.article_id < n.article_id
                                    AND b.duplicate_of_article_id IS NULL),
                                (SELECT min(b.article_id)
                                   FROM stage.news_article b
                                  WHERE b.title_normalized = n.title_normalized
                                    AND b.published_date = n.published_date
                                    AND b.article_id < n.article_id
                                    AND b.duplicate_of_article_id IS NULL)) AS canonical_id
                     FROM stage.news_article n
                    WHERE n.run_id = %s AND n.article_id >= %s
                      AND n.duplicate_of_article_id IS NULL) d
            WHERE a.article_id = d.article_id AND d.canonical_id IS NOT NULL""",
        (run_id, min_article_id),
    ).rowcount
