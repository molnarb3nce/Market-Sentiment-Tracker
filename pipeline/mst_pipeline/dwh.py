"""Load the DWH star schema from STAGE and run data-quality checks.

One transaction: either the whole warehouse refresh lands or none of it.
Every statement is an upsert on the fact's declared grain, so a rerun with
unchanged STAGE data changes nothing. Nothing is deleted: a warehouse row whose
STAGE basis disappeared (for example a pair that is no longer relevant after a
rule change) is counted by a data-quality check and left for review.

Order: trading-day flags -> prices -> sentiment model dim -> news dim ->
article-level sentiment fact -> daily sentiment fact -> daily attention fact -> checks.

Run from the pipeline folder:  python -m mst_pipeline.dwh
"""

from __future__ import annotations

import argparse
import logging

import psycopg

from mst_pipeline.env import database_conninfo, load_env_file
from mst_pipeline.run_log import RunCounts, finish_run, start_run

log = logging.getLogger(__name__)

SCORE_FORMULA = "p_positive - p_negative"

# A weekday is a trading day when any tracked stock has a price that day. Days
# outside the loaded price range stay NULL (unknown), see dim_date.
TRADING_DAYS = """
UPDATE dwh.dim_date d
   SET is_trading_day = EXISTS (SELECT 1 FROM stage.stock_price_daily p WHERE p.trade_date = d.full_date)
  FROM (SELECT min(trade_date) AS lo, max(trade_date) AS hi FROM stage.stock_price_daily) b
 WHERE d.full_date BETWEEN b.lo AND b.hi
   AND d.is_trading_day IS DISTINCT FROM
       EXISTS (SELECT 1 FROM stage.stock_price_daily p WHERE p.trade_date = d.full_date)
"""

STOCK_PRICES = """
INSERT INTO dwh.fact_stock_price AS f
       (date_key, stock_key, source_key, open_price, high_price, low_price, close_price, adj_close_price,
        volume, daily_return_pct)
SELECT to_char(p.trade_date, 'YYYYMMDD')::integer, s.stock_key, src.source_key,
       p.open_price, p.high_price, p.low_price, p.close_price, p.adj_close_price, p.volume,
       round((p.adj_close_price / lag(p.adj_close_price) OVER w - 1) * 100, 6)
  FROM stage.stock_price_daily p
  JOIN dwh.dim_stock s ON s.ticker = p.ticker
  JOIN dwh.dim_source src ON src.source_code = p.source_code
WINDOW w AS (PARTITION BY p.ticker ORDER BY p.trade_date)
ON CONFLICT (stock_key, date_key) DO UPDATE
   SET source_key = EXCLUDED.source_key, open_price = EXCLUDED.open_price, high_price = EXCLUDED.high_price,
       low_price = EXCLUDED.low_price, close_price = EXCLUDED.close_price,
       adj_close_price = EXCLUDED.adj_close_price, volume = EXCLUDED.volume,
       daily_return_pct = EXCLUDED.daily_return_pct
 WHERE (f.source_key, f.open_price, f.high_price, f.low_price, f.close_price, f.adj_close_price, f.volume,
        f.daily_return_pct)
       IS DISTINCT FROM
       (EXCLUDED.source_key, EXCLUDED.open_price, EXCLUDED.high_price, EXCLUDED.low_price, EXCLUDED.close_price,
        EXCLUDED.adj_close_price, EXCLUDED.volume, EXCLUDED.daily_return_pct)
"""

SENTIMENT_MODELS = """
INSERT INTO dwh.dim_sentiment_model (model_id, model_revision, text_variant, score_formula)
SELECT DISTINCT model_id, model_revision, text_variant, %s FROM stage.article_sentiment
ON CONFLICT ON CONSTRAINT dim_sentiment_model_uq DO NOTHING
"""

# Canonical articles with a trading session and at least one relevant company.
NEWS = """
INSERT INTO dwh.dim_news AS d
       (article_id, source_key, source_article_id, title, url, publisher, source_time, source_time_kind,
        published_date, published_precision, session_bucket)
SELECT n.article_id, src.source_key, n.source_article_id, n.title, n.url, n.publisher, n.source_time,
       n.source_time_kind, n.published_date, n.published_precision, n.session_bucket
  FROM stage.news_article n
  JOIN dwh.dim_source src ON src.source_code = n.source_code
 WHERE n.duplicate_of_article_id IS NULL
   AND n.session_date IS NOT NULL
   AND EXISTS (SELECT 1 FROM stage.article_company c WHERE c.article_id = n.article_id AND c.is_relevant)
ON CONFLICT (article_id) DO UPDATE
   SET title = EXCLUDED.title, url = EXCLUDED.url, publisher = EXCLUDED.publisher,
       source_time = EXCLUDED.source_time, source_time_kind = EXCLUDED.source_time_kind,
       published_date = EXCLUDED.published_date, published_precision = EXCLUDED.published_precision,
       session_bucket = EXCLUDED.session_bucket
 WHERE (d.title, d.url, d.publisher, d.source_time, d.published_date, d.session_bucket)
       IS DISTINCT FROM
       (EXCLUDED.title, EXCLUDED.url, EXCLUDED.publisher, EXCLUDED.source_time, EXCLUDED.published_date,
        EXCLUDED.session_bucket)
"""

# One row per relevant (article, company) pair per model; date_key is the session.
NEWS_SENTIMENT = """
INSERT INTO dwh.fact_news_sentiment AS f
       (news_key, stock_key, model_key, date_key, source_key, p_positive, p_negative, p_neutral,
        sentiment_score, predicted_label, companies_in_article)
SELECT d.news_key, s.stock_key, m.model_key, to_char(n.session_date, 'YYYYMMDD')::integer, d.source_key,
       a.p_positive, a.p_negative, a.p_neutral, a.sentiment_score, a.predicted_label,
       count(*) OVER (PARTITION BY d.news_key, m.model_key)
  FROM dwh.dim_news d
  JOIN stage.news_article n ON n.article_id = d.article_id
  JOIN stage.article_company c ON c.article_id = d.article_id AND c.is_relevant
  JOIN dwh.dim_stock s ON s.ticker = c.ticker
  JOIN stage.article_sentiment a ON a.article_id = d.article_id
  JOIN dwh.dim_sentiment_model m
    ON m.model_id = a.model_id AND m.model_revision = a.model_revision AND m.text_variant = a.text_variant
 WHERE n.session_date IS NOT NULL
ON CONFLICT (news_key, stock_key, model_key) DO UPDATE
   SET date_key = EXCLUDED.date_key, source_key = EXCLUDED.source_key, p_positive = EXCLUDED.p_positive,
       p_negative = EXCLUDED.p_negative, p_neutral = EXCLUDED.p_neutral,
       sentiment_score = EXCLUDED.sentiment_score, predicted_label = EXCLUDED.predicted_label,
       companies_in_article = EXCLUDED.companies_in_article
 WHERE (f.date_key, f.source_key, f.sentiment_score, f.p_neutral, f.predicted_label, f.companies_in_article)
       IS DISTINCT FROM
       (EXCLUDED.date_key, EXCLUDED.source_key, EXCLUDED.sentiment_score, EXCLUDED.p_neutral,
        EXCLUDED.predicted_label, EXCLUDED.companies_in_article)
"""

DAILY_SENTIMENT = """
INSERT INTO dwh.fact_daily_sentiment AS f
       (stock_key, date_key, source_key, model_key, news_count, positive_count, negative_count, neutral_count,
        sum_sentiment_score, avg_sentiment_score, avg_p_positive, avg_p_negative, avg_p_neutral)
SELECT stock_key, date_key, source_key, model_key, count(*),
       count(*) FILTER (WHERE predicted_label = 'positive'),
       count(*) FILTER (WHERE predicted_label = 'negative'),
       count(*) FILTER (WHERE predicted_label = 'neutral'),
       sum(sentiment_score), round(avg(sentiment_score), 8),
       round(avg(p_positive), 8), round(avg(p_negative), 8), round(avg(p_neutral), 8)
  FROM dwh.fact_news_sentiment
 GROUP BY stock_key, date_key, source_key, model_key
ON CONFLICT (stock_key, date_key, source_key, model_key) DO UPDATE
   SET news_count = EXCLUDED.news_count, positive_count = EXCLUDED.positive_count,
       negative_count = EXCLUDED.negative_count, neutral_count = EXCLUDED.neutral_count,
       sum_sentiment_score = EXCLUDED.sum_sentiment_score, avg_sentiment_score = EXCLUDED.avg_sentiment_score,
       avg_p_positive = EXCLUDED.avg_p_positive, avg_p_negative = EXCLUDED.avg_p_negative,
       avg_p_neutral = EXCLUDED.avg_p_neutral
 WHERE (f.news_count, f.positive_count, f.negative_count, f.sum_sentiment_score)
       IS DISTINCT FROM
       (EXCLUDED.news_count, EXCLUDED.positive_count, EXCLUDED.negative_count, EXCLUDED.sum_sentiment_score)
"""

# Wikipedia views per stock and UTC day, summed over the article and the
# hand-checked redirects in dim_stock.wikipedia_redirects (STAGE may hold other
# titles from earlier loads; they are kept for lineage but not counted). The 60-day baseline uses only earlier days, so a spike does not
# raise its own "normal"; it needs at least 30 loaded days.
DAILY_ATTENTION = """
WITH daily AS (
    SELECT w.ticker, w.view_date, sum(w.views) AS views, count(*) AS titles
      FROM stage.wikipedia_pageviews_daily w
      JOIN dwh.dim_stock s ON s.ticker = w.ticker
     WHERE w.title_role = 'canonical' OR w.article_title = ANY (s.wikipedia_redirects)
     GROUP BY w.ticker, w.view_date
), baseline AS (
    SELECT d.*, avg(views) OVER prev AS avg_prev, count(*) OVER prev AS n_prev
      FROM daily d
    WINDOW prev AS (PARTITION BY ticker ORDER BY view_date
                    RANGE BETWEEN INTERVAL '60 days' PRECEDING AND INTERVAL '1 day' PRECEDING)
)
INSERT INTO dwh.fact_daily_attention AS f
       (stock_key, date_key, source_key, page_views, article_titles, views_avg_prev_60d, attention_ratio)
SELECT s.stock_key, to_char(b.view_date, 'YYYYMMDD')::integer, src.source_key, b.views, b.titles,
       CASE WHEN b.n_prev >= 30 THEN round(b.avg_prev, 2) END,
       CASE WHEN b.n_prev >= 30 AND b.avg_prev > 0 THEN round(b.views / b.avg_prev, 4) END
  FROM baseline b
  JOIN dwh.dim_stock s ON s.ticker = b.ticker
  JOIN dwh.dim_source src ON src.source_code = 'wikimedia_pageviews'
ON CONFLICT (stock_key, date_key) DO UPDATE
   SET source_key = EXCLUDED.source_key, page_views = EXCLUDED.page_views,
       article_titles = EXCLUDED.article_titles, views_avg_prev_60d = EXCLUDED.views_avg_prev_60d,
       attention_ratio = EXCLUDED.attention_ratio
 WHERE (f.page_views, f.article_titles, f.views_avg_prev_60d, f.attention_ratio)
       IS DISTINCT FROM
       (EXCLUDED.page_views, EXCLUDED.article_titles, EXCLUDED.views_avg_prev_60d, EXCLUDED.attention_ratio)
"""

LOAD_STEPS = [
    ("dim_date.is_trading_day", TRADING_DAYS, ()),
    ("fact_stock_price", STOCK_PRICES, ()),
    ("dim_sentiment_model", SENTIMENT_MODELS, (SCORE_FORMULA,)),
    ("dim_news", NEWS, ()),
    ("fact_news_sentiment", NEWS_SENTIMENT, ()),
    ("fact_daily_sentiment", DAILY_SENTIMENT, ()),
    ("fact_daily_attention", DAILY_ATTENTION, ()),
]

# (name, severity, description, SQL returning one count of failing rows)
CHECKS = [
    ("price_missing_trading_day", "warning",
     "stock has no price on a day other tracked stocks traded (inside its own loaded range)",
     """SELECT count(*) FROM dwh.dim_stock s
          JOIN (SELECT ticker, min(trade_date) lo, max(trade_date) hi FROM stage.stock_price_daily GROUP BY ticker) r
            ON r.ticker = s.ticker
          JOIN dwh.dim_date d ON d.is_trading_day AND d.full_date BETWEEN r.lo AND r.hi
         WHERE NOT EXISTS (SELECT 1 FROM stage.stock_price_daily p
                            WHERE p.ticker = s.ticker AND p.trade_date = d.full_date)"""),
    ("price_open_close_outside_range", "warning", "open or close outside the low-high range",
     """SELECT count(*) FROM dwh.fact_stock_price
         WHERE open_price NOT BETWEEN low_price AND high_price
            OR close_price NOT BETWEEN low_price AND high_price"""),
    ("price_extreme_return", "warning", "absolute daily return above 25 % (verify against a second source)",
     "SELECT count(*) FROM dwh.fact_stock_price WHERE abs(daily_return_pct) > 25"),
    ("news_without_session", "warning",
     "canonical relevant article has no trading session yet (its session day has no prices loaded)",
     """SELECT count(*) FROM stage.news_article n
         WHERE n.duplicate_of_article_id IS NULL AND n.session_date IS NULL
           AND EXISTS (SELECT 1 FROM stage.article_company c WHERE c.article_id = n.article_id AND c.is_relevant)"""),
    ("news_unscored", "warning", "article in dim_news without any sentiment score",
     """SELECT count(*) FROM dwh.dim_news d
         WHERE NOT EXISTS (SELECT 1 FROM stage.article_sentiment a WHERE a.article_id = d.article_id)"""),
    ("news_outside_coverage_window", "warning",
     "sentiment row dated in the 2024-01 to 2026-04 gap, where no source is meant to cover",
     """SELECT count(*) FROM dwh.fact_news_sentiment f JOIN dwh.dim_date d USING (date_key)
         WHERE d.news_window = 'no_news_coverage'"""),
    ("stale_news_sentiment_pair", "warning",
     "warehouse pair whose STAGE link is no longer relevant (left in place, review before pruning)",
     """SELECT count(*) FROM dwh.fact_news_sentiment f
          JOIN dwh.dim_news d USING (news_key) JOIN dwh.dim_stock s USING (stock_key)
         WHERE NOT EXISTS (SELECT 1 FROM stage.article_company c
                            WHERE c.article_id = d.article_id AND c.ticker = s.ticker AND c.is_relevant)"""),
    ("attention_missing_day", "warning",
     "calendar day without Wikipedia views inside a stock's loaded range (API gap or not yet published)",
     """SELECT count(*) FROM (SELECT ticker, min(view_date) lo, max(view_date) hi
                               FROM stage.wikipedia_pageviews_daily GROUP BY ticker) r
          JOIN dwh.dim_date d ON d.full_date BETWEEN r.lo AND r.hi
         WHERE NOT EXISTS (SELECT 1 FROM stage.wikipedia_pageviews_daily w
                            WHERE w.ticker = r.ticker AND w.view_date = d.full_date)"""),
    ("attention_extreme_spike", "warning",
     "Wikipedia views above 20x the stock's previous 60-day mean (a real event, or bot traffic Wikimedia "
     "did not filter: check before reading it as attention)",
     "SELECT count(*) FROM dwh.fact_daily_attention WHERE attention_ratio > 20"),
    ("duplicate_in_dim_news", "error", "dim_news holds an article flagged as a duplicate",
     """SELECT count(*) FROM dwh.dim_news d JOIN stage.news_article n USING (article_id)
         WHERE n.duplicate_of_article_id IS NOT NULL"""),
    ("daily_counts_match_articles", "error",
     "fact_daily_sentiment news_count differs from the article-level rows it summarises",
     """SELECT count(*) FROM dwh.fact_daily_sentiment f
          FULL JOIN (SELECT stock_key, date_key, source_key, model_key, count(*) AS n
                       FROM dwh.fact_news_sentiment GROUP BY 1, 2, 3, 4) a
            USING (stock_key, date_key, source_key, model_key)
         WHERE f.news_count IS DISTINCT FROM a.n"""),
    ("sentiment_score_matches_probs", "error", "score differs from P(positive) - P(negative)",
     """SELECT count(*) FROM dwh.fact_news_sentiment
         WHERE abs(sentiment_score - (p_positive - p_negative)) > 0.00000001"""),
    ("attention_matches_stage", "error",
     "fact_daily_attention page_views differs from the sum of its counted STAGE rows",
     """SELECT count(*) FROM dwh.fact_daily_attention f
          JOIN dwh.dim_stock s USING (stock_key) JOIN dwh.dim_date d USING (date_key)
          FULL JOIN (SELECT w.ticker, w.view_date, sum(w.views) AS views
                       FROM stage.wikipedia_pageviews_daily w JOIN dwh.dim_stock s ON s.ticker = w.ticker
                      WHERE w.title_role = 'canonical' OR w.article_title = ANY (s.wikipedia_redirects)
                      GROUP BY 1, 2) w
            ON w.ticker = s.ticker AND w.view_date = d.full_date
         WHERE f.page_views IS DISTINCT FROM w.views"""),
    ("session_not_trading_day", "error", "news assigned to a session date that is not a trading day",
     """SELECT count(*) FROM dwh.fact_news_sentiment f JOIN dwh.dim_date d USING (date_key)
         WHERE d.is_trading_day IS NOT TRUE"""),
]


def run_checks(conn, run_id: int) -> tuple[int, list[str]]:
    failed_errors, notes = 0, []
    for name, severity, description, sql in CHECKS:
        failing = conn.execute(sql).fetchone()[0]
        conn.execute(
            """INSERT INTO etl.dq_check_result (run_id, check_name, severity, failing_rows, description)
               VALUES (%s, %s, %s, %s, %s)""",
            (run_id, name, severity, failing, description),
        )
        if failing:
            notes.append(f"{severity} {name}: {failing}")
            failed_errors += severity == "error"
    return failed_errors, notes


def run(conninfo: str) -> str:
    run_id = start_run(conninfo, "dwh", "load_dwh", None, {})
    counts = RunCounts()
    try:
        with psycopg.connect(conninfo) as conn, conn.transaction():
            for name, sql, params in LOAD_STEPS:
                changed = conn.execute(sql, params).rowcount
                counts.written += changed
                counts.warnings.append(f"{name}: {changed} rows inserted or changed")
                log.info("%s: %s rows inserted or changed", name, changed)
            errors, notes = run_checks(conn, run_id)
            counts.warnings.extend(notes)
    except Exception as exc:
        finish_run(conninfo, run_id, "failed", counts, f"{type(exc).__name__}: {exc}")
        raise
    for note in notes:
        log.warning("data quality %s", note)
    status = "partial" if errors else "succeeded"
    finish_run(conninfo, run_id, status, counts,
               f"{errors} data-quality error checks failed, see etl.dq_check_result" if errors else None)
    log.info("run %s %s", run_id, status)
    return status


def main() -> None:
    argparse.ArgumentParser(description=__doc__.splitlines()[0]).parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    load_env_file()
    status = run(database_conninfo())
    raise SystemExit(0 if status == "succeeded" else 1)


if __name__ == "__main__":
    main()
