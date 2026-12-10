-- Constraint and grain tests for the migrations. Runs in one transaction and
-- rolls back, so it leaves no data behind. Needs an empty, freshly migrated
-- database. Run: psql -v ON_ERROR_STOP=1 -f db/tests/schema_tests.sql
-- Any failed assertion raises an error and stops the script.
\set QUIET on
\o /dev/null
BEGIN;

CREATE FUNCTION pg_temp.expect_error(stmt text, expected_state text, label text) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE stmt;
    RAISE EXCEPTION 'FAIL %: statement succeeded, expected SQLSTATE %', label, expected_state;
EXCEPTION
    WHEN OTHERS THEN
        IF SQLSTATE = 'P0001' AND SQLERRM LIKE 'FAIL %' THEN
            RAISE;
        END IF;
        IF SQLSTATE <> expected_state THEN
            RAISE EXCEPTION 'FAIL %: expected SQLSTATE %, got % (%)', label, expected_state, SQLSTATE, SQLERRM;
        END IF;
        RAISE NOTICE 'ok   %', label;
END $$;

CREATE FUNCTION pg_temp.expect_true(ok boolean, label text) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    IF ok IS NOT TRUE THEN
        RAISE EXCEPTION 'FAIL %', label;
    END IF;
    RAISE NOTICE 'ok   %', label;
END $$;

-- Fixtures --------------------------------------------------------------------
INSERT INTO etl.run (pipeline, step, source_code) OVERRIDING SYSTEM VALUE
VALUES ('test', 'fixture', 'yfinance');
SELECT run_id AS rid FROM etl.run WHERE pipeline = 'test' \gset

INSERT INTO raw.yfinance_price_bar (run_id, ticker, bar_date_raw, payload, payload_sha256, retrieved_at)
VALUES (:rid, 'AAPL', '2023-01-03', '{"Open": 130.28}', 'h1', now());
SELECT raw_id AS raw_price FROM raw.yfinance_price_bar \gset

INSERT INTO raw.alpaca_news_article (run_id, alpaca_article_id, request_symbol, payload, payload_sha256, retrieved_at)
VALUES (:rid, 1001, 'AAPL', '{"id": 1001}', 'a1', now());
SELECT raw_id AS raw_alp FROM raw.alpaca_news_article \gset

-- ETL log ---------------------------------------------------------------------
SELECT pg_temp.expect_error($$INSERT INTO etl.run (pipeline, step, status) VALUES ('t', 's', 'done')$$,
                            '23514', 'run status outside the allowed list');
SELECT pg_temp.expect_error($$INSERT INTO etl.run (pipeline, step, status, finished_at) VALUES ('t', 's', 'failed', now())$$,
                            '23514', 'failed run without error message');
SELECT pg_temp.expect_error($$INSERT INTO etl.run (pipeline, step, status) VALUES ('t', 's', 'succeeded')$$,
                            '23514', 'finished run without finish time');
SELECT pg_temp.expect_error($$INSERT INTO etl.rejected_record (run_id, target_table, reason_code) VALUES (-1, 'x', 'y')$$,
                            '23503', 'quarantine row needs an existing run');

-- RAW idempotency ---------------------------------------------------------------
SELECT pg_temp.expect_error(format($$INSERT INTO raw.yfinance_price_bar (run_id, ticker, bar_date_raw, payload, payload_sha256, retrieved_at)
                                     VALUES (%s, 'AAPL', '2023-01-03', '{"Open": 130.28}', 'h1', now())$$, :rid),
                            '23505', 'identical raw price bar is a duplicate');
INSERT INTO raw.yfinance_price_bar (run_id, ticker, bar_date_raw, payload, payload_sha256, retrieved_at)
VALUES (:rid, 'AAPL', '2023-01-03', '{"Open": 130.28}', 'h1', now())
ON CONFLICT ON CONSTRAINT yfinance_price_bar_version_uq DO NOTHING;
SELECT pg_temp.expect_true((SELECT count(*) = 1 FROM raw.yfinance_price_bar), 'rerun with ON CONFLICT DO NOTHING inserts nothing');
INSERT INTO raw.yfinance_price_bar (run_id, ticker, bar_date_raw, payload, payload_sha256, retrieved_at)
VALUES (:rid, 'AAPL', '2023-01-03', '{"Open": 130.28, "Adj Close": 128.1}', 'h2', now());
SELECT pg_temp.expect_true((SELECT count(*) = 2 FROM raw.yfinance_price_bar), 'revised raw bar is kept as a new version');

-- STAGE prices ----------------------------------------------------------------
INSERT INTO stage.stock_price_daily (ticker, trade_date, open_price, high_price, low_price, close_price,
                                     adj_close_price, volume, source_code, raw_id, run_id)
VALUES ('AAPL', '2023-01-03', 130.28, 130.90, 124.17, 125.07, 123.47, 112117500, 'yfinance', :raw_price, :rid);
SELECT pg_temp.expect_error(format($$INSERT INTO stage.stock_price_daily (ticker, trade_date, open_price, high_price, low_price,
        close_price, adj_close_price, volume, source_code, raw_id, run_id)
        VALUES ('AAPL', '2023-01-03', 1, 1, 1, 1, 1, 1, 'yfinance', %s, %s)$$, :raw_price, :rid),
    '23505', 'one price row per ticker and day');
SELECT pg_temp.expect_error(format($$INSERT INTO stage.stock_price_daily (ticker, trade_date, open_price, high_price, low_price,
        close_price, adj_close_price, volume, source_code, raw_id, run_id)
        VALUES ('NVDA', '2023-01-03', 1, 1, 2, 1, 1, 1, 'yfinance', %s, %s)$$, :raw_price, :rid),
    '23514', 'high below low rejected');
SELECT pg_temp.expect_error(format($$INSERT INTO stage.stock_price_daily (ticker, trade_date, open_price, high_price, low_price,
        close_price, adj_close_price, volume, source_code, raw_id, run_id)
        VALUES ('NVDA', '2023-01-03', 1, 1, 1, 0, 1, 1, 'yfinance', %s, %s)$$, :raw_price, :rid),
    '23514', 'non-positive price rejected');
SELECT pg_temp.expect_error(format($$INSERT INTO stage.stock_price_daily (ticker, trade_date, open_price, high_price, low_price,
        close_price, adj_close_price, volume, source_code, raw_id, run_id)
        VALUES ('NVDA', '2023-01-03', 1, 1, 1, NULL, 1, 1, 'yfinance', %s, %s)$$, :raw_price, :rid),
    '23502', 'missing close price rejected');

-- STAGE news ------------------------------------------------------------------
INSERT INTO stage.news_article (source_code, source_article_id, title, title_normalized, source_time, source_time_kind,
                                published_date, published_precision, retrieved_at, raw_alpaca_id, run_id)
VALUES ('alpaca_news', '1001', 'Apple beats estimates', 'apple beats estimates',
        '2026-05-01 21:31:00+00', 'provider_ingestion', '2026-05-01', 'second', now(), :raw_alp, :rid);
SELECT article_id AS art FROM stage.news_article \gset

SELECT pg_temp.expect_error(format($$INSERT INTO stage.news_article (source_code, source_article_id, title, title_normalized,
        source_time, source_time_kind, published_date, published_precision, retrieved_at, raw_alpaca_id, run_id)
        VALUES ('alpaca_news', '1001', 'x', 'x', now(), 'provider_ingestion', current_date, 'second', now(), %s, %s)$$, :raw_alp, :rid),
    '23505', 'duplicate source article id rejected');
SELECT pg_temp.expect_error(format($$INSERT INTO stage.news_article (source_code, source_article_id, title, title_normalized,
        source_time, source_time_kind, published_date, published_precision, retrieved_at, raw_alpaca_id, run_id)
        VALUES ('alpaca_news', '1002', '  ', '', now(), 'provider_ingestion', current_date, 'second', now(), %s, %s)$$, :raw_alp, :rid),
    '23514', 'blank title rejected');
SELECT pg_temp.expect_error(format($$INSERT INTO stage.news_article (source_code, source_article_id, title, title_normalized,
        source_time, source_time_kind, published_date, published_precision, retrieved_at, raw_alpaca_id, run_id)
        VALUES ('hf_fnspid_news', 'f#1', 'x', 'x', '2023-01-03 00:00+00', 'publication', '2023-01-03', 'day', now(), %s, %s)$$, :raw_alp, :rid),
    '23514', 'day-precision article must not carry a guessed instant');
SELECT pg_temp.expect_error(format($$INSERT INTO stage.news_article (source_code, source_article_id, title, title_normalized,
        published_date, published_precision, retrieved_at, run_id)
        VALUES ('hf_fnspid_news', 'f#2', 'x', 'x', '2023-01-03', 'day', now(), %s)$$, :rid),
    '23514', 'article without a raw parent rejected');
SELECT pg_temp.expect_error(format($$UPDATE stage.news_article SET source_time_kind = 'guess' WHERE article_id = %s$$, :art),
    '23514', 'source time must say whether it is publication or ingestion time');
SELECT pg_temp.expect_error(format($$UPDATE stage.news_article SET session_date = '2026-05-04' WHERE article_id = %s$$, :art),
    '23514', 'session date without rule version rejected');
UPDATE stage.news_article SET session_date = '2026-05-04', session_bucket = 'after_hours',
       session_rule_version = 'session-v1' WHERE article_id = :art;

-- Company mapping -------------------------------------------------------------
INSERT INTO stage.article_company VALUES (:art, 'AAPL', true, true, false, true, 'relevance-v1', :rid);
SELECT pg_temp.expect_error(format($$INSERT INTO stage.article_company VALUES (%s, 'MSFT', false, false, false, false, 'relevance-v1', %s)$$, :art, :rid),
    '23514', 'company link needs a tag or a name match');
SELECT pg_temp.expect_error(format($$INSERT INTO stage.article_company VALUES (%s, 'AAPL', true, false, false, true, 'relevance-v1', %s)$$, :art, :rid),
    '23505', 'one row per article and company');

-- Sentiment -------------------------------------------------------------------
INSERT INTO stage.article_sentiment (article_id, model_id, model_revision, text_variant, p_positive, p_negative,
                                     p_neutral, predicted_label, input_chars, was_truncated, inferred_at, run_id)
VALUES (:art, 'ProsusAI/finbert', '0bc2ac10dda6929bcb1f77ccc43c7ec5c424f031', 'title',
        0.90000000, 0.02000000, 0.08000000, 'positive', 21, false, now(), :rid);
SELECT pg_temp.expect_true((SELECT sentiment_score = 0.88 FROM stage.article_sentiment), 'score = P(pos) - P(neg)');
SELECT pg_temp.expect_error(format($$INSERT INTO stage.article_sentiment (article_id, model_id, model_revision, text_variant,
        p_positive, p_negative, p_neutral, predicted_label, input_chars, was_truncated, inferred_at, run_id)
        VALUES (%s, 'm', 'r', 'title', 0.5, 0.5, 0.5, 'neutral', 1, false, now(), %s)$$, :art, :rid),
    '23514', 'probabilities must sum to 1');
SELECT pg_temp.expect_error(format($$INSERT INTO stage.article_sentiment (article_id, model_id, model_revision, text_variant,
        p_positive, p_negative, p_neutral, predicted_label, input_chars, was_truncated, inferred_at, run_id)
        VALUES (%s, 'm', 'r', 'title', 0.7, 0.1, 0.2, 'negative', 1, false, now(), %s)$$, :art, :rid),
    '23514', 'label must be the most probable class');
SELECT pg_temp.expect_error(format($$INSERT INTO stage.article_sentiment (article_id, model_id, model_revision, text_variant,
        p_positive, p_negative, p_neutral, predicted_label, input_chars, was_truncated, inferred_at, run_id)
        VALUES (%s, 'm', 'r', 'title', 1.2, -0.1, -0.1, 'positive', 1, false, now(), %s)$$, :art, :rid),
    '23514', 'probability outside [0, 1] rejected');

-- DWH -------------------------------------------------------------------------
SELECT pg_temp.expect_true((SELECT count(*) = 2556 FROM dwh.dim_date), 'calendar has every day 2021-2027');
SELECT pg_temp.expect_true((SELECT bool_and(is_trading_day IS NULL) FROM dwh.dim_date), 'trading days are unknown until prices load');
SELECT pg_temp.expect_true((SELECT news_window = 'no_news_coverage' FROM dwh.dim_date WHERE full_date = '2026-04-28')
                           AND (SELECT news_window = 'live_alpaca' FROM dwh.dim_date WHERE full_date = '2026-04-29')
                           AND (SELECT news_window = 'history_2021_2023' FROM dwh.dim_date WHERE full_date = '2023-12-31'),
                           'news window boundaries');
SELECT pg_temp.expect_true((SELECT count(*) = 10 FROM dwh.dim_stock), 'ten stocks seeded');
SELECT pg_temp.expect_error($$INSERT INTO dwh.dim_date (date_key, full_date, year, quarter, month, month_name, day_of_month,
        iso_day_of_week, day_name, is_weekend, news_window) VALUES (20300102, '2030-01-01', 2030, 1, 1, 'January', 1, 2, 'Tuesday', false, 'live_alpaca')$$,
    '23514', 'date_key must match the date');

SELECT stock_key AS aapl FROM dwh.dim_stock WHERE ticker = 'AAPL' \gset
SELECT source_key AS src FROM dwh.dim_source WHERE source_code = 'alpaca_news' \gset
INSERT INTO dwh.dim_sentiment_model (model_id, model_revision, text_variant, score_formula)
VALUES ('ProsusAI/finbert', '0bc2ac10dda6929bcb1f77ccc43c7ec5c424f031', 'title', 'p_positive - p_negative');
SELECT model_key AS mdl FROM dwh.dim_sentiment_model \gset
INSERT INTO dwh.dim_news (article_id, source_key, source_article_id, title, source_time, source_time_kind, published_date, published_precision)
VALUES (:art, :src, '1001', 'Apple beats estimates', '2026-05-01 21:31:00+00', 'provider_ingestion', '2026-05-01', 'second');
SELECT news_key AS nk FROM dwh.dim_news \gset

INSERT INTO dwh.fact_news_sentiment VALUES (:nk, :aapl, :mdl, 20260504, :src, 0.9, 0.02, 0.08, 0.88, 'positive', 1);
SELECT pg_temp.expect_error(format($$INSERT INTO dwh.fact_news_sentiment VALUES (%s, %s, %s, 20260504, %s, 0.9, 0.02, 0.08, 0.88, 'positive', 1)$$,
                                   :nk, :aapl, :mdl, :src),
    '23505', 'one sentiment row per article, company and model');
SELECT pg_temp.expect_error(format($$INSERT INTO dwh.fact_news_sentiment VALUES (%s, %s, %s, 20990101, %s, 0.9, 0.02, 0.08, 0.88, 'positive', 1)$$,
                                   :nk, :aapl + 1, :mdl, :src),
    '23503', 'fact date must exist in dim_date');
SELECT pg_temp.expect_error(format($$INSERT INTO dwh.fact_daily_sentiment VALUES (%s, 20260504, %s, %s, 2, 1, 0, 0, 0.88, 0.44, 0.9, 0.02, 0.08)$$,
                                   :aapl, :src, :mdl),
    '23514', 'daily label counts must add up to news_count');
SELECT pg_temp.expect_error(format($$INSERT INTO dwh.fact_daily_sentiment VALUES (%s, 20260504, %s, %s, 0, 0, 0, 0, 0, 0, 0, 0, 0)$$,
                                   :aapl, :src, :mdl),
    '23514', 'no zero-count daily rows (missing row means no news)');
SELECT pg_temp.expect_error(format($$INSERT INTO dwh.fact_stock_price VALUES (20230103, 999, %s, 1, 1, 1, 1, 1, 1, NULL)$$, :src),
    '23503', 'price fact needs an existing stock');

-- 006: data-quality results, ML tables ------------------------------------------
INSERT INTO etl.dq_check_result (run_id, check_name, severity, failing_rows, description)
VALUES (:rid, 'demo_check', 'warning', 3, 'demo');
SELECT pg_temp.expect_true((SELECT NOT passed FROM etl.dq_check_result WHERE check_name = 'demo_check'),
    'dq check with failing rows is not passed');
SELECT pg_temp.expect_error(format($$INSERT INTO etl.dq_check_result (run_id, check_name, severity, failing_rows, description) VALUES (%s, 'x', 'info', 0, 'd')$$, :rid),
    '23514', 'dq severity is error or warning');
INSERT INTO dwh.ml_experiment (run_id, news_window, sentiment_model_key, target_rule, split_rule, feature_notes)
VALUES (:rid, 'history_2021_2023', :mdl, 't', 's', 'f');
SELECT experiment_key AS exp FROM dwh.ml_experiment \gset
INSERT INTO dwh.dim_ml_model (model_name, feature_set, description) VALUES ('logreg', 'price', 'd');
SELECT ml_model_key AS mlm FROM dwh.dim_ml_model \gset
SELECT pg_temp.expect_error(format($$INSERT INTO dwh.fact_prediction VALUES (%s, %s, %s, 20230104, 20230103, 1, 0.6, true, true, 1.0)$$,
                                   :exp, :mlm, :aapl),
    '23514', 'prediction target day must come after the feature day');
SELECT pg_temp.expect_error(format($$INSERT INTO dwh.fact_prediction VALUES (%s, %s, %s, 20230103, 20230104, 1, 1.6, true, true, 1.0)$$,
                                   :exp, :mlm, :aapl),
    '23514', 'prob_up is a probability');
SELECT pg_temp.expect_error(format($$INSERT INTO dwh.fact_model_metric VALUES (%s, %s, 0, '2023-01-01', '2023-03-31', 'mape', 1)$$,
                                   :exp, :mlm),
    '23514', 'only declared metric names');
SELECT pg_temp.expect_true((SELECT count(*) = 0 FROM dwh.v_latest_prediction), 'latest-prediction view reads');

-- 007: Wikipedia attention -------------------------------------------------------
SELECT pg_temp.expect_true((SELECT count(*) = 10 FROM dwh.dim_stock WHERE wikipedia_title IS NOT NULL),
    'every stock has a Wikipedia title');
SELECT pg_temp.expect_true((SELECT count(*) = 10 FROM dwh.dim_stock WHERE cardinality(wikipedia_redirects) >= 1),
    'every stock has a hand-checked redirect list');
SELECT pg_temp.expect_true((SELECT source_type = 'web_attention' FROM dwh.dim_source
                             WHERE source_code = 'wikimedia_pageviews'), 'Wikipedia source registered');
INSERT INTO raw.wikimedia_pageview_response (run_id, ticker, article_title, request_start, request_end, http_status,
                                             payload, payload_sha256, retrieved_at)
VALUES (:rid, 'AAPL', 'Apple Inc.', '2023-01-01', '2023-01-31', 200, '{"items": []}', 'w1', now());
SELECT raw_id AS wraw FROM raw.wikimedia_pageview_response \gset
SELECT pg_temp.expect_error(format($$INSERT INTO raw.wikimedia_pageview_response (run_id, ticker, article_title,
        request_start, request_end, http_status, payload, payload_sha256, retrieved_at)
        VALUES (%s, 'AAPL', 'Apple Inc.', '2023-01-01', '2023-01-31', 200, '{}', 'w1', now())$$, :rid),
    '23505', 'identical page-view response stored once');
SELECT pg_temp.expect_error(format($$INSERT INTO raw.wikimedia_pageview_response (run_id, ticker, article_title,
        request_start, request_end, http_status, payload, payload_sha256, retrieved_at)
        VALUES (%s, 'AAPL', 'Apple Inc.', '2023-02-01', '2023-01-31', 200, '{}', 'w2', now())$$, :rid),
    '23514', 'page-view request range must not be reversed');
INSERT INTO stage.wikipedia_pageviews_daily (ticker, article_title, view_date, views, title_role, raw_id, run_id)
VALUES ('AAPL', 'Apple Inc.', '2023-01-03', 1000, 'canonical', :wraw, :rid);
SELECT pg_temp.expect_error(format($$INSERT INTO stage.wikipedia_pageviews_daily VALUES
        ('AAPL', 'Apple Inc.', '2023-01-03', 5, 'canonical', %s, %s)$$, :wraw, :rid),
    '23505', 'one page-view row per stock, title and day');
SELECT pg_temp.expect_error(format($$INSERT INTO stage.wikipedia_pageviews_daily VALUES
        ('AAPL', 'AAPL', '2023-01-03', -1, 'redirect', %s, %s)$$, :wraw, :rid),
    '23514', 'views are not negative');
SELECT pg_temp.expect_error(format($$INSERT INTO stage.wikipedia_pageviews_daily VALUES
        ('AAPL', 'AAPL', '2023-01-03', 1, 'alias', %s, %s)$$, :wraw, :rid),
    '23514', 'title role is canonical or redirect');
SELECT source_key AS wsrc FROM dwh.dim_source WHERE source_code = 'wikimedia_pageviews' \gset
INSERT INTO dwh.fact_daily_attention VALUES (:aapl, 20230103, :wsrc, 1000, 1, NULL, NULL);
SELECT pg_temp.expect_error(format($$INSERT INTO dwh.fact_daily_attention VALUES (%s, 20230103, %s, 5, 1, NULL, NULL)$$,
                                   :aapl, :wsrc),
    '23505', 'one attention row per stock and day');
SELECT pg_temp.expect_error(format($$INSERT INTO dwh.fact_daily_attention VALUES (%s, 20230104, %s, 5, 0, NULL, NULL)$$,
                                   :aapl, :wsrc),
    '23514', 'attention row needs at least one article title');

ROLLBACK;
\o
\echo 'All schema tests passed.'
