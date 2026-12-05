-- DWH layer: star schema for Power BI and analysis.
-- Surrogate keys are warehouse-internal; natural keys stay unique beside them.
BEGIN;

-- Grain: one row per calendar day. date_key is yyyymmdd.
CREATE TABLE dwh.dim_date (
    date_key        integer PRIMARY KEY,
    full_date       date NOT NULL UNIQUE,
    year            smallint NOT NULL,
    quarter         smallint NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month           smallint NOT NULL CHECK (month BETWEEN 1 AND 12),
    month_name      text NOT NULL,
    day_of_month    smallint NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
    iso_day_of_week smallint NOT NULL CHECK (iso_day_of_week BETWEEN 1 AND 7),
    day_name        text NOT NULL,
    is_weekend      boolean NOT NULL,
    -- NULL until the price load confirms it: a weekday can be a market holiday,
    -- and future days are unknown. Set from stage.stock_price_daily.
    is_trading_day  boolean,
    -- News coverage window. The windows are analysed separately and must not be
    -- drawn as one continuous series (see docs/phase0-decisions.md).
    news_window     text NOT NULL,
    CONSTRAINT dim_date_key_matches_date CHECK (date_key = to_char(full_date, 'YYYYMMDD')::integer),
    CONSTRAINT dim_date_news_window_valid
        CHECK (news_window IN ('history_2021_2023', 'no_news_coverage', 'live_alpaca'))
);

-- Grain: one row per company. Attributes are a static snapshot; no history is
-- tracked because none of them is used to slice past data differently.
CREATE TABLE dwh.dim_stock (
    stock_key       smallint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ticker          text NOT NULL UNIQUE,
    company_name    text NOT NULL,
    ticker_aliases  text[] NOT NULL DEFAULT '{}',
    exchange        text NOT NULL,
    country         text NOT NULL,
    gics_sector     text NOT NULL,
    gics_industry   text NOT NULL,
    is_adr          boolean NOT NULL
);

-- Grain: one row per data source. Hugging Face subsets are separate sources
-- because each one is a different original publisher collection.
CREATE TABLE dwh.dim_source (
    source_key      smallint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_code     text NOT NULL UNIQUE,
    source_name     text NOT NULL,
    source_type     text NOT NULL CHECK (source_type IN ('market_data', 'financial_news', 'social_media')),
    provider        text NOT NULL,
    timestamp_precision text NOT NULL CHECK (timestamp_precision IN ('second', 'minute', 'day')),
    licence_note    text NOT NULL,
    reference_url   text
);

-- Grain: one row per sentiment model configuration.
CREATE TABLE dwh.dim_sentiment_model (
    model_key       smallint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    model_id        text NOT NULL,
    model_revision  text NOT NULL,
    text_variant    text NOT NULL,
    score_formula   text NOT NULL,
    CONSTRAINT dim_sentiment_model_uq UNIQUE (model_id, model_revision, text_variant)
);

-- Grain: one row per canonical (non-duplicate) article.
CREATE TABLE dwh.dim_news (
    news_key            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    article_id          bigint NOT NULL UNIQUE REFERENCES stage.news_article (article_id),
    source_key          smallint NOT NULL REFERENCES dwh.dim_source (source_key),
    source_article_id   text NOT NULL,
    title               text NOT NULL,
    url                 text,
    publisher           text,
    source_time         timestamptz,
    source_time_kind    text,
    published_date      date NOT NULL,
    published_precision text NOT NULL,
    session_bucket      text
);
CREATE INDEX dim_news_source_idx ON dwh.dim_news (source_key);

-- Grain: one row per stock per trading day.
-- daily_return_pct = (adj_close / previous trading day's adj_close - 1) * 100,
-- NULL on the first loaded day of each stock.
CREATE TABLE dwh.fact_stock_price (
    date_key          integer NOT NULL REFERENCES dwh.dim_date (date_key),
    stock_key         smallint NOT NULL REFERENCES dwh.dim_stock (stock_key),
    source_key        smallint NOT NULL REFERENCES dwh.dim_source (source_key),
    open_price        numeric(18, 6) NOT NULL,
    high_price        numeric(18, 6) NOT NULL,
    low_price         numeric(18, 6) NOT NULL,
    close_price       numeric(18, 6) NOT NULL,
    adj_close_price   numeric(18, 6) NOT NULL,
    volume            bigint NOT NULL,
    daily_return_pct  numeric(12, 6),
    PRIMARY KEY (stock_key, date_key)
);
CREATE INDEX fact_stock_price_date_idx ON dwh.fact_stock_price (date_key);

-- Grain: one row per relevant (article, company) pair per sentiment model.
-- date_key is the assigned trading session, not the publication date.
-- An article about two companies appears twice: count articles with
-- DISTINCT news_key when summing across companies.
CREATE TABLE dwh.fact_news_sentiment (
    news_key          bigint NOT NULL REFERENCES dwh.dim_news (news_key),
    stock_key         smallint NOT NULL REFERENCES dwh.dim_stock (stock_key),
    model_key         smallint NOT NULL REFERENCES dwh.dim_sentiment_model (model_key),
    date_key          integer NOT NULL REFERENCES dwh.dim_date (date_key),
    source_key        smallint NOT NULL REFERENCES dwh.dim_source (source_key),
    p_positive        numeric(9, 8) NOT NULL,
    p_negative        numeric(9, 8) NOT NULL,
    p_neutral         numeric(9, 8) NOT NULL,
    sentiment_score   numeric(9, 8) NOT NULL CHECK (sentiment_score BETWEEN -1 AND 1),
    predicted_label   text NOT NULL CHECK (predicted_label IN ('positive', 'negative', 'neutral')),
    companies_in_article smallint NOT NULL CHECK (companies_in_article >= 1),
    PRIMARY KEY (news_key, stock_key, model_key)
);
CREATE INDEX fact_news_sentiment_stock_date_idx ON dwh.fact_news_sentiment (stock_key, date_key);

-- Grain: one row per stock, trading session, source and model, only where at
-- least one relevant article exists. A missing row means "no news", not
-- "neutral sentiment". Ratios are left to Power BI measures (count / count) so
-- they stay correct when rows are summed across sources.
CREATE TABLE dwh.fact_daily_sentiment (
    stock_key           smallint NOT NULL REFERENCES dwh.dim_stock (stock_key),
    date_key            integer NOT NULL REFERENCES dwh.dim_date (date_key),
    source_key          smallint NOT NULL REFERENCES dwh.dim_source (source_key),
    model_key           smallint NOT NULL REFERENCES dwh.dim_sentiment_model (model_key),
    news_count          integer NOT NULL CHECK (news_count > 0),
    positive_count      integer NOT NULL CHECK (positive_count >= 0),
    negative_count      integer NOT NULL CHECK (negative_count >= 0),
    neutral_count       integer NOT NULL CHECK (neutral_count >= 0),
    sum_sentiment_score numeric(14, 8) NOT NULL,
    avg_sentiment_score numeric(9, 8) NOT NULL CHECK (avg_sentiment_score BETWEEN -1 AND 1),
    avg_p_positive      numeric(9, 8) NOT NULL,
    avg_p_negative      numeric(9, 8) NOT NULL,
    avg_p_neutral       numeric(9, 8) NOT NULL,
    PRIMARY KEY (stock_key, date_key, source_key, model_key),
    CONSTRAINT fact_daily_sentiment_counts_add_up
        CHECK (positive_count + negative_count + neutral_count = news_count)
);
CREATE INDEX fact_daily_sentiment_date_idx ON dwh.fact_daily_sentiment (date_key);

INSERT INTO etl.schema_migration (version) VALUES ('004_dwh');
COMMIT;
