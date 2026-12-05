-- STAGE layer: typed, validated and deduplicated records, still source-shaped.
-- Every row points back to the RAW row it came from.
BEGIN;

-- Grain: one row per ticker per trading day (latest retrieved version).
-- trade_date is the New York session date (yfinance index is America/New_York).
-- yfinance returns open/high/low/close already split-adjusted even with
-- auto_adjust=False; adj_close_price is additionally dividend-adjusted.
-- Unadjusted historical prices are not available from this source.
CREATE TABLE stage.stock_price_daily (
    ticker          text NOT NULL,
    trade_date      date NOT NULL,
    open_price      numeric(18, 6) NOT NULL CHECK (open_price > 0),
    high_price      numeric(18, 6) NOT NULL CHECK (high_price > 0),
    low_price       numeric(18, 6) NOT NULL CHECK (low_price > 0),
    close_price     numeric(18, 6) NOT NULL CHECK (close_price > 0),
    adj_close_price numeric(18, 6) NOT NULL CHECK (adj_close_price > 0),
    volume          bigint NOT NULL CHECK (volume >= 0),
    dividend        numeric(18, 6) NOT NULL DEFAULT 0 CHECK (dividend >= 0),
    split_ratio     numeric(18, 6) NOT NULL DEFAULT 0 CHECK (split_ratio >= 0),
    source_code     text NOT NULL,
    raw_id          bigint NOT NULL REFERENCES raw.yfinance_price_bar (raw_id),
    run_id          bigint NOT NULL REFERENCES etl.run (run_id),
    loaded_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (ticker, trade_date),
    -- Open/close outside the high-low range is a data-quality warning checked
    -- in Python, not a hard constraint: Yahoo bars occasionally have it.
    CONSTRAINT stock_price_high_ge_low CHECK (high_price >= low_price)
);

-- Grain: one row per article per source. Cross-source duplicates are kept and
-- flagged with duplicate_of_article_id so the decision can be reviewed.
CREATE TABLE stage.news_article (
    article_id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_code             text NOT NULL,
    -- Alpaca: the article id. Hugging Face: "<subset>/<file>#<row_index>".
    source_article_id       text NOT NULL,
    url                     text,
    url_normalized          text,
    publisher               text,
    title                   text NOT NULL CHECK (btrim(title) <> ''),
    title_normalized        text NOT NULL,
    summary                 text,
    body                    text,
    -- Instant as given by the source, converted to UTC. NULL when the source
    -- gives no time of day or no timezone (never guessed). Its meaning differs
    -- by source, see source_time_kind: Alpaca created_at is when the provider
    -- ingested the article, measured 6 to 729 minutes after the publisher's own
    -- time (11 articles, 2026-12-05), so it is an upper bound on publication.
    source_time             timestamptz,
    source_time_kind        text,
    -- Calendar date the source gives for the article (UTC date for instants).
    published_date          date NOT NULL,
    published_precision     text NOT NULL,
    -- Next session open date supplied by the dataset (HF date_trading), if any.
    provider_trading_date   date,
    -- Trading session the article is assigned to, see docs/phase1-requirements.md.
    session_date            date,
    session_bucket          text,
    session_rule_version    text,
    retrieved_at            timestamptz NOT NULL,
    duplicate_of_article_id bigint REFERENCES stage.news_article (article_id),
    raw_alpaca_id           bigint REFERENCES raw.alpaca_news_article (raw_id),
    raw_hf_id               bigint REFERENCES raw.hf_multisource_row (raw_id),
    run_id                  bigint NOT NULL REFERENCES etl.run (run_id),
    loaded_at               timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT news_article_source_uq UNIQUE (source_code, source_article_id),
    CONSTRAINT news_article_precision_valid CHECK (published_precision IN ('second', 'minute', 'day')),
    CONSTRAINT news_article_instant_matches_precision
        CHECK ((published_precision = 'day') = (source_time IS NULL)),
    CONSTRAINT news_article_time_kind_valid
        CHECK ((source_time IS NULL AND source_time_kind IS NULL)
               OR source_time_kind IN ('publication', 'provider_ingestion')),
    CONSTRAINT news_article_bucket_valid
        CHECK (session_bucket IS NULL OR session_bucket IN
               ('pre_market', 'regular', 'after_hours', 'non_trading_day', 'day_level')),
    CONSTRAINT news_article_session_rule_set
        CHECK ((session_date IS NULL) = (session_rule_version IS NULL)),
    CONSTRAINT news_article_one_raw_parent CHECK (num_nonnulls(raw_alpaca_id, raw_hf_id) = 1),
    CONSTRAINT news_article_not_own_duplicate CHECK (duplicate_of_article_id <> article_id)
);
CREATE INDEX news_article_title_norm_idx ON stage.news_article (title_normalized, published_date);
CREATE INDEX news_article_url_norm_idx ON stage.news_article (url_normalized) WHERE url_normalized IS NOT NULL;
CREATE INDEX news_article_session_idx ON stage.news_article (session_date);

-- Grain: one row per article and candidate company. Candidates come from
-- provider tags or name/ticker patterns; is_relevant applies the relevance rule.
CREATE TABLE stage.article_company (
    article_id              bigint NOT NULL REFERENCES stage.news_article (article_id),
    ticker                  text NOT NULL,
    is_provider_tagged      boolean NOT NULL,
    name_in_title           boolean NOT NULL,
    name_in_lead            boolean NOT NULL,
    is_relevant             boolean NOT NULL,
    relevance_rule_version  text NOT NULL,
    run_id                  bigint NOT NULL REFERENCES etl.run (run_id),
    PRIMARY KEY (article_id, ticker),
    CONSTRAINT article_company_has_evidence
        CHECK (is_provider_tagged OR name_in_title OR name_in_lead)
);
CREATE INDEX article_company_ticker_idx ON stage.article_company (ticker) WHERE is_relevant;

-- Grain: one row per article, model, model revision and input text variant.
-- FinBERT scores the text, not a company, so the score is per article.
CREATE TABLE stage.article_sentiment (
    article_id      bigint NOT NULL REFERENCES stage.news_article (article_id),
    model_id        text NOT NULL,
    model_revision  text NOT NULL,
    text_variant    text NOT NULL,
    p_positive      numeric(9, 8) NOT NULL CHECK (p_positive BETWEEN 0 AND 1),
    p_negative      numeric(9, 8) NOT NULL CHECK (p_negative BETWEEN 0 AND 1),
    p_neutral       numeric(9, 8) NOT NULL CHECK (p_neutral BETWEEN 0 AND 1),
    sentiment_score numeric(9, 8) GENERATED ALWAYS AS (p_positive - p_negative) STORED,
    predicted_label text NOT NULL CHECK (predicted_label IN ('positive', 'negative', 'neutral')),
    input_chars     integer NOT NULL CHECK (input_chars > 0),
    was_truncated   boolean NOT NULL,
    inferred_at     timestamptz NOT NULL,
    run_id          bigint NOT NULL REFERENCES etl.run (run_id),
    PRIMARY KEY (article_id, model_id, model_revision, text_variant),
    -- Softmax output; tolerance covers rounding to 8 decimals.
    CONSTRAINT article_sentiment_probs_sum_to_one
        CHECK (abs(p_positive + p_negative + p_neutral - 1) <= 0.00001),
    CONSTRAINT article_sentiment_label_is_argmax CHECK (
        CASE predicted_label
            WHEN 'positive' THEN p_positive >= greatest(p_negative, p_neutral)
            WHEN 'negative' THEN p_negative >= greatest(p_positive, p_neutral)
            ELSE p_neutral >= greatest(p_positive, p_negative)
        END)
);

INSERT INTO etl.schema_migration (version) VALUES ('003_stage');
COMMIT;
