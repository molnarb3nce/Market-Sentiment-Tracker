-- Wikipedia page views as a public-attention signal (replaces the social-media
-- source, for which no free, terms-compliant provider exists; see
-- docs/phase0-decisions.md). Source: Wikimedia Pageviews REST API, daily
-- views per English Wikipedia article, user agents only (no bots or spiders).
-- Additive except for widening one CHECK constraint on dwh.dim_source.
BEGIN;

ALTER TABLE dwh.dim_source DROP CONSTRAINT dim_source_source_type_check;
ALTER TABLE dwh.dim_source ADD CONSTRAINT dim_source_source_type_check
    CHECK (source_type IN ('market_data', 'financial_news', 'social_media', 'web_attention'));

INSERT INTO dwh.dim_source (source_code, source_name, source_type, provider, timestamp_precision,
                            licence_note, reference_url) VALUES
    ('wikimedia_pageviews', 'Wikipedia daily page views (en.wikipedia, user agents)', 'web_attention',
     'Wikimedia Foundation Pageviews API', 'day',
     'Free, no key. Requests must send a descriptive User-Agent. Pageview data is published by Wikimedia '
     'as open data (CC0); cite Wikimedia as the source.',
     'https://doc.wikimedia.org/generated-data-platform/aqs/analytics-api/reference/page-views.html');

-- The company's main English Wikipedia article. The loader resolves it (it
-- follows a redirect if the article was renamed) and also counts views of
-- every redirect to it, because views are recorded under the requested title:
-- after a rename (Facebook, Inc. -> Meta Platforms, 2021) the old title keeps
-- receiving views.
ALTER TABLE dwh.dim_stock ADD COLUMN wikipedia_title text;
UPDATE dwh.dim_stock SET wikipedia_title = t.title
  FROM (VALUES ('AAPL', 'Apple Inc.'), ('NVDA', 'Nvidia'), ('GOOGL', 'Alphabet Inc.'),
               ('MSFT', 'Microsoft'), ('AMZN', 'Amazon (company)'), ('TSM', 'TSMC'),
               ('TSLA', 'Tesla, Inc.'), ('AVGO', 'Broadcom'), ('META', 'Meta Platforms'),
               ('MU', 'Micron Technology')) AS t (ticker, title)
 WHERE dim_stock.ticker = t.ticker;

-- RAW: one API response (all days of one title for one requested range) per row.
CREATE TABLE raw.wikimedia_pageview_response (
    raw_id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id          bigint NOT NULL REFERENCES etl.run (run_id),
    ticker          text NOT NULL,
    article_title   text NOT NULL,
    request_start   date NOT NULL,
    request_end     date NOT NULL,
    http_status     smallint NOT NULL,
    payload         jsonb NOT NULL,
    payload_sha256  text NOT NULL,
    retrieved_at    timestamptz NOT NULL,
    CONSTRAINT wikimedia_pageview_response_version_uq
        UNIQUE (article_title, request_start, request_end, payload_sha256),
    CONSTRAINT wikimedia_pageview_range_valid CHECK (request_end >= request_start)
);

-- STAGE grain: one row per stock, article title and UTC calendar day.
-- Wikimedia days are UTC days (00:00-24:00 UTC = 19:00/20:00 New York the day
-- before to the same time on view_date), not trading sessions. A day with no
-- row means the API reported no views for that title.
CREATE TABLE stage.wikipedia_pageviews_daily (
    ticker          text NOT NULL,
    article_title   text NOT NULL,
    view_date       date NOT NULL,
    views           bigint NOT NULL CHECK (views >= 0),
    -- 'canonical' = the company article itself, 'redirect' = a title that
    -- redirects to it (as resolved at retrieval time).
    title_role      text NOT NULL CHECK (title_role IN ('canonical', 'redirect')),
    raw_id          bigint NOT NULL REFERENCES raw.wikimedia_pageview_response (raw_id),
    run_id          bigint NOT NULL REFERENCES etl.run (run_id),
    loaded_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (ticker, article_title, view_date)
);

-- DWH grain: one row per stock per UTC calendar day (weekends included), views
-- summed over the article and its redirects. date_key is the UTC day, NOT a
-- trading session: join it to prices only with that in mind.
-- views_avg_prev_60d = mean of the previous 60 calendar days' views (NULL when
-- fewer than 30 of them are loaded); attention_ratio = page_views / that mean.
CREATE TABLE dwh.fact_daily_attention (
    stock_key           smallint NOT NULL REFERENCES dwh.dim_stock (stock_key),
    date_key            integer NOT NULL REFERENCES dwh.dim_date (date_key),
    source_key          smallint NOT NULL REFERENCES dwh.dim_source (source_key),
    page_views          bigint NOT NULL CHECK (page_views >= 0),
    article_titles      smallint NOT NULL CHECK (article_titles >= 1),
    views_avg_prev_60d  numeric(14, 2),
    attention_ratio     numeric(10, 4),
    PRIMARY KEY (stock_key, date_key)
);
CREATE INDEX fact_daily_attention_date_idx ON dwh.fact_daily_attention (date_key);

INSERT INTO etl.schema_migration (version) VALUES ('007_wikipedia_attention');
COMMIT;
