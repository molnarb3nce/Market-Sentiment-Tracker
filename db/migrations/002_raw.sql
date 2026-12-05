-- RAW layer: provider records exactly as received, one table per source shape.
-- Rows are append-only. The unique keys make a rerun that receives identical
-- content insert nothing (ON CONFLICT DO NOTHING on that key only), while a
-- changed record (for example a revised adjusted close or an edited article)
-- is kept as a new version for lineage.
BEGIN;

-- yfinance daily bars: one JSON object per ticker and date, as returned by
-- yf.download(..., auto_adjust=False, actions=True), with the index date kept
-- as the string yfinance produced.
CREATE TABLE raw.yfinance_price_bar (
    raw_id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id          bigint NOT NULL REFERENCES etl.run (run_id),
    ticker          text NOT NULL,
    bar_date_raw    text NOT NULL,
    payload         jsonb NOT NULL,
    payload_sha256  text NOT NULL,
    retrieved_at    timestamptz NOT NULL,
    CONSTRAINT yfinance_price_bar_version_uq UNIQUE (ticker, bar_date_raw, payload_sha256)
);

-- Alpaca news API: one article object from the "news" array per row.
CREATE TABLE raw.alpaca_news_article (
    raw_id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id            bigint NOT NULL REFERENCES etl.run (run_id),
    alpaca_article_id bigint NOT NULL,
    request_symbol    text NOT NULL,
    payload           jsonb NOT NULL,
    payload_sha256    text NOT NULL,
    retrieved_at      timestamptz NOT NULL,
    CONSTRAINT alpaca_news_article_version_uq UNIQUE (alpaca_article_id, payload_sha256)
);

-- Hugging Face dataset Brianferrell787/financial-news-multisource. The dataset
-- has no article id, so a row is identified by dataset revision (commit hash),
-- parquet file and row position, which is reproducible. Only rows that pass the
-- ticker/name prefilter are stored, not the whole 21 GB dataset.
CREATE TABLE raw.hf_multisource_row (
    raw_id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id            bigint NOT NULL REFERENCES etl.run (run_id),
    dataset_revision  text NOT NULL,
    subset            text NOT NULL,
    file_path         text NOT NULL,
    row_index         bigint NOT NULL CHECK (row_index >= 0),
    date_raw          text,
    text_raw          text,
    extra_fields_raw  text,
    payload_sha256    text NOT NULL,
    retrieved_at      timestamptz NOT NULL,
    CONSTRAINT hf_multisource_row_uq UNIQUE (dataset_revision, subset, file_path, row_index)
);

INSERT INTO etl.schema_migration (version) VALUES ('002_raw');
COMMIT;
