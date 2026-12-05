-- Reference rows for the warehouse dimensions. Re-seeding later is done with
-- explicit upserts on the natural keys, not by re-running this file.
BEGIN;

-- Calendar 2021-01-01 to 2027-12-31. is_trading_day is set by the price load.
INSERT INTO dwh.dim_date (date_key, full_date, year, quarter, month, month_name,
                          day_of_month, iso_day_of_week, day_name, is_weekend, news_window)
SELECT to_char(d, 'YYYYMMDD')::integer,
       d::date,
       extract(year FROM d)::smallint,
       extract(quarter FROM d)::smallint,
       extract(month FROM d)::smallint,
       trim(to_char(d, 'Month')),
       extract(day FROM d)::smallint,
       extract(isodow FROM d)::smallint,
       trim(to_char(d, 'Day')),
       extract(isodow FROM d) IN (6, 7),
       CASE
           WHEN d < DATE '2024-01-01' THEN 'history_2021_2023'
           WHEN d >= DATE '2026-04-29' THEN 'live_alpaca'
           ELSE 'no_news_coverage'
       END
FROM generate_series(DATE '2021-01-01', DATE '2027-12-31', INTERVAL '1 day') AS g(d);

-- Sector and industry: GICS classification as of 2026, a static snapshot.
INSERT INTO dwh.dim_stock (ticker, company_name, ticker_aliases, exchange, country,
                           gics_sector, gics_industry, is_adr) VALUES
    ('AAPL',  'Apple Inc.',                     '{}',      'NASDAQ', 'United States', 'Information Technology', 'Technology Hardware, Storage & Peripherals', false),
    ('NVDA',  'NVIDIA Corporation',             '{}',      'NASDAQ', 'United States', 'Information Technology', 'Semiconductors & Semiconductor Equipment',  false),
    ('GOOGL', 'Alphabet Inc.',                  '{GOOG}',  'NASDAQ', 'United States', 'Communication Services', 'Interactive Media & Services',              false),
    ('MSFT',  'Microsoft Corporation',          '{}',      'NASDAQ', 'United States', 'Information Technology', 'Software',                                  false),
    ('AMZN',  'Amazon.com, Inc.',               '{}',      'NASDAQ', 'United States', 'Consumer Discretionary', 'Broadline Retail',                          false),
    ('TSM',   'Taiwan Semiconductor Manufacturing Company Limited', '{}', 'NYSE', 'Taiwan', 'Information Technology', 'Semiconductors & Semiconductor Equipment', true),
    ('TSLA',  'Tesla, Inc.',                    '{}',      'NASDAQ', 'United States', 'Consumer Discretionary', 'Automobiles',                               false),
    ('AVGO',  'Broadcom Inc.',                  '{}',      'NASDAQ', 'United States', 'Information Technology', 'Semiconductors & Semiconductor Equipment',  false),
    ('META',  'Meta Platforms, Inc.',           '{FB}',    'NASDAQ', 'United States', 'Communication Services', 'Interactive Media & Services',              false),
    ('MU',    'Micron Technology, Inc.',        '{}',      'NASDAQ', 'United States', 'Information Technology', 'Semiconductors & Semiconductor Equipment',  false);

INSERT INTO dwh.dim_source (source_code, source_name, source_type, provider, timestamp_precision,
                            licence_note, reference_url) VALUES
    ('yfinance', 'Yahoo Finance daily prices (yfinance)', 'market_data', 'Yahoo Finance via yfinance', 'day',
     'Unofficial client; Yahoo terms describe the data as personal use. Stated in the report.',
     'https://github.com/ranaroussi/yfinance'),
    ('alpaca_news', 'Alpaca news API (fiscal.ai feed)', 'financial_news', 'Alpaca Markets', 'second',
     'Free account. created_at may be ingestion time rather than publication time.',
     'https://docs.alpaca.markets/docs/historical-news-data'),
    ('hf_fnspid_news', 'FNSPID Nasdaq news', 'financial_news', 'Hugging Face: Brianferrell787/financial-news-multisource', 'day',
     'Dataset licence "other": non-commercial research/education. Cite the dataset and FNSPID.',
     'https://huggingface.co/datasets/Brianferrell787/financial-news-multisource'),
    ('hf_yahoo_finance_felixdrinkall', 'Yahoo Finance articles (felixdrinkall)', 'financial_news', 'Hugging Face: Brianferrell787/financial-news-multisource', 'day',
     'Dataset licence "other": non-commercial research/education. Cite the dataset and original source.',
     'https://huggingface.co/datasets/Brianferrell787/financial-news-multisource'),
    ('hf_headlines_10sites_2007_2022', 'Headlines from 10 sites 2007-2022', 'financial_news', 'Hugging Face: Brianferrell787/financial-news-multisource', 'day',
     'Dataset licence "other": non-commercial research/education. Cite the dataset and original source.',
     'https://huggingface.co/datasets/Brianferrell787/financial-news-multisource'),
    ('hf_sentarl_combined', 'SentARL combined headlines', 'financial_news', 'Hugging Face: Brianferrell787/financial-news-multisource', 'day',
     'Dataset licence "other": non-commercial research/education. Cite the dataset and original source.',
     'https://huggingface.co/datasets/Brianferrell787/financial-news-multisource');

INSERT INTO etl.schema_migration (version) VALUES ('005_reference_data');
COMMIT;
