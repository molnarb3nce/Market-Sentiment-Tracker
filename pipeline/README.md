# Pipeline

Python ETL steps. Each step logs a row in `etl.run` (status, counts, errors) and
sends records it refuses to `etl.rejected_record`.

## Setup (Windows, from the repo root)

```
py -3.12 -m venv pipeline\.venv
pipeline\.venv\Scripts\python -m pip install -r pipeline\requirements.txt -r pipeline\requirements-nlp.txt
```

`requirements-nlp.txt` (torch, transformers) is only needed for the FinBERT step;
on Windows `pip install torch` is the CPU build (~200 MB). The FinBERT weights
(~440 MB) are downloaded on first use into the Hugging Face cache.

The database must be running and migrated (`docker compose up -d`, see `db/README.md`).
Connection settings come from `.env`: `POSTGRES_PASSWORD` is required;
`POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER` default to the
docker-compose values (host `127.0.0.1`, deliberately not `localhost`, which on
Windows tries IPv6 first and can hang), or set `MST_DATABASE_URL` to override all
of them. Connections time out after 10 s (`POSTGRES_CONNECT_TIMEOUT`).

## Steps

Every step can be run as `python -m mst_pipeline <step> [options]` (inside `pipeline/`);
`python -m mst_pipeline daily` runs prices -> alpaca -> attention -> sentiment -> dwh. Exit code 0 =
succeeded, 1 = partial (data loaded, some records quarantined or a data-quality error
check failed), 2 = failed. NiFi routes on this code (see `nifi/README.md`).

| Step | Does |
|---|---|
| `prices` | yfinance daily bars 2021-01-01 to today for every ticker in `dwh.dim_stock` into `raw.yfinance_price_bar` and `stage.stock_price_daily`. Options: `--start`, `--end` (exclusive), `--tickers AAPL MSFT`. |
| `alpaca` | Alpaca news for every ticker (plus aliases, e.g. GOOG for GOOGL) into `raw.alpaca_news_article`, `stage.news_article` and `stage.article_company`. Incremental: starts one day before the newest stored article, or 2026-04-29 the first time. Flags duplicates and assigns trading sessions (rule v1). Options: `--start`, `--end`, `--tickers`. Needs `APCA_API_KEY_ID` / `APCA_API_SECRET_KEY`. |
| `attention` | Wikipedia page views per company (Wikimedia Pageviews API, English Wikipedia, user agents only) into `raw.wikimedia_pageview_response` and `stage.wikipedia_pageviews_daily`. The article in `dwh.dim_stock.wikipedia_title` is resolved through the MediaWiki API, and views of the hand-checked redirects in `dwh.dim_stock.wikipedia_redirects` (former names and spelling variants) are loaded too: views are counted under the requested title, so a renamed article's old title keeps collecting views. Requests are 1 s apart (Wikimedia rate-limits bursts), so a full run takes a few minutes. Incremental: from a week before the newest stored day, or 2021-01-01 the first time, to yesterday (UTC). No key; set `WIKIMEDIA_USER_AGENT` in `.env` to send your own contact in the User-Agent, as Wikimedia asks. Options: `--start`, `--end` (inclusive), `--tickers`. |
| `hf` | 2021-2023 history news from the Hugging Face dataset (subsets fnspid_news, yahoo_finance_felixdrinkall, headlines_10sites_2007_2022, sentarl_combined; no Reddit) into `raw.hf_multisource_row` and the STAGE news tables. Keeps only rows a tag or name pattern links to a tracked company. Commits per file and records it in `etl.hf_file_progress`, so a rerun resumes. Options: `--subsets`, `--max-files N` (trial run), `--revision <commit>`. Needs `HF_ACCESS_TOKEN`. |
| `sentiment` | FinBERT (`ProsusAI/finbert`, pinned revision) on every canonical article with a relevant company and no score yet, into `stage.article_sentiment`. Options: `--variant title|title_lead` (default `title`), `--limit N`. Resumes after interruption. |
| `dwh` | Refreshes `dim_date.is_trading_day`, `fact_stock_price`, `dim_sentiment_model`, `dim_news`, `fact_news_sentiment`, `fact_daily_sentiment`, `fact_daily_attention` (upserts, one transaction) and writes data-quality results to `etl.dq_check_result`. |
| `ml` | Next-day direction experiment with walk-forward evaluation; appends to `dwh.ml_experiment`, `fact_prediction`, `fact_model_metric` and prints a summary. Models include price + Wikipedia attention. Options: `--window history_2021_2023|live_alpaca|all_2021_today` (the last one spans the news gap; read sentiment results only in the news windows). |
| `analysis` | Writes `reports/association_<window>.md`: Spearman correlation of sentiment with same-session and next-session returns, news volume and Wikipedia attention vs the size of the move, and article counts. |
| `relevance-sample` | Writes `reports/relevance_sample.csv`, a stratified sample of company links to label by hand (precision of relevance rule v1). |

The price step always reloads the full window, because adjusted close changes
retroactively after dividends and splits. Unchanged bars add nothing to RAW and
leave STAGE untouched; `records_written` counts STAGE rows inserted or changed.

Run prices before news: sessions are assigned from the loaded trading days, and
articles whose session day is not loaded yet are assigned on a later run.

### First full load

```
cd pipeline
python -m mst_pipeline prices
python -m mst_pipeline alpaca
python -m mst_pipeline attention           # first run: 2021-01-01 to yesterday
python -m mst_pipeline hf --max-files 2   # trial: check the log for speed
python -m mst_pipeline hf                 # the rest; safe to stop and rerun
python -m mst_pipeline sentiment
python -m mst_pipeline dwh
python -m mst_pipeline ml
python -m mst_pipeline ml --window live_alpaca
python -m mst_pipeline ml --window all_2021_today
python -m mst_pipeline analysis
```

## Viewer

```
pipeline\.venv\Scripts\streamlit run pipeline\viewer_app.py
```

Opens a local, read-only page (http://localhost:8501) with four tabs:
**Decision board** (which stocks have unusual news volume, sentiment or Wikipedia
attention on a chosen session, sentiment vs price, whether heavy-news days move more, model results vs
baselines, sentiment by source), run history with row counts and quarantined records,
prices per stock, and news per stock with the relevance and duplicate flags. It never
writes to the database.

## Tests

```
pipeline\.venv\Scripts\python -m pytest pipeline\tests
```

Unit tests need nothing else. Database tests run only when
`MST_TEST_ADMIN_URL` points to a role that may create databases, for example
`host=localhost port=5432 user=mst password=... dbname=postgres` with the docker
database. Each test creates its own `mst_pytest_*` database, applies the
migrations and drops it afterwards; the warehouse database is not touched.
