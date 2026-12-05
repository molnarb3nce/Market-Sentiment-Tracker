# Pipeline

Python ETL steps. Each step logs a row in `etl.run` (status, counts, errors) and
sends records it refuses to `etl.rejected_record`.

## Setup (Windows, from the repo root)

```
py -3.12 -m venv pipeline\.venv
pipeline\.venv\Scripts\python -m pip install -r pipeline\requirements.txt
```

The database must be running and migrated (`docker compose up -d`, see `db/README.md`).
Connection settings come from `.env`: `POSTGRES_PASSWORD` is required;
`POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER` default to the
docker-compose values (host `127.0.0.1`, deliberately not `localhost`, which on
Windows tries IPv6 first and can hang), or set `MST_DATABASE_URL` to override all
of them. Connections time out after 10 s (`POSTGRES_CONNECT_TIMEOUT`).

## Steps

| Command (run inside `pipeline/`) | Does |
|---|---|
| `python -m mst_pipeline.alpaca` | Alpaca news for every ticker (plus aliases, e.g. GOOG for GOOGL) into `raw.alpaca_news_article`, `stage.news_article` and `stage.article_company`. Incremental: starts one day before the newest stored article, or 2026-04-29 the first time. Also flags duplicates and assigns trading sessions (rule v1). Options: `--start`, `--end`, `--tickers`. Needs `APCA_API_KEY_ID` / `APCA_API_SECRET_KEY` in `.env`. |
| `python -m mst_pipeline.prices` | yfinance daily bars 2021-01-01 to today for every ticker in `dwh.dim_stock` into `raw.yfinance_price_bar` and `stage.stock_price_daily`. Options: `--start`, `--end` (exclusive), `--tickers AAPL MSFT`. Exit code 0 only when the run succeeded fully. |

The price step always reloads the full window, because adjusted close changes
retroactively after dividends and splits. Unchanged bars add nothing to RAW and
leave STAGE untouched; `records_written` counts STAGE rows inserted or changed.

Run prices before news: sessions are assigned from the loaded trading days, and
articles whose session day is not loaded yet are assigned on a later run.

## Viewer

```
pipeline\.venv\Scripts\streamlit run pipeline\viewer_app.py
```

Opens a local, read-only page (http://localhost:8501) with three tabs: run
history with row counts and quarantined records, prices per stock, and news per
stock with the relevance and duplicate flags. It never writes to the database.

## Tests

```
pipeline\.venv\Scripts\python -m pytest pipeline\tests
```

Unit tests need nothing else. Database tests run only when
`MST_TEST_ADMIN_URL` points to a role that may create databases, for example
`host=localhost port=5432 user=mst password=... dbname=postgres` with the docker
database. Each test creates its own `mst_pytest_*` database, applies the
migrations and drops it afterwards; the warehouse database is not touched.
