# Database

PostgreSQL (written and tested on 16; uses nothing newer than 13). Four schemas:

| Schema | Holds |
|---|---|
| `etl` | migration log, run log (`etl.run`), quarantine (`etl.rejected_record`) |
| `raw` | provider records as received, append-only, one table per source shape |
| `stage` | typed, validated, deduplicated records with lineage to RAW |
| `dwh` | star schema for Power BI |

## Run with Docker

1. Add `POSTGRES_PASSWORD=<your choice>` to the git-ignored `.env` (see `.env.example`).
2. `docker compose up -d` from the repo root. On the first start with an empty
   volume, Postgres applies every file in `db/migrations` automatically.
3. Run the tests inside the container:
   `docker compose exec postgres psql -U mst -d market_sentiment -v ON_ERROR_STOP=1 -f /db-tests/schema_tests.sql`

Postgres listens on `127.0.0.1:5432` only. Data lives in the `mst_pgdata` Docker
volume; `docker compose down` keeps it, `docker compose down -v` deletes it.
Migrations added later are not applied automatically to an existing volume.
Apply a new one inside the container, for example:
`docker compose exec -T postgres psql -U mst -d market_sentiment -v ON_ERROR_STOP=1 -f /docker-entrypoint-initdb.d/007_wikipedia_attention.sql`

## Apply manually

On an empty database, in order:

```
psql -v ON_ERROR_STOP=1 -d <db> -f db/migrations/001_schemas_and_etl_log.sql
psql -v ON_ERROR_STOP=1 -d <db> -f db/migrations/002_raw.sql
psql -v ON_ERROR_STOP=1 -d <db> -f db/migrations/003_stage.sql
psql -v ON_ERROR_STOP=1 -d <db> -f db/migrations/004_dwh.sql
psql -v ON_ERROR_STOP=1 -d <db> -f db/migrations/005_reference_data.sql
psql -v ON_ERROR_STOP=1 -d <db> -f db/migrations/006_history_sentiment_ml.sql
psql -v ON_ERROR_STOP=1 -d <db> -f db/migrations/007_wikipedia_attention.sql
psql -v ON_ERROR_STOP=1 -d <db> -f db/migrations/008_wikipedia_redirect_list.sql
```

007 (Wikipedia attention) adds `raw.wikimedia_pageview_response`,
`stage.wikipedia_pageviews_daily`, `dwh.fact_daily_attention`, the column
`dwh.dim_stock.wikipedia_title`, the source row `wikimedia_pageviews`, and widens the
`dim_source.source_type` check with `web_attention`. Rollback: drop the three tables
and the column, delete the source row, restore the old check, delete its
`etl.schema_migration` row (deletes the page-view data).

006 is additive (new tables, one new column with a default, views). Rollback on a
database that has used it: drop the three views, `dwh.fact_prediction`,
`dwh.fact_model_metric`, `dwh.dim_ml_model`, `dwh.ml_experiment`,
`etl.dq_check_result`, `etl.hf_file_progress` and the column
`stage.news_article.has_encoding_damage`, then delete its `etl.schema_migration`
row. That deletes their data, so only on purpose.

Each file runs in one transaction and records itself in `etl.schema_migration`;
applying a file twice fails and changes nothing. Rollback for a fresh install is
dropping the four schemas, which deletes data: only on a database you own and
only on purpose.

## Test

```
psql -v ON_ERROR_STOP=1 -d <db> -f db/tests/schema_tests.sql
```

Needs a freshly migrated, empty database. Runs inside one transaction and rolls
back. Prints `ok` per check and stops at the first failure.

## Fact grains

| Table | One row per |
|---|---|
| `dwh.fact_stock_price` | stock x trading day |
| `dwh.fact_news_sentiment` | relevant (article, company) pair x sentiment model. `date_key` is the assigned trading session. Multi-company articles appear once per company: count articles with `DISTINCT news_key`. |
| `dwh.fact_daily_sentiment` | stock x trading session x source x model, only where news exists. No row means no news, not neutral. Ratios are Power BI measures over the counts. |
| `dwh.fact_prediction` | ML experiment x model x stock x feature session t. Target: adj-close direction t -> next trading day. |
| `dwh.fact_model_metric` | ML experiment x model x evaluation fold x metric (fold 0 = all test folds pooled). |
| `dwh.fact_daily_attention` | stock x UTC calendar day (weekends included): English Wikipedia views of the company article plus the hand-checked redirects in `dim_stock.wikipedia_redirects` (migration 008), `views_avg_prev_60d` (mean of the previous 60 days, NULL with fewer than 30) and `attention_ratio` = views / that mean. `date_key` is a UTC day, not a trading session. |

`daily_return_pct = (adj_close / previous trading day's adj_close - 1) * 100`.
`sentiment_score = P(positive) - P(negative)`, in [-1, 1]; keep P(neutral) next to it,
because a fully neutral and an evenly split article both score 0.

Dimensions: `dim_date` (calendar 2021-2027, `is_trading_day` set from prices,
`news_window`), `dim_stock`, `dim_source` (each HF subset is its own source),
`dim_sentiment_model`, `dim_news`, `dim_ml_model`, plus `ml_experiment` (one row per
experiment run; experiments are appended, never overwritten).

Views for Power BI: `dwh.v_stock_day` (stock x trading day x sentiment model, price
plus news summed over sources; a day without news has `news_count = 0` and NULL
sentiment), `dwh.v_latest_prediction`, `dwh.v_latest_model_metric`.

ETL bookkeeping added in 006: `etl.hf_file_progress` (HF files finished per dataset
revision, so the history load resumes) and `etl.dq_check_result` (one row per
data-quality check per DWH load).
