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
   volume, Postgres applies `db/migrations/001..005` automatically.
3. Run the tests inside the container:
   `docker compose exec postgres psql -U mst -d market_sentiment -v ON_ERROR_STOP=1 -f /db-tests/schema_tests.sql`

Postgres listens on `127.0.0.1:5432` only. Data lives in the `mst_pgdata` Docker
volume; `docker compose down` keeps it, `docker compose down -v` deletes it.
Migrations added later are not applied automatically to an existing volume:
apply them with `psql` as below.

## Apply manually

On an empty database, in order:

```
psql -v ON_ERROR_STOP=1 -d <db> -f db/migrations/001_schemas_and_etl_log.sql
psql -v ON_ERROR_STOP=1 -d <db> -f db/migrations/002_raw.sql
psql -v ON_ERROR_STOP=1 -d <db> -f db/migrations/003_stage.sql
psql -v ON_ERROR_STOP=1 -d <db> -f db/migrations/004_dwh.sql
psql -v ON_ERROR_STOP=1 -d <db> -f db/migrations/005_reference_data.sql
```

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

`daily_return_pct = (adj_close / previous trading day's adj_close - 1) * 100`.
`sentiment_score = P(positive) - P(negative)`, in [-1, 1]; keep P(neutral) next to it,
because a fully neutral and an evenly split article both score 0.

Dimensions: `dim_date` (calendar 2021-2027, `is_trading_day` set from prices,
`news_window`), `dim_stock`, `dim_source` (each HF subset is its own source),
`dim_sentiment_model`, `dim_news`.
