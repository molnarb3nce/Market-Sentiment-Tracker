# Market Sentiment Tracker

A Business Intelligence and decision-support project (BME, Business Intelligence course, Fall 2026). It collects financial news, stock prices and Wikipedia page views for ten large technology stocks, scores headline sentiment with FinBERT, and loads everything into a PostgreSQL data warehouse. NiFi orchestrates the daily ETL, and Power BI and a Streamlit viewer handle reporting.

**Stocks:** AAPL, NVDA, GOOGL, MSFT, AMZN, TSM, TSLA, AVGO, META, MU

![Architecture](docs/architecture.png)

## What it answers

The system supports an analyst or risk manager covering these stocks with five questions:

1. Is it worth trading on news sentiment or public attention?
2. Should I expect a large price move today?
3. Which stocks need attention today?
4. Which news sources can I trust?
5. Where is the data too thin to draw conclusions?

The short answers:
- **Next-day direction:** sentiment and attention do not predict it; every model stays within noise of the baselines.
- **Size of the move:** unusual news volume or Wikipedia attention goes with larger moves.
- **Sources:** they differ systematically in tone.

Every finding is an association, not a causal effect. The full write-up is in the course documentation.

## Data sources

| Source | Window | Use |
|---|---|---|
| Yahoo Finance (`yfinance`) | 2021 → today | daily prices |
| Hugging Face `Brianferrell787/financial-news-multisource` | 2021–2023 | history news |
| Alpaca News API (free tier) | 2026-04-29 → today | live news |
| Wikimedia Pageviews API | 2021 → yesterday | public attention (replaces social media, which had no free ToS-compliant source) |

The two news windows are reported separately, and there is no news coverage from 2024 to April 2026.

## Repository layout

| Folder | Contents |
|---|---|
| `db/` | PostgreSQL migrations 001–008 (RAW, STAGE, DWH, ETL log) and SQL schema tests |
| `pipeline/` | Python package `mst_pipeline`: loaders, FinBERT sentiment, DWH load with data-quality checks, ML and analysis, Streamlit viewer, pytest suite |
| `nifi/` | NiFi Docker image, flow generator `build_flow.py` and the importable flow `mst_flow.json` |
| `docs/` | Phase 0 decisions, requirements, implementation notes, Power BI build guide |
| `powerbi/` | the Power BI report (`.pbix`) |

## Warehouse

The warehouse follows a RAW → STAGE → DWH layering, with `dwh` as a star schema:

| Fact | Grain |
|---|---|
| `fact_stock_price` | stock × trading day |
| `fact_news_sentiment` | article × company × sentiment model |
| `fact_daily_sentiment` | stock × trading session × source × model |
| `fact_daily_attention` | stock × UTC calendar day |
| `fact_prediction`, `fact_model_metric` | ML experiment outputs |

The dimensions are date, stock, source, news, sentiment model and ML model. The sentiment score is P(positive) − P(negative) from `ProsusAI/finbert` (pinned revision) on headlines. An article counts toward a session if it appeared before that session's 16:00 New York close.

## Running it

Requirements: Docker, Python 3.12 and Power BI Desktop (for the report).

1. **Configuration.** Copy `.env.example` to `.env` and fill in the values: `POSTGRES_PASSWORD`, the Alpaca keys, `HF_ACCESS_TOKEN`, the NiFi user and password, and optionally `WIKIMEDIA_USER_AGENT`. `.env` is git-ignored.
2. **Database.** Run `docker compose up -d`. This starts Postgres 16 and applies the migrations on first start (see `db/README.md`).
3. **Pipeline (manual).**
   ```
   py -3.12 -m venv pipeline\.venv
   pipeline\.venv\Scripts\python -m pip install -r pipeline\requirements.txt -r pipeline\requirements-nlp.txt
   cd pipeline
   python -m mst_pipeline prices      # then: alpaca, attention, hf, sentiment, dwh, ml, analysis
   python -m mst_pipeline daily       # prices -> alpaca -> attention -> sentiment -> dwh
   ```
   Exit codes are 0 for succeeded, 1 for partial and 2 for failed. Every run is logged in `etl.run`, and the data-quality results go to `etl.dq_check_result`. The steps and their options are listed in `pipeline/README.md`.
4. **Orchestration.** Run `docker compose --profile nifi up -d --build`, open https://localhost:8443/nifi and import `nifi/mst_flow.json`. The Daily chain runs at 23:30 New York time. See `nifi/README.md`.
5. **Reports.**
   - Streamlit viewer and decision board: `pipeline\.venv\Scripts\streamlit run pipeline\viewer_app.py`
   - Power BI: open the `.pbix` in `powerbi/` and refresh against the local database. The build steps are in `docs/powerbi-guide.md`.
6. **Tests.** Run `pipeline\.venv\Scripts\python -m pytest pipeline\tests`. The tests that need a database read `MST_TEST_ADMIN_URL` and are skipped without it. Run the SQL schema tests with `db/tests/schema_tests.sql`.

## Licences and limits

The news datasets and the FinBERT model are used for non-commercial coursework only, and the Wikimedia page-view data is CC0. Sentiment scores are model estimates, Alpaca timestamps are ingestion times, and the history news has day-level timestamps only.
