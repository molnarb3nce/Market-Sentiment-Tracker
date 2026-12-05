"""Load Alpaca news into raw.alpaca_news_article and the STAGE news tables.

Incremental: by default starts one day before the newest Alpaca article already
in STAGE (the overlap catches late arrivals), or at 2026-04-29, the start of the
free plan's history (measured in Phase 0). Alphabet is tagged GOOG by Alpaca,
so each ticker is queried together with its aliases from dwh.dim_stock.

Run from the pipeline folder:  python -m mst_pipeline.alpaca [--start ...] [--end ...]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone

import psycopg
import requests

from mst_pipeline.companies import company_links
from mst_pipeline.env import database_conninfo, load_env_file
from mst_pipeline.news_stage import (
    StageArticle, assign_pending_sessions, load_calendar, mark_duplicates, tracked_tickers, upsert_article,
    write_company_links,
)
from mst_pipeline.run_log import RunCounts, finish_run, quarantine, start_run
from mst_pipeline.text import normalize_title, normalize_url, url_domain

log = logging.getLogger(__name__)

SOURCE_CODE = "alpaca_news"
API_URL = "https://data.alpaca.markets/v1beta1/news"
HISTORY_START = datetime(2026, 4, 29, tzinfo=timezone.utc)
PAGE_SIZE = 50
PAUSE_SECONDS = 0.35  # well under the free plan's 200 requests/minute
OVERLAP = timedelta(days=1)


class ArticleRejected(ValueError):
    def __init__(self, reason_code: str, detail: str):
        super().__init__(f"{reason_code}: {detail}")
        self.reason_code = reason_code
        self.detail = detail


def make_fetcher():
    """The network boundary: returns fetch(params) -> parsed JSON page."""
    key_id = os.environ.get("APCA_API_KEY_ID")
    secret = os.environ.get("APCA_API_SECRET_KEY")
    if not key_id or not secret:
        raise RuntimeError("Set APCA_API_KEY_ID and APCA_API_SECRET_KEY in .env")
    session = requests.Session()
    session.headers.update({"APCA-API-KEY-ID": key_id, "APCA-API-SECRET-KEY": secret})

    def fetch(params: dict) -> dict:
        for attempt in range(4):
            resp = session.get(API_URL, params=params, timeout=60)
            if resp.status_code == 429:
                wait = 2 ** attempt * 5
                log.warning("Alpaca rate limit, waiting %s s", wait)
                time.sleep(wait)
                continue
            if resp.status_code != 200:
                raise RuntimeError(f"Alpaca HTTP {resp.status_code}: {resp.text[:300]}")
            time.sleep(PAUSE_SECONDS)
            return resp.json()
        raise RuntimeError("Alpaca rate limit persisted after 4 attempts")

    return fetch


def fetch_articles(fetch, symbols: list[str], start: datetime, end: datetime) -> list[dict]:
    """All articles for the symbols in [start, end), following page tokens."""
    articles, token = [], None
    while True:
        params = {"symbols": ",".join(symbols), "start": start.isoformat(), "end": end.isoformat(),
                  "limit": PAGE_SIZE, "sort": "asc"}
        if token:
            params["page_token"] = token
        page = fetch(params)
        if not isinstance(page, dict) or not isinstance(page.get("news"), list):
            raise RuntimeError(f"unexpected Alpaca response shape: {str(page)[:200]}")
        articles.extend(page["news"])
        token = page.get("next_page_token")
        if not token:
            return articles


def parse_time(raw) -> datetime:
    if not isinstance(raw, str) or not raw.strip():
        raise ArticleRejected("bad_timestamp", f"created_at missing or not a string: {raw!r}")
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        value = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ArticleRejected("bad_timestamp", f"cannot parse created_at {raw!r}") from exc
    if value.tzinfo is None:
        raise ArticleRejected("bad_timestamp", f"created_at has no timezone: {raw!r}")
    return value.astimezone(timezone.utc)


def to_stage(art: dict, raw_id: int, retrieved_at: datetime, alias_map: dict[str, str]) -> tuple[StageArticle, set[str]]:
    """Validate one Alpaca article; return the stage record and its tracked provider tickers."""
    article_id = art.get("id")
    if isinstance(article_id, bool) or not isinstance(article_id, int):
        raise ArticleRejected("missing_id", f"id is not an integer: {article_id!r}")
    headline = art.get("headline")
    if not isinstance(headline, str) or not headline.strip():
        raise ArticleRejected("missing_title", "headline is empty")
    created = parse_time(art.get("created_at"))
    symbols = art.get("symbols")
    if not isinstance(symbols, list):
        raise ArticleRejected("bad_symbols", f"symbols is not a list: {symbols!r}")
    provider = {alias_map[s.upper()] for s in symbols if isinstance(s, str) and s.upper() in alias_map}
    url = art.get("url") if isinstance(art.get("url"), str) else None
    summary = (art.get("summary") or "").strip() or None
    content = (art.get("content") or "").strip() or None
    record = StageArticle(
        source_code=SOURCE_CODE, source_article_id=str(article_id), url=url, url_normalized=normalize_url(url),
        publisher=url_domain(url), title=headline.strip(), title_normalized=normalize_title(headline),
        summary=summary, body=content, source_time=created, source_time_kind="provider_ingestion",
        published_date=created.date(), published_precision="second", provider_trading_date=None,
        retrieved_at=retrieved_at, raw_alpaca_id=raw_id,
    )
    return record, provider


def _insert_raw(conn, run_id: int, art: dict, request_symbol: str, retrieved_at: datetime) -> int | None:
    article_id = art.get("id")
    if isinstance(article_id, bool) or not isinstance(article_id, int):
        return None
    payload = json.dumps(art, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    row = conn.execute(
        """INSERT INTO raw.alpaca_news_article
               (run_id, alpaca_article_id, request_symbol, payload, payload_sha256, retrieved_at)
           VALUES (%s, %s, %s, %s, %s, %s)
           ON CONFLICT ON CONSTRAINT alpaca_news_article_version_uq DO NOTHING
           RETURNING raw_id""",
        (run_id, article_id, request_symbol, payload, digest, retrieved_at),
    ).fetchone()
    if row:
        return row[0]
    return conn.execute(
        "SELECT raw_id FROM raw.alpaca_news_article WHERE alpaca_article_id = %s AND payload_sha256 = %s",
        (article_id, digest),
    ).fetchone()[0]


def default_start(conn) -> datetime:
    latest = conn.execute(
        "SELECT max(source_time) FROM stage.news_article WHERE source_code = %s", (SOURCE_CODE,)
    ).fetchone()[0]
    return max(HISTORY_START, latest - OVERLAP) if latest else HISTORY_START


def load_articles(conn, run_id: int, fetched: list[tuple[str, dict]], tickers: dict[str, list[str]],
                  retrieved_at: datetime) -> RunCounts:
    alias_map = {t: t for t in tickers} | {a: t for t, aliases in tickers.items() for a in aliases}
    tracked = list(tickers)
    counts = RunCounts(read=len(fetched))
    for request_symbol, art in fetched:
        raw_id = _insert_raw(conn, run_id, art, request_symbol, retrieved_at)
        try:
            if raw_id is None:
                raise ArticleRejected("missing_id", f"id is not an integer: {art.get('id')!r}")
            record, provider = to_stage(art, raw_id, retrieved_at, alias_map)
        except ArticleRejected as exc:
            quarantine(conn, run_id, "stage.news_article", SOURCE_CODE, f"id={art.get('id')!r} raw_id={raw_id}",
                       exc.reason_code, exc.detail, art)
            counts.rejected += 1
            continue
        article_id, changed = upsert_article(conn, run_id, record)
        if changed:
            counts.written += 1
            links = company_links(record.title, record.summary or record.body, provider, tracked)
            write_company_links(conn, run_id, article_id, links)
            if not links:
                counts.warnings.append(f"article {record.source_article_id} matched no tracked company")
    return counts


def run(conninfo: str, start: datetime | None, end: datetime | None, only: list[str] | None = None,
        fetch=None) -> str:
    with psycopg.connect(conninfo) as conn:
        tickers = tracked_tickers(conn)
        start = start or default_start(conn)
    if only:
        unknown = sorted(set(only) - set(tickers))
        if unknown:
            raise SystemExit(f"Unknown tickers {unknown}; configured: {list(tickers)}")
    end = end or datetime.now(timezone.utc)
    query = {t: [t, *a] for t, a in tickers.items() if not only or t in only}

    run_id = start_run(conninfo, "news", "alpaca_extract_load_stage", SOURCE_CODE,
                       {"start": start.isoformat(), "end": end.isoformat(), "symbols": query})
    counts = RunCounts()
    try:
        fetch = fetch or make_fetcher()
        retrieved_at = datetime.now(timezone.utc)
        fetched, seen = [], set()
        for ticker, symbols in query.items():
            for art in fetch_articles(fetch, symbols, start, end):
                key = art.get("id")
                if key in seen:
                    continue
                seen.add(key)
                fetched.append((ticker, art))
        with psycopg.connect(conninfo) as conn, conn.transaction():
            counts = load_articles(conn, run_id, fetched, tickers, retrieved_at)
            duplicates = mark_duplicates(conn, run_id)
            assigned = assign_pending_sessions(conn, load_calendar(conn))
    except Exception as exc:
        finish_run(conninfo, run_id, "failed", counts, f"{type(exc).__name__}: {exc}")
        raise

    counts.warnings.append(f"{duplicates} duplicates flagged, {assigned} sessions assigned")
    status = "partial" if counts.rejected else "succeeded"
    error = f"{counts.rejected} articles quarantined in etl.rejected_record" if counts.rejected else None
    finish_run(conninfo, run_id, status, counts, error)
    log.info("run %s %s: read %s, written %s, rejected %s; %s", run_id, status, counts.read,
             counts.written, counts.rejected, counts.warnings[-1])
    return status


def _utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", type=_utc, help="ISO date/time, UTC if no offset; default incremental")
    parser.add_argument("--end", type=_utc, help="exclusive; default now")
    parser.add_argument("--tickers", nargs="*", help="subset of dwh.dim_stock tickers")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    load_env_file()
    status = run(database_conninfo(), args.start, args.end, args.tickers)
    raise SystemExit(0 if status == "succeeded" else 1)


if __name__ == "__main__":
    main()
