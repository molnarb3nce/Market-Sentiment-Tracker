"""Load daily Wikipedia page views per company (public-attention signal) into
raw.wikimedia_pageview_response and stage.wikipedia_pageviews_daily.

Source: Wikimedia Pageviews REST API, English Wikipedia, all access methods,
agent "user" (bots and spiders excluded by Wikimedia). Free and keyless; the
API asks for a descriptive User-Agent (override with WIKIMEDIA_USER_AGENT).

For each stock the article title in dwh.dim_stock.wikipedia_title is resolved
through the MediaWiki API (a renamed article is followed to its current title),
and views are fetched for the article and for the redirects listed in
dwh.dim_stock.wikipedia_redirects: Wikimedia records a view under the title
that was requested, so after a rename the old title keeps collecting views
(Facebook, Inc. -> Meta Platforms in 2021). The list is hand-checked: former
names and spelling variants of the company only. Busy redirects that are not
the company (a motto, a logo, a person) are left out. A listed title that no
longer redirects to the article is skipped and reported in the run log.

Incremental: starts a week before the newest stored day (late data and
corrections are re-read), or at 2021-01-01 the first time; ends yesterday (UTC),
because today's counts are incomplete. Redirects created later only get views
from their first run on; rerun with --start 2021-01-01 to backfill them.

Run from the pipeline folder:  python -m mst_pipeline.wikipedia [--start ...] [--end ...]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from urllib.parse import quote

import psycopg
import requests

from mst_pipeline.env import database_conninfo, load_env_file
from mst_pipeline.run_log import RunCounts, finish_run, quarantine, start_run

log = logging.getLogger(__name__)

SOURCE_CODE = "wikimedia_pageviews"
PAGEVIEWS_URL = ("https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/"
                 "all-access/user/{title}/daily/{start}/{end}")
MEDIAWIKI_URL = "https://en.wikipedia.org/w/api.php"
HISTORY_START = date(2021, 1, 1)
OVERLAP = timedelta(days=7)
PAUSE_SECONDS = 1.0  # Wikimedia throttles clients that send bursts (measured 2026-12-10: HTTP 429 at 20/s)
MAX_ATTEMPTS = 6
DEFAULT_USER_AGENT = "MarketSentimentTracker/1.0 (university BI coursework; non-commercial) python-requests"


class ItemRejected(ValueError):
    def __init__(self, reason_code: str, detail: str):
        super().__init__(f"{reason_code}: {detail}")
        self.reason_code = reason_code
        self.detail = detail


@dataclass(frozen=True)
class Titles:
    canonical: str
    redirects: tuple[str, ...]

    def all(self) -> list[tuple[str, str]]:
        return [(self.canonical, "canonical"), *((t, "redirect") for t in self.redirects)]


class WikimediaClient:
    """The network boundary. Tests replace it with a fake that has the same two methods."""

    def __init__(self, user_agent: str | None = None):
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": user_agent or os.environ.get("WIKIMEDIA_USER_AGENT")
                                     or DEFAULT_USER_AGENT})

    def _get(self, url: str, params: dict | None = None) -> requests.Response:
        for attempt in range(MAX_ATTEMPTS):
            resp = self.session.get(url, params=params, timeout=60)
            if resp.status_code in (429, 500, 502, 503, 504):
                retry_after = resp.headers.get("Retry-After", "")
                wait = int(retry_after) if retry_after.isdigit() else min(2 ** attempt * 10, 300)
                log.warning("Wikimedia HTTP %s, waiting %s s", resp.status_code, wait)
                time.sleep(wait)
                continue
            time.sleep(PAUSE_SECONDS)
            return resp
        raise RuntimeError(f"Wikimedia HTTP {resp.status_code} persisted after {MAX_ATTEMPTS} attempts: {url}")

    def resolve(self, title: str) -> dict:
        """MediaWiki query for the title, following a redirect, with all redirects to it.
        Returns the merged response (continuation pages joined)."""
        params = {"action": "query", "format": "json", "formatversion": "2", "titles": title,
                  "redirects": "1", "prop": "redirects", "rdprop": "title", "rdnamespace": "0",
                  "rdlimit": "max"}
        merged: dict = {"redirects_followed": [], "pages": []}
        while True:
            resp = self._get(MEDIAWIKI_URL, params)
            if resp.status_code != 200:
                raise RuntimeError(f"MediaWiki HTTP {resp.status_code}: {resp.text[:300]}")
            body = resp.json()
            query = body.get("query", {})
            merged["redirects_followed"].extend(query.get("redirects", []))
            for page in query.get("pages", []):
                existing = next((p for p in merged["pages"] if p.get("title") == page.get("title")), None)
                if existing is None:
                    merged["pages"].append(page)
                else:
                    existing.setdefault("redirects", []).extend(page.get("redirects", []))
            if "continue" not in body:
                return merged
            params = {**params, **body["continue"]}

    def pageviews(self, title: str, start: date, end: date) -> tuple[int, dict]:
        """(HTTP status, JSON body) for one title and an inclusive day range.
        404 is a normal answer: no views recorded for the title in the range."""
        url = PAGEVIEWS_URL.format(title=quote(title.replace(" ", "_"), safe=""),
                                   start=start.strftime("%Y%m%d"), end=end.strftime("%Y%m%d"))
        resp = self._get(url)
        if resp.status_code not in (200, 404):
            raise RuntimeError(f"Pageviews HTTP {resp.status_code} for {title!r}: {resp.text[:300]}")
        try:
            body = resp.json()
        except ValueError as exc:
            raise RuntimeError(f"Pageviews returned non-JSON for {title!r}: {resp.text[:200]}") from exc
        return resp.status_code, body


def parse_titles(response: dict, configured: str) -> Titles:
    """Current article title and its redirects from a resolve() response."""
    pages = response.get("pages")
    if not isinstance(pages, list) or len(pages) != 1:
        raise RuntimeError(f"expected one page for {configured!r}, got {str(pages)[:200]}")
    page = pages[0]
    if page.get("missing") or page.get("invalid") or not page.get("title"):
        raise RuntimeError(f"Wikipedia article {configured!r} does not exist")
    canonical = page["title"]
    redirects = sorted({r["title"] for r in page.get("redirects", [])
                        if isinstance(r, dict) and r.get("title") and r["title"] != canonical})
    return Titles(canonical, tuple(redirects))


def parse_item(item, expected_title: str) -> tuple[date, int]:
    """(UTC view date, views) from one Pageviews item, or raise ItemRejected."""
    if not isinstance(item, dict):
        raise ItemRejected("bad_item", f"item is not an object: {item!r}")
    article = item.get("article")
    if article is not None and article.replace("_", " ") != expected_title.replace("_", " "):
        raise ItemRejected("wrong_article", f"item is for {article!r}, requested {expected_title!r}")
    stamp = item.get("timestamp")
    if not isinstance(stamp, str) or len(stamp) != 10 or not stamp.isdigit():
        raise ItemRejected("bad_timestamp", f"timestamp is not YYYYMMDDHH: {stamp!r}")
    try:
        day = datetime.strptime(stamp[:8], "%Y%m%d").date()
    except ValueError as exc:
        raise ItemRejected("bad_timestamp", f"cannot parse timestamp {stamp!r}") from exc
    views = item.get("views")
    if isinstance(views, bool) or not isinstance(views, int) or views < 0:
        raise ItemRejected("bad_views", f"views is not a non-negative integer: {views!r}")
    return day, views


def _sha(payload: dict) -> str:
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def _insert_raw(conn, run_id: int, ticker: str, title: str, start: date, end: date, status: int,
                payload: dict, retrieved_at: datetime) -> int:
    digest = _sha(payload)
    row = conn.execute(
        """INSERT INTO raw.wikimedia_pageview_response
               (run_id, ticker, article_title, request_start, request_end, http_status, payload, payload_sha256,
                retrieved_at)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT ON CONSTRAINT wikimedia_pageview_response_version_uq DO NOTHING
           RETURNING raw_id""",
        (run_id, ticker, title, start, end, status, json.dumps(payload), digest, retrieved_at),
    ).fetchone()
    if row:
        return row[0]
    return conn.execute(
        """SELECT raw_id FROM raw.wikimedia_pageview_response
            WHERE article_title = %s AND request_start = %s AND request_end = %s AND payload_sha256 = %s""",
        (title, start, end, digest),
    ).fetchone()[0]


def load_response(conn, run_id: int, ticker: str, title: str, role: str, start: date, end: date,
                  status: int, payload: dict, retrieved_at: datetime, counts: RunCounts) -> None:
    """RAW row for the response, then one STAGE upsert per valid day."""
    raw_id = _insert_raw(conn, run_id, ticker, title, start, end, status, payload, retrieved_at)
    if status == 404:
        return
    items = payload.get("items")
    if not isinstance(items, list):
        quarantine(conn, run_id, "stage.wikipedia_pageviews_daily", SOURCE_CODE, f"{title} raw_id={raw_id}",
                   "bad_response", "response has no items list", payload)
        counts.rejected += 1
        return
    for item in items:
        counts.read += 1
        try:
            day, views = parse_item(item, title)
            if not start <= day <= end:
                raise ItemRejected("outside_range", f"{day} outside requested {start}..{end}")
        except ItemRejected as exc:
            quarantine(conn, run_id, "stage.wikipedia_pageviews_daily", SOURCE_CODE, f"{title} raw_id={raw_id}",
                       exc.reason_code, exc.detail, item if isinstance(item, dict) else {"item": repr(item)})
            counts.rejected += 1
            continue
        changed = conn.execute(
            """INSERT INTO stage.wikipedia_pageviews_daily AS s
                   (ticker, article_title, view_date, views, title_role, raw_id, run_id)
               VALUES (%s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (ticker, article_title, view_date) DO UPDATE
                  SET views = EXCLUDED.views, title_role = EXCLUDED.title_role, raw_id = EXCLUDED.raw_id,
                      run_id = EXCLUDED.run_id, loaded_at = now()
                WHERE (s.views, s.title_role) IS DISTINCT FROM (EXCLUDED.views, EXCLUDED.title_role)
               RETURNING 1""",
            (ticker, title, day, views, role, raw_id, run_id),
        ).fetchone()
        if changed:
            counts.written += 1


def configured_titles(conn) -> dict[str, tuple[str, list[str]]]:
    """ticker -> (article title, hand-checked redirect titles)."""
    rows = conn.execute(
        "SELECT ticker, wikipedia_title, wikipedia_redirects FROM dwh.dim_stock ORDER BY ticker").fetchall()
    if not rows:
        raise RuntimeError("dwh.dim_stock is empty: apply db/migrations first")
    missing = [t for t, title, _ in rows if not title]
    if missing:
        raise RuntimeError(f"dwh.dim_stock.wikipedia_title is empty for {missing}")
    return {t: (title, list(redirects)) for t, title, redirects in rows}


def keep_listed(found: Titles, listed: list[str]) -> tuple[Titles, list[str]]:
    """The listed redirects that still redirect to the article, and those that do not."""
    actual = set(found.redirects)
    kept = tuple(r for r in listed if r in actual)
    return Titles(found.canonical, kept), [r for r in listed if r not in actual]


def default_start(conn) -> date:
    newest = conn.execute("SELECT max(view_date) FROM stage.wikipedia_pageviews_daily").fetchone()[0]
    return max(HISTORY_START, newest - OVERLAP) if newest else HISTORY_START


def run(conninfo: str, start: date | None, end: date | None, only: list[str] | None = None,
        client=None) -> str:
    """Execute one page-view load and return its final status."""
    with psycopg.connect(conninfo) as conn:
        titles = configured_titles(conn)
        start = start or default_start(conn)
    if only:
        unknown = sorted(set(only) - set(titles))
        if unknown:
            raise SystemExit(f"Unknown tickers {unknown}; configured: {sorted(titles)}")
        titles = {t: v for t, v in titles.items() if t in only}
    end = end or (datetime.now(timezone.utc).date() - timedelta(days=1))
    if end < start:
        raise SystemExit(f"end {end} is before start {start}")

    run_id = start_run(conninfo, "attention", "extract_load_stage", SOURCE_CODE,
                       {"start": start.isoformat(), "end": end.isoformat(), "tickers": sorted(titles)})
    counts, problems, resolved = RunCounts(), [], {}
    try:
        client = client or WikimediaClient()
        with psycopg.connect(conninfo) as conn:
            for ticker, (configured, listed) in titles.items():
                try:
                    found = parse_titles(client.resolve(configured), configured)
                except RuntimeError as exc:
                    problems.append(f"{ticker}: {exc}")
                    log.error("%s: %s", ticker, exc)
                    continue
                found, not_redirects = keep_listed(found, listed)
                resolved[ticker] = {"canonical": found.canonical, "redirects": list(found.redirects)}
                if not_redirects:
                    counts.warnings.append(f"{ticker}: listed titles no longer redirect to "
                                           f"{found.canonical!r}, skipped: {not_redirects}")
                if found.canonical != configured:
                    counts.warnings.append(f"{ticker}: {configured!r} now redirects to {found.canonical!r}")
                retrieved_at = datetime.now(timezone.utc)
                # One transaction per stock: a later failure keeps the stocks already loaded.
                with conn.transaction():
                    for title, role in found.all():
                        try:
                            status, payload = client.pageviews(title, start, end)
                        except RuntimeError as exc:
                            problems.append(f"{ticker} {title!r}: {exc}")
                            log.error("%s %r: %s", ticker, title, exc)
                            continue
                        load_response(conn, run_id, ticker, title, role, start, end, status, payload,
                                      retrieved_at, counts)
                log.info("%s: %s + %s redirects loaded", ticker, found.canonical, len(found.redirects))
    except Exception as exc:
        finish_run(conninfo, run_id, "failed", counts, f"{type(exc).__name__}: {exc}")
        raise

    counts.warnings.append(f"titles: {json.dumps(resolved, sort_keys=True)}")
    if counts.rejected:
        problems.append(f"{counts.rejected} items quarantined in etl.rejected_record")
    status = "partial" if problems else "succeeded"
    finish_run(conninfo, run_id, status, counts, "; ".join(problems)[:2000] or None)
    log.info("run %s %s: read %s, written %s, rejected %s%s", run_id, status, counts.read, counts.written,
             counts.rejected, f" ({'; '.join(problems)})" if problems else "")
    return status


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", type=date.fromisoformat, default=None,
                        help="first UTC day (default: a week before the newest stored day, or 2021-01-01)")
    parser.add_argument("--end", type=date.fromisoformat, default=None, help="last UTC day, inclusive; default yesterday")
    parser.add_argument("--tickers", nargs="*", help="subset of dwh.dim_stock tickers")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    load_env_file()
    status = run(database_conninfo(), args.start, args.end, args.tickers)
    raise SystemExit(0 if status == "succeeded" else 1)


if __name__ == "__main__":
    main()
