"""Load 2021-2023 history news from the Hugging Face dataset
Brianferrell787/financial-news-multisource into raw.hf_multisource_row and the
STAGE news tables.

Only rows dated inside the history window that a provider tag or a company
name pattern links to a tracked company are stored (candidates); relevance is
decided per pair by rule v1 and stored as a flag, so the rule can change later
without re-reading the dataset.

The dataset revision (commit hash) is resolved once per run and stored with
every RAW row, so row positions stay reproducible. Each file is committed on
its own and recorded in etl.hf_file_progress; a rerun skips finished files, so
an interrupted load resumes.

All HF rows are treated as day-level (session rule v1, rule 2), even where the
dataset stamps a time: fnspid_news is 97% exactly 00:00Z.

Run from the pipeline folder:  python -m mst_pipeline.hf_news [--subsets ...] [--max-files N]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Iterator, Protocol

import psycopg

from mst_pipeline.companies import company_links
from mst_pipeline.env import database_conninfo, load_env_file
from mst_pipeline.news_stage import (
    StageArticle, assign_pending_sessions, load_calendar, mark_duplicates, tracked_tickers, upsert_article,
    write_company_links,
)
from mst_pipeline.run_log import RunCounts, finish_run, quarantine, start_run
from mst_pipeline.text import normalize_title, normalize_url, url_domain

log = logging.getLogger(__name__)

REPO_ID = "Brianferrell787/financial-news-multisource"
# subset -> dwh.dim_source.source_code. Reddit subsets are excluded (Reddit terms).
SUBSETS = {
    "fnspid_news": "hf_fnspid_news",
    "yahoo_finance_felixdrinkall": "hf_yahoo_finance_felixdrinkall",
    "headlines_10sites_2007_2022": "hf_headlines_10sites_2007_2022",
    "sentarl_combined": "hf_sentarl_combined",
}
WINDOW_START = date(2021, 1, 1)
WINDOW_END = date(2024, 1, 1)  # exclusive
# extra_fields keys holding ticker tags (Phase 0). related_companies is left out
# on purpose: in yahoo_finance_felixdrinkall it lists sector peers, not subjects.
TICKER_KEYS = ("stocks", "stock", "stock_symbol", "ticker", "tickers", "symbol", "symbols",
               "mentioned_companies")
URL_KEYS = ("url", "link", "article_url")
PUBLISHER_KEYS = ("publisher", "source", "site", "domain")
LEAD_CHARS = 500


class ArticleRejected(ValueError):
    def __init__(self, reason_code: str, detail: str):
        super().__init__(f"{reason_code}: {detail}")
        self.reason_code = reason_code
        self.detail = detail


@dataclass(frozen=True)
class HfRow:
    row_index: int
    date_raw: str | None
    text: str | None
    extra_raw: str | None


class DatasetReader(Protocol):
    """The network boundary. Tests pass a fake."""

    def revision(self) -> str: ...
    def files(self, subset: str) -> list[str]: ...
    def date_bounds(self, subset: str, path: str) -> tuple[str | None, str | None, int]: ...
    def rows(self, subset: str, path: str) -> Iterator[HfRow]: ...


class HubReader:
    """Reads parquet files of the dataset through HfFileSystem at a fixed revision."""

    def __init__(self, token: str, revision: str | None = None):
        from huggingface_hub import HfApi, HfFileSystem

        self._fs = HfFileSystem(token=token)
        self._revision = revision or HfApi(token=token).dataset_info(REPO_ID).sha
        self._root = f"datasets/{REPO_ID}@{self._revision}"

    def revision(self) -> str:
        return self._revision

    def files(self, subset: str) -> list[str]:
        found = self._fs.glob(f"{self._root}/data/{subset}/**/*.parquet")
        return sorted(p.split(f"/data/{subset}/", 1)[1] for p in found)

    def _path(self, subset: str, path: str) -> str:
        return f"{self._root}/data/{subset}/{path}"

    def date_bounds(self, subset: str, path: str) -> tuple[str | None, str | None, int]:
        """(min date, max date, rows) from the parquet footer only; None when stats are missing."""
        import pyarrow.parquet as pq

        with self._fs.open(self._path(subset, path), "rb") as fh:
            meta = pq.ParquetFile(fh).metadata
        names = meta.schema.names
        if "date" not in names:
            return None, None, meta.num_rows
        col = names.index("date")
        lows, highs = [], []
        for i in range(meta.num_row_groups):
            stats = meta.row_group(i).column(col).statistics
            if stats is None or not stats.has_min_max:
                return None, None, meta.num_rows
            lows.append(str(stats.min))
            highs.append(str(stats.max))
        return min(lows), max(highs), meta.num_rows

    def rows(self, subset: str, path: str) -> Iterator[HfRow]:
        import pyarrow.compute as pc
        import pyarrow.parquet as pq

        with self._fs.open(self._path(subset, path), "rb") as fh:
            pf = pq.ParquetFile(fh)
            offset = 0
            for rg in range(pf.metadata.num_row_groups):
                # Read the date column first and fetch text only for rows in the window.
                dates = pf.read_row_group(rg, columns=["date"]).column("date")
                if not dates.type.equals("string"):
                    dates = pc.cast(dates, "string")
                keep = pc.and_(pc.greater_equal(dates, WINDOW_START.isoformat()),
                               pc.less(dates, WINDOW_END.isoformat()))
                keep = pc.fill_null(keep, True)  # unparseable/missing dates are checked row by row
                positions = pc.indices_nonzero(keep).to_pylist()
                if positions:
                    table = pf.read_row_group(rg, columns=["text", "extra_fields"])
                    # A row group's text can exceed 2 GB; take() on 32-bit-offset
                    # strings then fails ("offset overflow"), so use 64-bit offsets.
                    texts = _large(table.column("text")).take(positions).to_pylist()
                    extras = _large(table.column("extra_fields")).take(positions).to_pylist()
                    picked = dates.take(positions).to_pylist()
                    for pos, d, t, e in zip(positions, picked, texts, extras, strict=True):
                        yield HfRow(offset + pos, d, t, e)
                offset += pf.metadata.row_group(rg).num_rows


def _large(column):
    import pyarrow as pa

    return column.cast(pa.large_string()) if pa.types.is_string(column.type) else column


def _parse_day(raw) -> date | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip().replace("Z", "+00:00")
    try:
        value = datetime.fromisoformat(text)
    except ValueError:
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            return None
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc)
    return value.date()


def split_text(text: str) -> tuple[str, str | None]:
    """The dataset's text column is title, blank line, body."""
    title, _, body = text.strip().partition("\n\n")
    return " ".join(title.split()), (body.strip() or None)


def provider_tags(extra: dict, alias_map: dict[str, str]) -> set[str]:
    found: set[str] = set()
    for key in TICKER_KEYS:
        value = extra.get(key)
        if not value:
            continue
        items = value if isinstance(value, list) else str(value).replace(",", " ").replace(";", " ").split()
        for item in items:
            symbol = str(item.get("symbol", "") if isinstance(item, dict) else item).strip().upper().lstrip("$")
            if symbol in alias_map:
                found.add(alias_map[symbol])
    return found


def _first_str(extra: dict, keys: tuple[str, ...]) -> str | None:
    for key in keys:
        value = extra.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def published_day(date_raw, extra: dict) -> date:
    """Calendar date of the article. The dataset's `date` is UTC; `date_raw` is
    the original source value and can be a local date one day later (rows
    stamped 22:00Z). The later candidate is used, so an article is never
    assigned to a session before its real date (no look-ahead)."""
    utc_day = _parse_day(date_raw)
    if utc_day is None:
        raise ArticleRejected("bad_timestamp", f"date missing or unparseable: {date_raw!r}")
    raw_day = _parse_day(extra.get("date_raw"))
    if raw_day is not None and utc_day <= raw_day <= date.fromordinal(utc_day.toordinal() + 1):
        return raw_day
    return utc_day


def to_stage(subset: str, path: str, row: HfRow, title: str, body: str | None, extra: dict,
             raw_id: int, retrieved_at: datetime) -> StageArticle:
    day = published_day(row.date_raw, extra)
    url = _first_str(extra, URL_KEYS)
    return StageArticle(
        source_code=SUBSETS[subset], source_article_id=f"{subset}/{path}#{row.row_index}", url=url,
        url_normalized=normalize_url(url), publisher=_first_str(extra, PUBLISHER_KEYS) or url_domain(url),
        title=title, title_normalized=normalize_title(title), summary=None, body=body,
        source_time=None, source_time_kind=None, published_date=day, published_precision="day",
        provider_trading_date=_parse_day(extra.get("date_trading")), retrieved_at=retrieved_at,
        raw_hf_id=raw_id, has_encoding_damage="�" in (row.text or ""),
    )


def _insert_raw(conn, run_id: int, revision: str, subset: str, path: str, row: HfRow, retrieved_at: datetime) -> int:
    digest = hashlib.sha256(
        json.dumps([row.date_raw, row.text, row.extra_raw], ensure_ascii=False).encode("utf-8")).hexdigest()
    found = conn.execute(
        """INSERT INTO raw.hf_multisource_row
               (run_id, dataset_revision, subset, file_path, row_index, date_raw, text_raw,
                extra_fields_raw, payload_sha256, retrieved_at)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT ON CONSTRAINT hf_multisource_row_uq DO NOTHING
           RETURNING raw_id""",
        (run_id, revision, subset, path, row.row_index, row.date_raw, row.text, row.extra_raw, digest, retrieved_at),
    ).fetchone()
    if found:
        return found[0]
    return conn.execute(
        """SELECT raw_id FROM raw.hf_multisource_row
            WHERE dataset_revision = %s AND subset = %s AND file_path = %s AND row_index = %s""",
        (revision, subset, path, row.row_index),
    ).fetchone()[0]


def in_window(day: date | None) -> bool:
    return day is not None and WINDOW_START <= day < WINDOW_END


def load_file(conn, run_id: int, revision: str, subset: str, path: str, rows: Iterator[HfRow],
              tickers: dict[str, list[str]], retrieved_at: datetime) -> dict[str, int]:
    """Load one file's candidate rows. Returns per-file counts."""
    alias_map = {t: t for t in tickers} | {a: t for t, aliases in tickers.items() for a in aliases}
    tracked = list(tickers)
    stats = {"in_window": 0, "kept": 0, "rejected": 0, "written": 0, "no_extra": 0}
    for row in rows:
        try:
            extra = json.loads(row.extra_raw) if row.extra_raw else {}
            if not isinstance(extra, dict):
                raise ValueError("not an object")
        except ValueError:
            extra = {}
            stats["no_extra"] += 1
        title, body = split_text(row.text or "")
        links = company_links(title, (body or "")[:LEAD_CHARS], provider_tags(extra, alias_map), tracked)
        if not links:
            continue
        day = _parse_day(row.date_raw)
        if day is not None and not in_window(day):
            continue
        stats["in_window"] += 1
        raw_id = _insert_raw(conn, run_id, revision, subset, path, row, retrieved_at)
        try:
            if not title:
                raise ArticleRejected("missing_title", "text has no title line")
            record = to_stage(subset, path, row, title, body, extra, raw_id, retrieved_at)
        except ArticleRejected as exc:
            quarantine(conn, run_id, "stage.news_article", SUBSETS[subset], f"{subset}/{path}#{row.row_index}",
                       exc.reason_code, exc.detail,
                       {"date": row.date_raw, "title": title[:300], "raw_id": raw_id})
            stats["rejected"] += 1
            continue
        article_id, changed = upsert_article(conn, run_id, record)
        stats["kept"] += 1
        if changed:
            stats["written"] += 1
            write_company_links(conn, run_id, article_id, links)
    return stats


def _done_files(conn, revision: str, subset: str) -> set[str]:
    return {r[0] for r in conn.execute(
        "SELECT file_path FROM etl.hf_file_progress WHERE dataset_revision = %s AND subset = %s",
        (revision, subset)).fetchall()}


def run(conninfo: str, reader: DatasetReader, subsets: list[str], max_files: int | None = None) -> str:
    unknown = [s for s in subsets if s not in SUBSETS]
    if unknown:
        raise SystemExit(f"Unknown subsets {unknown}; supported: {list(SUBSETS)}")
    revision = reader.revision()
    run_id = start_run(conninfo, "news", "hf_extract_load_stage", "hf_multisource",
                       {"dataset": REPO_ID, "revision": revision, "subsets": subsets,
                        "window": [WINDOW_START.isoformat(), WINDOW_END.isoformat()], "max_files": max_files})
    counts = RunCounts()
    files_done = 0
    duplicates = 0
    try:
        # Autocommit, so each conn.transaction() below is a real per-file commit.
        with psycopg.connect(conninfo, autocommit=True) as conn:
            tickers = tracked_tickers(conn)
            for subset in subsets:
                done = _done_files(conn, revision, subset)
                for path in reader.files(subset):
                    if path in done:
                        continue
                    if max_files is not None and files_done >= max_files:
                        break
                    lo, hi, n_rows = reader.date_bounds(subset, path)
                    skip = (hi is not None and hi[:10] < WINDOW_START.isoformat()) or \
                           (lo is not None and lo[:10] >= WINDOW_END.isoformat())
                    retrieved_at = datetime.now(timezone.utc)
                    with conn.transaction():
                        first_id = conn.execute(
                            "SELECT coalesce(max(article_id), 0) + 1 FROM stage.news_article").fetchone()[0]
                        stats = {"in_window": 0, "kept": 0, "rejected": 0, "written": 0, "no_extra": 0}
                        if not skip:
                            stats = load_file(conn, run_id, revision, subset, path, reader.rows(subset, path), tickers,
                                              retrieved_at)
                            duplicates += mark_duplicates(conn, run_id, first_id)
                        conn.execute(
                            """INSERT INTO etl.hf_file_progress
                                   (dataset_revision, subset, file_path, run_id, rows_in_file, rows_in_window,
                                    rows_kept, rows_rejected)
                               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
                            (revision, subset, path, run_id, n_rows, stats["in_window"], stats["kept"],
                             stats["rejected"]),
                        )
                    files_done += 1
                    counts.read += stats["in_window"]
                    counts.written += stats["written"]
                    counts.rejected += stats["rejected"]
                    if stats["no_extra"]:
                        counts.warnings.append(
                            f"{subset}/{path}: {stats['no_extra']} rows with unreadable extra_fields")
                    log.info("%s/%s: %s candidates, %s kept, %s rejected%s", subset, path, stats["in_window"],
                             stats["kept"], stats["rejected"], " (skipped by date bounds)" if skip else "")
            with conn.transaction():
                assigned = assign_pending_sessions(conn, load_calendar(conn))
    except Exception as exc:
        finish_run(conninfo, run_id, "failed", counts, f"{type(exc).__name__}: {exc}")
        raise
    counts.warnings.append(f"{files_done} files, {duplicates} duplicates flagged, {assigned} sessions assigned")
    status = "partial" if counts.rejected else "succeeded"
    error = f"{counts.rejected} rows quarantined in etl.rejected_record" if counts.rejected else None
    finish_run(conninfo, run_id, status, counts, error)
    log.info("run %s %s: candidates %s, written %s, rejected %s; %s", run_id, status, counts.read,
             counts.written, counts.rejected, counts.warnings[-1])
    return status


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--subsets", nargs="*", default=list(SUBSETS))
    parser.add_argument("--max-files", type=int, help="stop after this many new files (for a trial run)")
    parser.add_argument("--revision", help="dataset commit hash; default: the current one")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    load_env_file()
    token = os.environ.get("HF_ACCESS_TOKEN") or os.environ.get("HF_TOKEN")
    if not token:
        raise SystemExit("Set HF_ACCESS_TOKEN in .env (a Hugging Face read token with access to the dataset)")
    status = run(database_conninfo(), HubReader(token, args.revision), args.subsets, args.max_files)
    raise SystemExit(0 if status == "succeeded" else 1)


if __name__ == "__main__":
    main()
