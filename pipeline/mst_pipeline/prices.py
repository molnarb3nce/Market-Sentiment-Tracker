"""Load daily prices from yfinance into raw.yfinance_price_bar and stage.stock_price_daily.

Every run reloads the whole window (default 2021-01-01 to today). Adjusted close
changes retroactively after each dividend or split, so an incremental load would
leave stale history; the full window is only ~15k rows. RAW keeps a new version
only when a bar's content changed, and STAGE rows are updated only when a value
differs.

Run from the pipeline folder:  python -m mst_pipeline.prices [--start YYYY-MM-DD]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import math
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import pandas as pd
import psycopg

from mst_pipeline.env import database_conninfo, load_env_file
from mst_pipeline.run_log import RunCounts, finish_run, quarantine, start_run

log = logging.getLogger(__name__)

SOURCE_CODE = "yfinance"
NEW_YORK = ZoneInfo("America/New_York")
PRICE_FIELDS = ("Open", "High", "Low", "Close", "Adj Close")
REQUIRED_FIELDS = (*PRICE_FIELDS, "Volume")
SIX_PLACES = Decimal("0.000001")


@dataclass(frozen=True)
class RawBar:
    ticker: str
    bar_date_raw: str
    payload: dict

    @property
    def sha256(self) -> str:
        canonical = json.dumps(self.payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class PriceRow:
    ticker: str
    trade_date: date
    open_price: Decimal
    high_price: Decimal
    low_price: Decimal
    close_price: Decimal
    adj_close_price: Decimal
    volume: int
    dividend: Decimal
    split_ratio: Decimal


class BarRejected(ValueError):
    def __init__(self, reason_code: str, detail: str):
        super().__init__(f"{reason_code}: {detail}")
        self.reason_code = reason_code
        self.detail = detail


def fetch_prices(tickers: list[str], start: str, end: str | None) -> pd.DataFrame:
    """The only network call. auto_adjust=False keeps both Close and Adj Close."""
    import yfinance as yf

    return yf.download(
        tickers, start=start, end=end, interval="1d", auto_adjust=False,
        actions=True, group_by="ticker", progress=False, threads=False,
    )


def _json_value(value):
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if hasattr(value, "item"):  # numpy scalar
        value = value.item()
        if isinstance(value, float) and math.isnan(value):
            return None
    return value


def frame_to_raw_bars(frame: pd.DataFrame, tickers: list[str]) -> tuple[list[RawBar], list[str]]:
    """Split the yfinance frame into one RawBar per ticker and day.

    Returns the bars and the tickers that were requested but are absent or empty.
    Rows where every field is missing are padding from the multi-ticker download
    (another ticker traded that day), not data, and are skipped.
    """
    if frame is None or frame.empty:
        return [], list(tickers)
    if not isinstance(frame.columns, pd.MultiIndex):
        if len(tickers) != 1:
            raise ValueError("expected per-ticker column groups for a multi-ticker download")
        frame = pd.concat({tickers[0]: frame}, axis=1)
    present = set(frame.columns.get_level_values(0))
    bars: list[RawBar] = []
    missing: list[str] = []
    for ticker in tickers:
        if ticker not in present:
            missing.append(ticker)
            continue
        part = frame[ticker].dropna(how="all")
        if part.empty:
            missing.append(ticker)
            continue
        for index_value, row in part.iterrows():
            payload = {str(col): _json_value(row[col]) for col in part.columns}
            bars.append(RawBar(ticker=ticker, bar_date_raw=str(index_value), payload=payload))
    return bars, missing


def _session_date(bar_date_raw: str) -> date:
    stamp = pd.Timestamp(bar_date_raw)
    if stamp.tzinfo is not None:
        stamp = stamp.tz_convert(NEW_YORK)
    return stamp.date()


def _decimal(value, field_name: str) -> Decimal:
    if value is None:
        raise BarRejected("missing_value", f"{field_name} is missing")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise BarRejected("bad_type", f"{field_name} is not a number: {value!r}")
    if not math.isfinite(value):
        raise BarRejected("bad_value", f"{field_name} is not finite: {value!r}")
    return Decimal(repr(float(value))).quantize(SIX_PLACES)


def validate_bar(bar: RawBar) -> tuple[PriceRow, list[str]]:
    """Turn a raw bar into a stage row, or raise BarRejected.

    Returns warnings for suspicious but possible values (open/close outside the
    day's range), which are loaded and reported rather than dropped.
    """
    p = bar.payload
    for name in REQUIRED_FIELDS:
        if p.get(name) is None:
            raise BarRejected("missing_value", f"{name} is missing")
    try:
        trade_date = _session_date(bar.bar_date_raw)
    except (ValueError, TypeError) as exc:
        raise BarRejected("bad_date", f"cannot parse date {bar.bar_date_raw!r}: {exc}") from exc

    prices = {name: _decimal(p[name], name) for name in PRICE_FIELDS}
    for name, value in prices.items():
        if value <= 0:
            raise BarRejected("non_positive_price", f"{name} = {value}")
    if prices["High"] < prices["Low"]:
        raise BarRejected("high_below_low", f"High {prices['High']} < Low {prices['Low']}")

    volume_value = p["Volume"]
    if isinstance(volume_value, bool) or not isinstance(volume_value, (int, float)) \
            or not math.isfinite(volume_value) or volume_value != int(volume_value):
        raise BarRejected("bad_volume", f"Volume is not a whole number: {volume_value!r}")
    if volume_value < 0:
        raise BarRejected("bad_volume", f"Volume is negative: {volume_value!r}")

    dividend = _decimal(p.get("Dividends") or 0.0, "Dividends")
    split_ratio = _decimal(p.get("Stock Splits") or 0.0, "Stock Splits")
    if dividend < 0 or split_ratio < 0:
        raise BarRejected("bad_value", f"negative dividend or split ({dividend}, {split_ratio})")

    warnings = []
    for name in ("Open", "Close"):
        if not prices["Low"] <= prices[name] <= prices["High"]:
            warnings.append(f"{bar.ticker} {trade_date}: {name} {prices[name]} outside "
                            f"[{prices['Low']}, {prices['High']}]")

    row = PriceRow(
        ticker=bar.ticker, trade_date=trade_date,
        open_price=prices["Open"], high_price=prices["High"], low_price=prices["Low"],
        close_price=prices["Close"], adj_close_price=prices["Adj Close"],
        volume=int(volume_value), dividend=dividend, split_ratio=split_ratio,
    )
    return row, warnings


def _insert_raw(conn: psycopg.Connection, run_id: int, bar: RawBar, retrieved_at: datetime) -> int:
    """Insert the bar unless identical content is already stored; return its raw_id either way."""
    digest = bar.sha256
    row = conn.execute(
        """INSERT INTO raw.yfinance_price_bar (run_id, ticker, bar_date_raw, payload, payload_sha256, retrieved_at)
           VALUES (%s, %s, %s, %s, %s, %s)
           ON CONFLICT ON CONSTRAINT yfinance_price_bar_version_uq DO NOTHING
           RETURNING raw_id""",
        (run_id, bar.ticker, bar.bar_date_raw, json.dumps(bar.payload), digest, retrieved_at),
    ).fetchone()
    if row:
        return row[0]
    return conn.execute(
        """SELECT raw_id FROM raw.yfinance_price_bar
            WHERE ticker = %s AND bar_date_raw = %s AND payload_sha256 = %s""",
        (bar.ticker, bar.bar_date_raw, digest),
    ).fetchone()[0]


def _upsert_stage(conn: psycopg.Connection, run_id: int, raw_id: int, r: PriceRow) -> bool:
    """Insert or update the stage row; return True if anything changed."""
    changed = conn.execute(
        """INSERT INTO stage.stock_price_daily AS s
               (ticker, trade_date, open_price, high_price, low_price, close_price, adj_close_price,
                volume, dividend, split_ratio, source_code, raw_id, run_id)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT (ticker, trade_date) DO UPDATE
              SET open_price = EXCLUDED.open_price, high_price = EXCLUDED.high_price,
                  low_price = EXCLUDED.low_price, close_price = EXCLUDED.close_price,
                  adj_close_price = EXCLUDED.adj_close_price, volume = EXCLUDED.volume,
                  dividend = EXCLUDED.dividend, split_ratio = EXCLUDED.split_ratio,
                  raw_id = EXCLUDED.raw_id, run_id = EXCLUDED.run_id, loaded_at = now()
            WHERE (s.open_price, s.high_price, s.low_price, s.close_price, s.adj_close_price,
                   s.volume, s.dividend, s.split_ratio)
                  IS DISTINCT FROM
                  (EXCLUDED.open_price, EXCLUDED.high_price, EXCLUDED.low_price, EXCLUDED.close_price,
                   EXCLUDED.adj_close_price, EXCLUDED.volume, EXCLUDED.dividend, EXCLUDED.split_ratio)
           RETURNING 1""",
        (r.ticker, r.trade_date, r.open_price, r.high_price, r.low_price, r.close_price,
         r.adj_close_price, r.volume, r.dividend, r.split_ratio, SOURCE_CODE, raw_id, run_id),
    ).fetchone()
    return changed is not None


def load_bars(conn: psycopg.Connection, run_id: int, bars: list[RawBar], retrieved_at: datetime) -> RunCounts:
    """Write RAW and STAGE for one run inside the caller's transaction."""
    counts = RunCounts(read=len(bars))
    for bar in bars:
        raw_id = _insert_raw(conn, run_id, bar, retrieved_at)
        try:
            row, warnings = validate_bar(bar)
        except BarRejected as exc:
            quarantine(conn, run_id, "stage.stock_price_daily", SOURCE_CODE,
                       f"{bar.ticker} {bar.bar_date_raw} raw_id={raw_id}", exc.reason_code, exc.detail, bar.payload)
            counts.rejected += 1
            continue
        counts.warnings.extend(warnings)
        if _upsert_stage(conn, run_id, raw_id, row):
            counts.written += 1
    return counts


def configured_tickers(conn: psycopg.Connection) -> list[str]:
    tickers = [r[0] for r in conn.execute("SELECT ticker FROM dwh.dim_stock ORDER BY ticker")]
    if not tickers:
        raise RuntimeError("dwh.dim_stock is empty: apply db/migrations/005_reference_data.sql first")
    return tickers


def run(conninfo: str, start: str, end: str | None, only: list[str] | None = None, fetch=fetch_prices) -> str:
    """Execute one price load and return its final status."""
    with psycopg.connect(conninfo) as conn:
        tickers = configured_tickers(conn)
    if only:
        unknown = sorted(set(only) - set(tickers))
        if unknown:
            raise SystemExit(f"Unknown tickers {unknown}; configured: {tickers}")
        tickers = [t for t in tickers if t in only]

    params = {"start": start, "end": end, "tickers": tickers}
    run_id = start_run(conninfo, "prices", "extract_load_stage", SOURCE_CODE, params)
    counts = RunCounts()
    try:
        retrieved_at = datetime.now(timezone.utc)
        frame = fetch(tickers, start, end)
        bars, missing = frame_to_raw_bars(frame, tickers)
        with psycopg.connect(conninfo) as conn, conn.transaction():
            counts = load_bars(conn, run_id, bars, retrieved_at)
    except Exception as exc:
        finish_run(conninfo, run_id, "failed", counts, f"{type(exc).__name__}: {exc}")
        raise

    problems = []
    if missing:
        problems.append(f"no data for {', '.join(missing)}")
    if counts.rejected:
        problems.append(f"{counts.rejected} bars quarantined in etl.rejected_record")
    status = "partial" if problems else "succeeded"
    finish_run(conninfo, run_id, status, counts, "; ".join(problems) or None)
    for warning in counts.warnings:
        log.warning(warning)
    log.info("run %s %s: read %s, written %s, rejected %s, warnings %s%s", run_id, status, counts.read,
             counts.written, counts.rejected, len(counts.warnings), f" ({'; '.join(problems)})" if problems else "")
    return status


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", default="2021-01-01")
    parser.add_argument("--end", default=None, help="exclusive end date; default today")
    parser.add_argument("--tickers", nargs="*", help="subset of dwh.dim_stock tickers")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    load_env_file()
    status = run(database_conninfo(), args.start, args.end, args.tickers)
    raise SystemExit(0 if status == "succeeded" else 1)


if __name__ == "__main__":
    main()
