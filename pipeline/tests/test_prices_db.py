"""End-to-end price runs against a fresh, migrated database (no network)."""

import psycopg
import pytest

from mst_pipeline.prices import run
from tests.fixtures import GOOD_AAPL, yf_frame


def fake_fetch(frame):
    return lambda tickers, start, end: frame


def scalar(url, sql, *params):
    with psycopg.connect(url) as conn:
        return conn.execute(sql, params).fetchone()[0]


def last_run(url):
    with psycopg.connect(url) as conn:
        return conn.execute(
            """SELECT status, records_read, records_written, records_rejected, error_message
                 FROM etl.run ORDER BY run_id DESC LIMIT 1""").fetchone()


def test_load_is_idempotent_and_tracks_revisions(migrated_db):
    frame = yf_frame({"AAPL": GOOD_AAPL})
    assert run(migrated_db, "2023-01-01", None, ["AAPL"], fetch=fake_fetch(frame)) == "succeeded"
    assert last_run(migrated_db)[:4] == ("succeeded", 2, 2, 0)
    assert scalar(migrated_db, "SELECT count(*) FROM stage.stock_price_daily") == 2

    # Same data again: nothing new in RAW or STAGE.
    assert run(migrated_db, "2023-01-01", None, ["AAPL"], fetch=fake_fetch(frame)) == "succeeded"
    assert last_run(migrated_db)[:4] == ("succeeded", 2, 0, 0)
    assert scalar(migrated_db, "SELECT count(*) FROM raw.yfinance_price_bar") == 2

    # A dividend revises adjusted close for an old day: new RAW version, STAGE updated in place.
    revised = [GOOD_AAPL[0][:5] + (123.0,) + GOOD_AAPL[0][6:], GOOD_AAPL[1]]
    assert run(migrated_db, "2023-01-01", None, ["AAPL"], fetch=fake_fetch(yf_frame({"AAPL": revised}))) == "succeeded"
    assert last_run(migrated_db)[:4] == ("succeeded", 2, 1, 0)
    assert scalar(migrated_db, "SELECT count(*) FROM raw.yfinance_price_bar") == 3
    assert scalar(migrated_db, "SELECT count(*) FROM stage.stock_price_daily") == 2
    assert scalar(migrated_db, """SELECT adj_close_price FROM stage.stock_price_daily
                                  WHERE trade_date = '2023-01-03'""") == 123


def test_bad_bar_quarantined_and_missing_ticker_makes_run_partial(migrated_db):
    bad = GOOD_AAPL + [("2023-01-05", 125.0, 120.0, 124.0, 125.0, 124.0, 1.0, 0.0, 0.0)]  # High < Low
    status = run(migrated_db, "2023-01-01", None, ["AAPL", "MSFT"], fetch=fake_fetch(yf_frame({"AAPL": bad})))
    assert status == "partial"
    status_, read, written, rejected, error = last_run(migrated_db)
    assert (status_, read, written, rejected) == ("partial", 3, 2, 1)
    assert "MSFT" in error and "quarantined" in error
    assert scalar(migrated_db, "SELECT reason_code FROM etl.rejected_record") == "high_below_low"
    # The rejected bar is still preserved in RAW.
    assert scalar(migrated_db, "SELECT count(*) FROM raw.yfinance_price_bar") == 3


def test_fetch_failure_is_recorded_as_failed_run(migrated_db):
    def broken(tickers, start, end):
        raise ConnectionError("Yahoo unreachable")

    with pytest.raises(ConnectionError):
        run(migrated_db, "2023-01-01", None, ["AAPL"], fetch=broken)
    status, *_, error = last_run(migrated_db)
    assert status == "failed" and "Yahoo unreachable" in error
    assert scalar(migrated_db, "SELECT count(*) FROM stage.stock_price_daily") == 0


def test_unknown_ticker_refused(migrated_db):
    with pytest.raises(SystemExit):
        run(migrated_db, "2023-01-01", None, ["XYZ"], fetch=fake_fetch(None))
