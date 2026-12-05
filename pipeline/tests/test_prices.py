import math
from datetime import date
from decimal import Decimal

import numpy as np
import pytest

from mst_pipeline.prices import BarRejected, RawBar, frame_to_raw_bars, validate_bar
from tests.fixtures import GOOD_AAPL, yf_frame


def bar(**overrides):
    payload = {"Open": 10.0, "High": 11.0, "Low": 9.0, "Close": 10.5, "Adj Close": 10.2,
               "Volume": 1000.0, "Dividends": 0.0, "Stock Splits": 0.0}
    payload.update(overrides)
    return RawBar("AAPL", "2023-01-03 00:00:00-05:00", payload)


def test_frame_split_per_ticker_and_padding_rows_skipped():
    frame = yf_frame({"AAPL": GOOD_AAPL, "MSFT": GOOD_AAPL[:1]})
    bars, missing = frame_to_raw_bars(frame, ["AAPL", "MSFT"])
    assert missing == []
    assert [(b.ticker, b.bar_date_raw[:10]) for b in bars] == [
        ("AAPL", "2023-01-03"), ("AAPL", "2023-01-04"), ("MSFT", "2023-01-03")]
    assert bars[0].payload["Volume"] == 112117500.0


def test_missing_and_empty_tickers_reported():
    frame = yf_frame({"AAPL": GOOD_AAPL})
    bars, missing = frame_to_raw_bars(frame, ["AAPL", "NVDA"])
    assert missing == ["NVDA"]
    assert frame_to_raw_bars(None, ["AAPL"]) == ([], ["AAPL"])


def test_nan_becomes_none_in_payload():
    frame = yf_frame({"AAPL": [("2023-01-03", 1.0, 2.0, 0.5, np.nan, 1.0, 5.0, 0.0, 0.0)]})
    bars, _ = frame_to_raw_bars(frame, ["AAPL"])
    assert bars[0].payload["Close"] is None


def test_payload_hash_ignores_key_order():
    a = RawBar("AAPL", "d", {"Open": 1.0, "Close": 2.0})
    b = RawBar("AAPL", "d", {"Close": 2.0, "Open": 1.0})
    assert a.sha256 == b.sha256
    assert a.sha256 != RawBar("AAPL", "d", {"Open": 1.0, "Close": 2.5}).sha256


def test_valid_bar_converts_to_new_york_session_date_and_decimals():
    row, warnings = validate_bar(bar())
    assert row.trade_date == date(2023, 1, 3)
    assert row.close_price == Decimal("10.500000")
    assert row.volume == 1000
    assert warnings == []


def test_utc_timestamp_is_mapped_to_new_york_date():
    # 03:00 UTC on Jan 4 is still Jan 3 in New York.
    row, _ = validate_bar(RawBar("AAPL", "2023-01-04 03:00:00+00:00", bar().payload))
    assert row.trade_date == date(2023, 1, 3)


@pytest.mark.parametrize("overrides, reason", [
    ({"Close": None}, "missing_value"),
    ({"Volume": None}, "missing_value"),
    ({"Open": 0.0}, "non_positive_price"),
    ({"Adj Close": -1.0}, "non_positive_price"),
    ({"High": 8.0}, "high_below_low"),
    ({"Volume": 10.5}, "bad_volume"),
    ({"Volume": -5.0}, "bad_volume"),
    ({"Close": "10.5"}, "bad_type"),
    ({"High": math.inf}, "bad_value"),
])
def test_invalid_bars_rejected_with_reason(overrides, reason):
    with pytest.raises(BarRejected) as exc:
        validate_bar(bar(**overrides))
    assert exc.value.reason_code == reason


def test_bad_date_rejected():
    with pytest.raises(BarRejected) as exc:
        validate_bar(RawBar("AAPL", "not a date", bar().payload))
    assert exc.value.reason_code == "bad_date"


def test_close_outside_range_is_a_warning_not_a_rejection():
    row, warnings = validate_bar(bar(Close=12.0))
    assert row.close_price == Decimal("12.000000")
    assert len(warnings) == 1 and "Close" in warnings[0]


def test_missing_actions_default_to_zero():
    payload = bar().payload
    del payload["Dividends"], payload["Stock Splits"]
    row, _ = validate_bar(RawBar("AAPL", "2023-01-03", payload))
    assert row.dividend == 0 and row.split_ratio == 0
