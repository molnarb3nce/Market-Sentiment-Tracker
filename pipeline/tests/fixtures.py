"""Small yfinance-shaped frames with known content."""

import numpy as np
import pandas as pd

FIELDS = ["Open", "High", "Low", "Close", "Adj Close", "Volume", "Dividends", "Stock Splits"]


def yf_frame(rows: dict[str, list[tuple]]) -> pd.DataFrame:
    """rows: ticker -> list of (date, open, high, low, close, adj, volume, dividend, split).

    Builds the column MultiIndex (ticker, field) and New York midnight index that
    yf.download(group_by="ticker") returns. Dates one ticker lacks are NaN rows,
    as in the real multi-ticker download.
    """
    dates = sorted({r[0] for bars in rows.values() for r in bars})
    index = pd.DatetimeIndex(pd.to_datetime(dates)).tz_localize("America/New_York")
    index.name = "Date"
    parts = {}
    for ticker, bars in rows.items():
        by_date = {pd.Timestamp(r[0]).tz_localize("America/New_York"): r[1:] for r in bars}
        data = [list(by_date.get(d, [np.nan] * len(FIELDS))) for d in index]
        parts[ticker] = pd.DataFrame(data, index=index, columns=FIELDS, dtype="float64")
    return pd.concat(parts, axis=1)


GOOD_AAPL = [
    ("2023-01-03", 130.279999, 130.899994, 124.169998, 125.07, 123.4, 112117500.0, 0.0, 0.0),
    ("2023-01-04", 126.889999, 128.660004, 125.080002, 126.360001, 124.6, 89113600.0, 0.0, 0.0),
]
