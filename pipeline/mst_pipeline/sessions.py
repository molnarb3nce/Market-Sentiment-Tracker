"""Session rule v1 (approved 2026-12-05, docs/phase1-requirements.md).

Trading days come from the loaded prices. A day after the last loaded price
date is unknown (it may be a holiday, or prices are not loaded yet), so
articles that would need it get no session and are assigned on a later run.
"""

from __future__ import annotations

import bisect
from datetime import date, datetime, time
from zoneinfo import ZoneInfo

SESSION_RULE_VERSION = "session-v1"
NEW_YORK = ZoneInfo("America/New_York")
REGULAR_OPEN = time(9, 30)
REGULAR_CLOSE = time(16, 0)


class TradingCalendar:
    def __init__(self, trading_days):
        self.days = sorted(set(trading_days))
        self._set = set(self.days)
        self.last_known = self.days[-1] if self.days else None

    def is_trading_day(self, day: date) -> bool:
        return day in self._set

    def next_after(self, day: date) -> date | None:
        i = bisect.bisect_right(self.days, day)
        return self.days[i] if i < len(self.days) else None


def session_for_instant(instant_utc: datetime, cal: TradingCalendar) -> tuple[date | None, str | None]:
    """Before the 16:00 New York close on a trading day -> that day; otherwise
    the next trading day. Early-close days (13:00) are not modelled."""
    if instant_utc.tzinfo is None:
        raise ValueError("instant must be timezone-aware")
    local = instant_utc.astimezone(NEW_YORK)
    day = local.date()
    if cal.last_known is None or day > cal.last_known:
        return None, None
    if cal.is_trading_day(day):
        if local.time() < REGULAR_OPEN:
            return day, "pre_market"
        if local.time() < REGULAR_CLOSE:
            return day, "regular"
        bucket = "after_hours"
    else:
        bucket = "non_trading_day"
    nxt = cal.next_after(day)
    return (nxt, bucket) if nxt else (None, None)


def session_for_day(published_date: date, cal: TradingCalendar) -> tuple[date | None, str | None]:
    """Day-level articles go to the first trading day after their date, because
    we cannot tell whether they appeared before the close."""
    nxt = cal.next_after(published_date)
    return (nxt, "day_level") if nxt else (None, None)
