from datetime import date, datetime, timezone

import pytest

from mst_pipeline.companies import company_links, is_template_title, match_companies
from mst_pipeline.sessions import TradingCalendar, session_for_day, session_for_instant
from mst_pipeline.text import normalize_title, normalize_url, url_domain

TICKERS = ["AAPL", "NVDA", "GOOGL", "MSFT", "AMZN", "TSM", "TSLA", "AVGO", "META", "MU"]


@pytest.mark.parametrize("text, expected", [
    ("Apple beats estimates", {"AAPL"}),
    ("Apple pie recipes for fall", set()),
    ("Amazon rainforest fires grow", set()),
    ("Amazon's AWS outage", {"AMZN"}),
    ("A meta-analysis of diets", set()),
    ("Meta's new glasses", {"META"}),
    ("MU stock falls", set()),
    ("$MU stock falls", {"MU"}),
    ("Micron raises guidance", {"MU"}),
    ("Elon Musk tweets again", set()),
    ("GOOG and NVDA rally", {"GOOGL", "NVDA"}),
])
def test_company_patterns(text, expected):
    assert match_companies(text, TICKERS) == expected


@pytest.mark.parametrize("title", [
    "Pre-Market Most Active for Dec 19, 2023 : BMY, SQQQ, NVDA, AAPL",
    "After Hours Most Active for Sep 5, 2023 : AMZN, PYPL, MSFT",
    "Noteworthy ETF Inflows: SPGM, AAPL, MSFT, AMZN",
    "SPY, NVDA, GOOGL, META: Large Inflows Detected at ETF",
    "Noteworthy Tuesday Option Activity: GOOGL, MRNA, GS",
    "Zacks Investment Ideas feature highlights: Nvidia, Microsoft, Alphabet",
    "Technology Sector Update for 04/13/2023: AAPL, GOOG",
])
def test_template_titles(title):
    assert is_template_title(title)


def test_relevance_rule_v1():
    links = {l.ticker: l for l in company_links("UBS Maintains Tesla (TSLA) Neutral", None, {"TSLA"}, TICKERS)}
    assert links["TSLA"].is_relevant and links["TSLA"].is_provider_tagged and links["TSLA"].name_in_title

    tag_only = company_links("Stock Market News for Sep 21, 2023", "Indices closed higher.", {"AAPL"}, TICKERS)
    assert [(l.ticker, l.is_relevant) for l in tag_only] == [("AAPL", False)]

    lead_only = company_links("Chip stocks rally", "Nvidia led gains on Tuesday.", set(), TICKERS)
    assert [(l.ticker, l.is_relevant, l.name_in_lead) for l in lead_only] == [("NVDA", True, True)]

    crowded = company_links("1 Stock to Join Apple, Amazon, Microsoft in the $1T Club", None, set(), TICKERS)
    assert len(crowded) == 3 and not any(l.is_relevant for l in crowded)

    template = company_links("Pre-Market Most Active for Mar 15: TSLA, UBER", None, {"TSLA"}, TICKERS)
    assert not template[0].is_relevant

    two = company_links("Microsoft vs. Alphabet: Which AI Stock to Buy?", None, set(), TICKERS)
    assert {l.ticker for l in two if l.is_relevant} == {"MSFT", "GOOGL"}


def test_lead_is_cut_at_500_chars():
    lead = "x" * 600 + " Nvidia"
    assert company_links("Markets today", lead, set(), TICKERS) == []


# Thu 2026-11-26 is Thanksgiving (no session); Fri 27 and Mon 30 trade.
CAL = TradingCalendar([date(2026, 11, 25), date(2026, 11, 27), date(2026, 11, 30)])


@pytest.mark.parametrize("instant, expected", [
    ("2026-11-25T14:00:00+00:00", (date(2026, 11, 25), "pre_market")),    # 09:00 NY
    ("2026-11-25T15:00:00+00:00", (date(2026, 11, 25), "regular")),       # 10:00 NY
    ("2026-11-25T20:59:59+00:00", (date(2026, 11, 25), "regular")),       # 15:59:59 NY
    ("2026-11-25T21:00:00+00:00", (date(2026, 11, 27), "after_hours")),   # 16:00 NY, skips holiday
    ("2026-11-26T15:00:00+00:00", (date(2026, 11, 27), "non_trading_day")),
    ("2026-11-28T15:00:00+00:00", (date(2026, 11, 30), "non_trading_day")),  # Saturday
    ("2026-11-28T03:00:00+00:00", (date(2026, 11, 30), "after_hours")),   # Fri 22:00 NY
    ("2026-11-30T22:00:00+00:00", (None, None)),                          # next day not loaded yet
    ("2026-12-01T15:00:00+00:00", (None, None)),                          # beyond loaded prices
])
def test_session_for_instant(instant, expected):
    assert session_for_instant(datetime.fromisoformat(instant), CAL) == expected


def test_session_rejects_naive_time():
    with pytest.raises(ValueError):
        session_for_instant(datetime(2026, 11, 25, 15), CAL)


def test_day_level_goes_to_next_trading_day():
    assert session_for_day(date(2026, 11, 25), CAL) == (date(2026, 11, 27), "day_level")
    assert session_for_day(date(2026, 11, 30), CAL) == (None, None)


def test_normalisation():
    assert normalize_title("  Apple’s  Q3: Beats!  ") == "apple s q3 beats"
    assert normalize_url("https://www.Example.com/a/b/?utm_source=x&id=3#top") == "example.com/a/b?id=3"
    assert normalize_url("http://example.com/a/b") == normalize_url("https://example.com/a/b/")
    assert normalize_url("") is None and normalize_url("not a url") is None
    assert url_domain("https://www.marketscreener.com/x") == "marketscreener.com"
