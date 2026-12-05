"""Company matching and relevance rule v1 (approved 2026-12-05, docs/phase1-requirements.md)."""

from __future__ import annotations

import re
from dataclasses import dataclass

RELEVANCE_RULE_VERSION = "relevance-v1"
LEAD_CHARS = 500
MAX_COMPANIES_IN_TITLE = 2


def _ticker(symbol: str) -> re.Pattern[str]:
    return re.compile(rf"(?<![\w$])\$?{symbol}\b")


_POSSESSIVE = r"(?:'s|’s)?"

# Names that are also ordinary words are matched case-sensitively and with
# exclusions: Apple (fruit), Amazon (rainforest/river), Meta (prefix/adjective),
# Micron (unit). MU only as a cashtag. Elon Musk is not a Tesla signal because
# he also runs SpaceX and X.
COMPANY_PATTERNS: dict[str, list[re.Pattern[str]]] = {
    "AAPL": [
        _ticker("AAPL"),
        re.compile(rf"\bApple{_POSSESSIVE}\b(?!\s+(?:pie|juice|cider|tree|orchard|farm)s?\b)"),
        re.compile(r"\biPhones?\b"),
        re.compile(r"\bTim Cook\b"),
    ],
    "NVDA": [
        _ticker("NVDA"),
        re.compile(rf"\bNvidia{_POSSESSIVE}\b", re.IGNORECASE),
        re.compile(r"\bJensen Huang\b"),
    ],
    "GOOGL": [
        _ticker("GOOGL"),
        _ticker("GOOG"),
        re.compile(rf"\b(?:Alphabet|Google){_POSSESSIVE}\b"),
        re.compile(r"\bSundar Pichai\b"),
    ],
    "MSFT": [
        _ticker("MSFT"),
        re.compile(rf"\bMicrosoft{_POSSESSIVE}\b", re.IGNORECASE),
        re.compile(r"\bSatya Nadella\b"),
    ],
    "AMZN": [
        _ticker("AMZN"),
        re.compile(rf"\bAmazon{_POSSESSIVE}\b(?!\s+(?:rain\s?forest|river|basin|jungle|region|tribes?)\b)"),
        re.compile(r"\bAWS\b"),
        re.compile(r"\bAndy Jassy\b"),
    ],
    "TSM": [
        _ticker("TSM"),
        re.compile(rf"\bTSMC{_POSSESSIVE}\b"),
        re.compile(r"\bTaiwan Semiconductor\b", re.IGNORECASE),
    ],
    "TSLA": [
        _ticker("TSLA"),
        re.compile(rf"\bTesla{_POSSESSIVE}\b"),
    ],
    "AVGO": [
        _ticker("AVGO"),
        re.compile(rf"\bBroadcom{_POSSESSIVE}\b", re.IGNORECASE),
        re.compile(r"\bHock Tan\b"),
    ],
    "META": [
        re.compile(r"(?<![\w$])\$?META\b(?![-\w])"),
        re.compile(rf"\bMeta{_POSSESSIVE}\b(?![-\w])(?!\s+(?:analysis|data|description|tags?|title)\b)"),
        re.compile(r"\b(?:Facebook|Instagram|WhatsApp)\b"),
        re.compile(r"\bZuckerberg\b"),
    ],
    "MU": [
        re.compile(r"(?<![\w$])\$MU\b"),
        re.compile(rf"\bMicron{_POSSESSIVE}\b(?![-\w])"),
        re.compile(r"\bSanjay Mehrotra\b"),
    ],
}

# Ticker-list templates that name many symbols without being about any of them
# (measured on fnspid 2023 spot check, Phase 1).
TEMPLATE_PATTERNS: list[re.Pattern[str]] = [
    re.compile(r"\b(?:Pre-Market|After[- ]Hours|Mid-Day|Midday)\s+Most Active\b", re.IGNORECASE),
    re.compile(r"\bMost Active (?:Stocks )?for\b", re.IGNORECASE),
    re.compile(r"\bETF (?:Inflows?|Outflows?)\b", re.IGNORECASE),
    re.compile(r"\b(?:Large|Big) (?:Inflows?|Outflows?) Detected at ETF\b", re.IGNORECASE),
    re.compile(r"\bOption Activity\b", re.IGNORECASE),
    re.compile(r"\bZacks (?:Investment Ideas|Analyst Blog|Industry Outlook)\b", re.IGNORECASE),
    re.compile(r"\bfeature highlights\b", re.IGNORECASE),
    re.compile(r"\bSector Update for\b", re.IGNORECASE),
    re.compile(r"\bStocks? (?:That Hit|Hitting) 52-Week\b", re.IGNORECASE),
]


def match_companies(text: str | None, tickers: list[str] | None = None) -> set[str]:
    if not text:
        return set()
    wanted = tickers or list(COMPANY_PATTERNS)
    return {t for t in wanted if t in COMPANY_PATTERNS and any(p.search(text) for p in COMPANY_PATTERNS[t])}


def is_template_title(title: str) -> bool:
    return any(p.search(title) for p in TEMPLATE_PATTERNS)


@dataclass(frozen=True)
class CompanyLink:
    ticker: str
    is_provider_tagged: bool
    name_in_title: bool
    name_in_lead: bool
    is_relevant: bool


def company_links(title: str, lead: str | None, provider_tickers: set[str],
                  tickers: list[str]) -> list[CompanyLink]:
    """All candidate (article, company) pairs with their evidence and relevance.

    Relevance rule v1: named in title or lead, title is not a ticker-list
    template, and the title names at most two of the tracked companies.
    """
    lead_text = (lead or "")[:LEAD_CHARS]
    in_title = match_companies(title, tickers)
    in_lead = match_companies(lead_text, tickers)
    tagged = provider_tickers & set(tickers)
    template = is_template_title(title)
    crowded = len(in_title) > MAX_COMPANIES_IN_TITLE
    links = []
    for ticker in sorted(tagged | in_title | in_lead):
        named = ticker in in_title or ticker in in_lead
        links.append(CompanyLink(
            ticker=ticker,
            is_provider_tagged=ticker in tagged,
            name_in_title=ticker in in_title,
            name_in_lead=ticker in in_lead,
            is_relevant=named and not template and not crowded,
        ))
    return links
