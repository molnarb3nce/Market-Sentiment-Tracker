"""Normalisation used for duplicate detection."""

from __future__ import annotations

import re
import unicodedata
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

_NON_WORD = re.compile(r"[^\w\s]", re.UNICODE)
_SPACES = re.compile(r"\s+")
_TRACKING_PARAMS = re.compile(r"^(utm_|fbclid$|gclid$|mc_cid$|mc_eid$)", re.IGNORECASE)


def normalize_title(title: str) -> str:
    """Lowercase, Unicode-normalised, punctuation removed, whitespace collapsed."""
    text = unicodedata.normalize("NFKC", title).lower()
    text = _NON_WORD.sub(" ", text)
    return _SPACES.sub(" ", text).strip()


def normalize_url(url: str | None) -> str | None:
    """Comparable form of a URL: lowercase host without www, no fragment,
    no tracking parameters, no trailing slash. Scheme is dropped so http and
    https copies match."""
    if not url or not url.strip():
        return None
    parts = urlsplit(url.strip())
    if not parts.netloc:
        return None
    host = parts.netloc.lower()
    if host.startswith("www."):
        host = host[4:]
    query = urlencode([(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True)
                       if not _TRACKING_PARAMS.match(k)])
    path = parts.path.rstrip("/")
    return urlunsplit(("", host, path, query, "")).lstrip("/")


def url_domain(url: str | None) -> str | None:
    if not url:
        return None
    host = urlsplit(url.strip()).netloc.lower()
    return host[4:] if host.startswith("www.") else (host or None)
