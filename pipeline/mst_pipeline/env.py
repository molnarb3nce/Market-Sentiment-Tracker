"""Settings from the repository's git-ignored .env file and the process environment."""

from __future__ import annotations

import os
import re
from pathlib import Path

from psycopg.conninfo import make_conninfo

REPO_ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = REPO_ROOT / ".env"


def load_env_file(path: Path = ENV_FILE) -> list[str]:
    """Load KEY=VALUE lines into os.environ without overriding variables already set.

    Returns the names loaded, never the values. A missing file is fine.
    """
    if not path.exists():
        return []
    loaded = []
    for line_no, line in enumerate(path.read_text(encoding="utf-8-sig").splitlines(), start=1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith("export "):
            stripped = stripped[len("export "):]
        name, sep, value = stripped.partition("=")
        name = name.strip()
        if not sep or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            raise ValueError(f"{path.name} line {line_no} is not KEY=VALUE")
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        if name not in os.environ:
            os.environ[name] = value
            loaded.append(name)
    return loaded


def database_conninfo() -> str:
    """libpq connection string for the local warehouse (defaults match docker-compose.yml)."""
    if os.environ.get("MST_DATABASE_URL"):
        return os.environ["MST_DATABASE_URL"]
    password = os.environ.get("POSTGRES_PASSWORD")
    if not password:
        raise RuntimeError("Set POSTGRES_PASSWORD (or MST_DATABASE_URL) in .env")
    return make_conninfo(
        # 127.0.0.1, not "localhost": on Windows localhost resolves to ::1 first,
        # docker-compose publishes only on IPv4, and the IPv6 attempt can hang
        # for ~130 s before libpq falls back (measured 2026-12-05).
        host=os.environ.get("POSTGRES_HOST", "127.0.0.1"),
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=os.environ.get("POSTGRES_DB", "market_sentiment"),
        user=os.environ.get("POSTGRES_USER", "mst"),
        password=password,
        connect_timeout=os.environ.get("POSTGRES_CONNECT_TIMEOUT", "10"),
    )
