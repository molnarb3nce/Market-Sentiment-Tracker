import os
import sys
import uuid
from pathlib import Path

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo

PIPELINE_DIR = Path(__file__).resolve().parents[1]
MIGRATIONS = PIPELINE_DIR.parent / "db" / "migrations"
sys.path.insert(0, str(PIPELINE_DIR))


@pytest.fixture
def migrated_db():
    """A brand-new database with all migrations applied, dropped afterwards.

    Needs MST_TEST_ADMIN_URL: a connection string for a role allowed to create
    databases (e.g. the docker-compose superuser on the 'postgres' database).
    Only databases this fixture created are dropped.
    """
    admin = os.environ.get("MST_TEST_ADMIN_URL")
    if not admin:
        pytest.skip("MST_TEST_ADMIN_URL not set; database tests skipped")
    name = f"mst_pytest_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(f'CREATE DATABASE "{name}"')
    params = conninfo_to_dict(admin)
    params["dbname"] = name
    url = make_conninfo(**params)
    try:
        with psycopg.connect(url, autocommit=True) as conn:
            for path in sorted(MIGRATIONS.glob("*.sql")):
                conn.execute(path.read_text(encoding="utf-8"))
        yield url
    finally:
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
