"""Smoke test: the viewer renders every tab against a real database without errors."""

from pathlib import Path

import pytest

from mst_pipeline import prices
from tests.fixtures import GOOD_AAPL, yf_frame

APP = str(Path(__file__).resolve().parents[1] / "viewer_app.py")


def test_viewer_renders(migrated_db, monkeypatch):
    testing = pytest.importorskip("streamlit.testing.v1")
    import streamlit

    streamlit.cache_resource.clear()  # a cached connection string may point at an earlier test database
    prices.run(migrated_db, "2023-01-01", None, ["AAPL"], fetch=lambda *a: yf_frame({"AAPL": GOOD_AAPL}))
    monkeypatch.setenv("MST_DATABASE_URL", migrated_db)
    app = testing.AppTest.from_file(APP, default_timeout=30).run()
    assert not app.exception, app.exception
    assert not app.error, [e.value for e in app.error]
    assert len(app.tabs) == 4
