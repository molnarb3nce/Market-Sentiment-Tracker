"""HF history loader: parsing rules (no database) and a full run with a fake dataset reader."""

import json
from datetime import date

import psycopg
import pytest

from mst_pipeline import hf_news, prices
from mst_pipeline.hf_news import HfRow
from tests.fixtures import yf_frame

ALIASES = {"AAPL": "AAPL", "GOOGL": "GOOGL", "GOOG": "GOOGL", "META": "META", "FB": "META"}


@pytest.mark.parametrize("extra, expected", [
    ({"stocks": "AAPL"}, {"AAPL"}),
    ({"stocks": "GOOG, FB"}, {"GOOGL", "META"}),
    ({"mentioned_companies": ["$AAPL", "XOM"]}, {"AAPL"}),
    ({"mentioned_companies": [{"symbol": "fb"}]}, {"META"}),
    ({"related_companies": ["AAPL", "META"]}, set()),  # sector peers, never used
    ({}, set()),
])
def test_provider_tags(extra, expected):
    assert hf_news.provider_tags(extra, ALIASES) == expected


def test_split_text():
    assert hf_news.split_text("  Apple  rises\n\nBody line one.\n\nTwo.") == ("Apple rises", "Body line one.\n\nTwo.")
    assert hf_news.split_text("Only a headline") == ("Only a headline", None)


@pytest.mark.parametrize("date_raw, extra, expected", [
    ("2023-03-01T00:00:00Z", {}, date(2023, 3, 1)),
    ("2023-03-01T22:00:00Z", {"date_raw": "2023-03-02 00:00:00"}, date(2023, 3, 2)),  # local date one day later
    ("2023-03-01T00:00:00Z", {"date_raw": "2023-02-27"}, date(2023, 3, 1)),           # earlier raw date ignored
    ("2023-03-01T00:00:00Z", {"date_raw": "not a date"}, date(2023, 3, 1)),
    ("2023-03-01", {}, date(2023, 3, 1)),
])
def test_published_day(date_raw, extra, expected):
    assert hf_news.published_day(date_raw, extra) == expected


@pytest.mark.parametrize("bad", [None, "", "yesterday"])
def test_published_day_rejects(bad):
    with pytest.raises(hf_news.ArticleRejected):
        hf_news.published_day(bad, {})


def row(i, date_raw, title, body="", extra=None):
    return HfRow(i, date_raw, f"{title}\n\n{body}" if body else title, json.dumps(extra or {}))


FILES = {
    "fnspid_news": {
        "part-000.parquet": [
            row(0, "2023-03-01T00:00:00Z", "Apple beats estimates", "Apple Inc. reported...",
                {"stocks": "AAPL", "url": "https://www.nasdaq.com/a/1?utm_source=x", "date_trading": "2023-03-02"}),
            row(1, "2023-03-01T00:00:00Z", "3 dividend stocks to buy", "Some text.", {"stocks": "AAPL"}),  # tag only
            row(2, "2023-03-01T00:00:00Z", "Oil prices climb", "Crude rose.", {"stocks": "XOM"}),        # not tracked
            row(3, "2020-06-01T00:00:00Z", "Apple old news", "", {"stocks": "AAPL"}),                     # before window
            row(4, "garbage", "Apple date broken", "", {"stocks": "AAPL"}),                               # rejected
            row(5, "2023-03-01T00:00:00Z", "Apple beats estimates!", "dup by title", {"stocks": "AAPL"}),
            row(6, "2023-03-02T00:00:00Z", "Meta �s new glasses", "", {}),                           # name only
        ],
        "part-001.parquet": [],
    },
    "headlines_10sites_2007_2022": {
        "part-000.parquet": [row(0, "2021-06-01T00:00:00Z", "Google and Microsoft team up")],
    },
}


class FakeReader:
    def __init__(self, files, revision="rev1"):
        self.files_by_subset = files
        self.rev = revision
        self.opened = []

    def revision(self):
        return self.rev

    def files(self, subset):
        return sorted(self.files_by_subset.get(subset, {}))

    def date_bounds(self, subset, path):
        return (None, None, 7) if path == "part-000.parquet" else ("2019-01-01", "2019-12-31", 0)

    def rows(self, subset, path):
        self.opened.append(path)
        return iter(self.files_by_subset.get(subset, {}).pop(path, []))


def q(url, sql, *params):
    with psycopg.connect(url) as conn:
        return conn.execute(sql, params).fetchall()


def load_days(url):
    bar = (100.0, 101.0, 99.0, 100.5, 100.4, 1000.0, 0.0, 0.0)
    days = ("2021-06-01", "2021-06-02", "2023-03-01", "2023-03-02", "2023-03-03")
    assert prices.run(url, "2021-01-01", None, ["AAPL"], fetch=lambda *a: yf_frame({"AAPL": [(d, *bar) for d in days]})) \
        == "succeeded"


def test_hf_load_and_resume(migrated_db):
    load_days(migrated_db)
    files = {k: dict(v) for k, v in FILES.items()}
    reader = FakeReader(files)
    assert hf_news.run(migrated_db, reader, ["fnspid_news", "headlines_10sites_2007_2022"]) == "partial"
    assert "part-001.parquet" not in reader.opened  # skipped by date bounds without reading

    run = q(migrated_db, "SELECT status, records_read, records_written, records_rejected FROM etl.run "
                         "WHERE step = 'hf_extract_load_stage'")[0]
    # candidates: rows 0, 1, 4, 5, 6 of fnspid + 1 headline = 6; 5 written; 1 rejected
    assert run == ("partial", 6, 5, 1)
    assert q(migrated_db, "SELECT reason_code FROM etl.rejected_record") == [("bad_timestamp",)]
    assert q(migrated_db, "SELECT count(*) FROM raw.hf_multisource_row")[0][0] == 6

    art = {r[0]: r[1:] for r in q(migrated_db, """
        SELECT source_article_id, source_code, published_precision, session_date, session_bucket,
               provider_trading_date, url_normalized, duplicate_of_article_id IS NOT NULL, has_encoding_damage
          FROM stage.news_article""")}
    a0 = art["fnspid_news/part-000.parquet#0"]
    assert a0 == ("hf_fnspid_news", "day", date(2023, 3, 2), "day_level", date(2023, 3, 2),
                  "nasdaq.com/a/1", False, False)
    assert art["fnspid_news/part-000.parquet#5"][6] is True        # duplicate by normalised title + date
    assert art["fnspid_news/part-000.parquet#6"][7] is True        # U+FFFD flagged, kept
    assert art["headlines_10sites_2007_2022/part-000.parquet#0"][2] == date(2021, 6, 2)

    links = {(r[0], r[1]): r[2:] for r in q(migrated_db, """
        SELECT n.source_article_id, c.ticker, c.is_provider_tagged, c.is_relevant
          FROM stage.article_company c JOIN stage.news_article n USING (article_id)""")}
    assert links[("fnspid_news/part-000.parquet#0", "AAPL")] == (True, True)
    assert links[("fnspid_news/part-000.parquet#1", "AAPL")] == (True, False)  # tag only: not relevant
    assert links[("fnspid_news/part-000.parquet#6", "META")] == (False, True)
    assert {k[1] for k in links if k[0].startswith("headlines")} == {"GOOGL", "MSFT"}

    # Rerun: finished files are skipped, nothing new is read.
    assert hf_news.run(migrated_db, FakeReader({k: {} for k in FILES}), list(FILES)) == "succeeded"
    progress = q(migrated_db, "SELECT count(*) FROM etl.hf_file_progress")[0][0]
    assert progress == 3
    second = q(migrated_db, "SELECT records_read FROM etl.run WHERE step = 'hf_extract_load_stage' "
                            "ORDER BY run_id DESC LIMIT 1")[0][0]
    assert second == 0


def test_hf_failure_keeps_finished_files(migrated_db):
    load_days(migrated_db)

    class Broken(FakeReader):
        def rows(self, subset, path):
            if path == "part-000.parquet" and self.opened:
                raise RuntimeError("network down")
            self.opened.append(path)
            return iter([row(0, "2023-03-01T00:00:00Z", "Apple news")])

    with pytest.raises(RuntimeError):
        hf_news.run(migrated_db, Broken(FILES), ["fnspid_news", "headlines_10sites_2007_2022"])
    assert q(migrated_db, "SELECT status FROM etl.run WHERE step = 'hf_extract_load_stage'") == [("failed",)]
    # The first file committed before the failure and is not re-read next time.
    assert q(migrated_db, "SELECT subset, file_path FROM etl.hf_file_progress ORDER BY 1, 2") == [
        ("fnspid_news", "part-000.parquet"), ("fnspid_news", "part-001.parquet")]


def test_unknown_subset_refused(migrated_db):
    with pytest.raises(SystemExit):
        hf_news.run(migrated_db, FakeReader({}), ["reddit_finance"])


def test_hub_reader_on_local_parquet(tmp_path):
    """The parquet-reading half of HubReader, with a local filesystem in place of the Hub."""
    fsspec = pytest.importorskip("fsspec")
    pa = pytest.importorskip("pyarrow")
    import pyarrow.parquet as pq

    (tmp_path / "data" / "fnspid_news" / "sub").mkdir(parents=True)
    table = pa.table({"date": ["2020-12-31T00:00:00Z", "2021-01-01T00:00:00Z", None, "2024-01-01T00:00:00Z",
                               "2023-12-31T22:00:00Z"],
                      "text": ["a", "Apple b\n\nbody", "c", "d", "e"],
                      "extra_fields": ["{}", '{"stocks":"AAPL"}', "{}", "{}", "{}"]})
    pq.write_table(table, tmp_path / "data" / "fnspid_news" / "sub" / "x.parquet", row_group_size=2)
    pq.write_table(table.slice(0, 1), tmp_path / "data" / "fnspid_news" / "top.parquet")
    reader = hf_news.HubReader.__new__(hf_news.HubReader)
    reader._fs, reader._root, reader._revision = fsspec.filesystem("file"), str(tmp_path), "local"

    assert reader.files("fnspid_news") == ["sub/x.parquet", "top.parquet"]
    assert reader.date_bounds("fnspid_news", "sub/x.parquet") == ("2020-12-31T00:00:00Z", "2024-01-01T00:00:00Z", 5)
    rows = list(reader.rows("fnspid_news", "sub/x.parquet"))
    # Rows outside the window are not read; row positions count across row groups; NULL dates are kept for checks.
    assert [r.row_index for r in rows] == [1, 2, 4]
    assert rows[0] == HfRow(1, "2021-01-01T00:00:00Z", "Apple b\n\nbody", '{"stocks":"AAPL"}')


def test_large_string_cast_keeps_values():
    pa = pytest.importorskip("pyarrow")
    col = pa.chunked_array([pa.array(["a", "b"]), pa.array([None, "d"])])
    out = hf_news._large(col)
    assert out.type == pa.large_string()
    assert out.take([0, 3, 2]).to_pylist() == ["a", "d", None]
