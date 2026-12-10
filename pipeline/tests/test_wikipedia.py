"""Wikipedia attention: parsing, loading, idempotence, DWH aggregation and leakage."""

from datetime import date, timedelta

import numpy as np
import pandas as pd
import psycopg
import pytest

from mst_pipeline import dwh, ml, wikipedia
from mst_pipeline.wikipedia import ItemRejected, parse_item, parse_titles


def item(title: str, day: date, views):
    return {"project": "en.wikipedia", "article": title.replace(" ", "_"), "granularity": "daily",
            "timestamp": day.strftime("%Y%m%d") + "00", "access": "all-access", "agent": "user", "views": views}


class FakeClient:
    """Same interface as WikimediaClient; views[title] = {day: views}."""

    def __init__(self, pages: dict[str, dict], views: dict[str, dict], broken=(), extra_items=None):
        self.pages, self.views, self.broken = pages, views, set(broken)
        self.extra_items = extra_items or {}
        self.calls = []

    def resolve(self, title):
        return {"redirects_followed": [], "pages": [self.pages[title]]}

    def pageviews(self, title, start, end):
        self.calls.append((title, start, end))
        if title in self.broken:
            raise RuntimeError("Pageviews HTTP 403")
        days = {d: v for d, v in self.views.get(title, {}).items() if start <= d <= end}
        if not days and title not in self.extra_items:
            return 404, {"type": "not_found", "detail": f"no data for {title}"}
        items = [item(title, d, v) for d, v in sorted(days.items())] + self.extra_items.get(title, [])
        return 200, {"items": items}


def page(title, redirects=()):
    return {"pageid": 1, "ns": 0, "title": title, "redirects": [{"pageid": 2, "ns": 0, "title": r} for r in redirects]}


START = date(2023, 1, 1)
DAYS = [START + timedelta(days=i) for i in range(40)]


def apple_and_meta(**kw):
    return FakeClient(
        # Listed in migration 008: Apple.com, Apple Computer, Facebook, Inc. Not listed: AAPL, the motto.
        pages={"Apple Inc.": page("Apple Inc.", ["AAPL", "Apple Computer", "Apple.com"]),
               "Meta Platforms": page("Meta Platforms", ["Facebook, Inc.", "Move fast and break things (motto)"])},
        views={"Apple Inc.": {d: 1000 for d in DAYS} | {DAYS[-1]: 5000},
               "Apple.com": {d: 10 for d in DAYS},
               "AAPL": {d: 999 for d in DAYS},
               "Move fast and break things (motto)": {d: 5000 for d in DAYS},
               "Meta Platforms": {d: 700 for d in DAYS},
               "Facebook, Inc.": {d: 300 for d in DAYS}},
        **kw)


def test_parse_titles_follows_and_lists_redirects():
    found = parse_titles({"pages": [page("TSMC", ["Taiwan Semiconductor", "TSMC"])]}, "Taiwan Semiconductor")
    assert found.canonical == "TSMC"
    assert found.redirects == ("Taiwan Semiconductor",)
    assert found.all()[0] == ("TSMC", "canonical")


def test_parse_titles_missing_article_raises():
    with pytest.raises(RuntimeError, match="does not exist"):
        parse_titles({"pages": [{"title": "Nope", "missing": True}]}, "Nope")


@pytest.mark.parametrize("bad, reason", [
    ({"timestamp": "2023010100", "views": -1}, "bad_views"),
    ({"timestamp": "2023010100", "views": True}, "bad_views"),
    ({"timestamp": "2023010100", "views": "12"}, "bad_views"),
    ({"timestamp": "20230101", "views": 1}, "bad_timestamp"),
    ({"timestamp": "2023023000", "views": 1}, "bad_timestamp"),
    ({"article": "Microsoft", "timestamp": "2023010100", "views": 1}, "wrong_article"),
    ("not a dict", "bad_item"),
])
def test_parse_item_rejects(bad, reason):
    with pytest.raises(ItemRejected) as exc:
        parse_item(bad, "Apple Inc.")
    assert exc.value.reason_code == reason


def test_parse_item_accepts_underscored_title():
    assert parse_item(item("Apple Inc.", START, 42), "Apple Inc.") == (START, 42)


def test_client_merges_continuation_pages(monkeypatch):
    class Resp:
        def __init__(self, body):
            self.status_code, self.body, self.text = 200, body, ""

        def json(self):
            return self.body

    bodies = iter([
        {"continue": {"rdcontinue": "x", "continue": "||"},
         "query": {"redirects": [{"from": "Facebook, Inc.", "to": "Meta Platforms"}],
                   "pages": [page("Meta Platforms", ["Facebook, Inc."])]}},
        {"query": {"pages": [page("Meta Platforms", ["Meta (company)"])]}},
    ])
    client = wikipedia.WikimediaClient(user_agent="test")
    monkeypatch.setattr(client, "_get", lambda url, params=None: Resp(next(bodies)))
    found = parse_titles(client.resolve("Facebook, Inc."), "Facebook, Inc.")
    assert found.canonical == "Meta Platforms"
    assert set(found.redirects) == {"Facebook, Inc.", "Meta (company)"}


def _scalar(url, sql, params=()):
    with psycopg.connect(url) as conn:
        return conn.execute(sql, params).fetchone()[0]


def test_load_is_idempotent_and_dwh_sums_redirects(migrated_db):
    client = apple_and_meta()
    status = wikipedia.run(migrated_db, DAYS[0], DAYS[-1], ["AAPL", "META"], client=client)
    assert status == "succeeded"
    # 40 days x (Apple, Apple.com, Meta, Facebook); "Apple Computer" had no views (404, RAW only);
    # AAPL and the motto are not on the hand-checked list, so they are never requested.
    assert {c[0] for c in client.calls} == {"Apple Inc.", "Apple Computer", "Apple.com", "Meta Platforms",
                                            "Facebook, Inc."}
    assert _scalar(migrated_db, "SELECT count(*) FROM stage.wikipedia_pageviews_daily") == 160
    assert _scalar(migrated_db, "SELECT count(*) FROM raw.wikimedia_pageview_response WHERE http_status = 404") == 1
    assert _scalar(migrated_db, """SELECT title_role FROM stage.wikipedia_pageviews_daily
                                    WHERE article_title = 'Facebook, Inc.' LIMIT 1""") == "redirect"

    assert wikipedia.run(migrated_db, DAYS[0], DAYS[-1], ["AAPL", "META"], client=apple_and_meta()) == "succeeded"
    assert _scalar(migrated_db, "SELECT records_written FROM etl.run ORDER BY run_id DESC LIMIT 1") == 0
    assert _scalar(migrated_db, "SELECT count(*) FROM raw.wikimedia_pageview_response") == 5

    assert dwh.run(migrated_db) == "succeeded"
    with psycopg.connect(migrated_db) as conn:
        rows = conn.execute(
            """SELECT s.ticker, d.full_date, a.page_views, a.article_titles, a.views_avg_prev_60d, a.attention_ratio
                 FROM dwh.fact_daily_attention a JOIN dwh.dim_stock s USING (stock_key)
                 JOIN dwh.dim_date d USING (date_key) ORDER BY 1, 2""").fetchall()
        checks = dict(conn.execute(
            "SELECT check_name, failing_rows FROM etl.dq_check_result WHERE check_name LIKE 'attention%'").fetchall())
    assert len(rows) == 80
    meta = [r for r in rows if r[0] == "META"]
    assert {r[2] for r in meta} == {1000} and {r[3] for r in meta} == {2}
    apple_last = [r for r in rows if r[0] == "AAPL"][-1]
    assert apple_last[2] == 5010
    assert float(apple_last[4]) == 1010.0 and float(apple_last[5]) == pytest.approx(5010 / 1010, abs=1e-4)
    # Fewer than 30 earlier days: no baseline yet.
    assert rows[0][4] is None and rows[0][5] is None
    assert checks == {"attention_missing_day": 0, "attention_extreme_spike": 0, "attention_matches_stage": 0}
    assert dwh.run(migrated_db) == "succeeded"
    assert _scalar(migrated_db, """SELECT parameters->'warnings' @> '["fact_daily_attention: 0 rows inserted or changed"]'
                                     FROM etl.run WHERE pipeline = 'dwh' ORDER BY run_id DESC LIMIT 1""")


def test_bad_items_and_failed_titles_make_the_run_partial(migrated_db):
    client = apple_and_meta(broken={"Apple.com"},
                            extra_items={"Meta Platforms": [item("Meta Platforms", DAYS[0], -5),
                                                            item("Meta Platforms", DAYS[-1] + timedelta(days=3), 1)]})
    assert wikipedia.run(migrated_db, DAYS[0], DAYS[-1], ["AAPL", "META"], client=client) == "partial"
    with psycopg.connect(migrated_db) as conn:
        reasons = sorted(r[0] for r in conn.execute("SELECT reason_code FROM etl.rejected_record"))
        error = conn.execute("SELECT error_message FROM etl.run ORDER BY run_id DESC LIMIT 1").fetchone()[0]
        titles = {r[0] for r in conn.execute("SELECT DISTINCT article_title FROM stage.wikipedia_pageviews_daily")}
    assert reasons == ["bad_views", "outside_range"]
    assert "AAPL 'Apple.com'" in error and "2 items quarantined" in error
    assert titles == {"Apple Inc.", "Meta Platforms", "Facebook, Inc."}


def test_default_start_overlaps_last_week(migrated_db):
    wikipedia.run(migrated_db, DAYS[0], DAYS[-1], ["META"], client=apple_and_meta())
    client = apple_and_meta()
    wikipedia.run(migrated_db, None, DAYS[-1] + timedelta(days=2), ["META"], client=client)
    assert {c[1] for c in client.calls} == {DAYS[-1] - timedelta(days=7)}


def _frame(sessions):
    return pd.DataFrame({"ticker": "AAA", "stock_key": 1, "full_date": pd.to_datetime(sessions),
                         "date_key": [int(pd.Timestamp(s).strftime("%Y%m%d")) for s in sessions]})


def test_weekend_views_go_to_monday_and_same_day_is_not_a_feature():
    sessions = ["2023-01-05", "2023-01-06", "2023-01-09"]  # Thu, Fri, Mon
    views = {"2023-01-05": 100, "2023-01-06": 200, "2023-01-07": 300, "2023-01-08": 500, "2023-01-09": 9999}
    attention = pd.DataFrame({"ticker": "AAA", "view_date": pd.to_datetime(list(views)),
                              "page_views": [float(v) for v in views.values()], "attention_ratio": np.nan})
    out = ml.attach_attention(_frame(sessions), attention).set_index("full_date")
    assert out.loc["2023-01-09", "attention_pre"] == pytest.approx((200 + 300 + 500) / 3)
    assert out.loc["2023-01-06", "attention_pre"] == 100
    assert np.isnan(out.loc["2023-01-05", "attention_pre"])
    assert out.loc["2023-01-09", "views_same_day"] == 9999


def test_attention_feature_does_not_look_ahead():
    sessions = pd.bdate_range("2023-01-02", periods=60)
    days = pd.date_range("2022-12-25", sessions[-1])
    rng = np.random.default_rng(3)
    attention = pd.DataFrame({"ticker": "AAA", "view_date": days,
                              "page_views": rng.integers(500, 1500, len(days)).astype(float),
                              "attention_ratio": np.nan})
    frame = _frame(sessions).assign(adj_close=100.0, volume=1e6, ret=rng.normal(0, 1, 60), news_count=0,
                                    sum_score=0.0, positive_count=0, negative_count=0)
    t = sessions[40]
    base = ml.build_features(ml.attach_attention(frame, attention)).set_index("full_date")
    changed = attention.copy()
    changed.loc[changed["view_date"] >= t, "page_views"] *= 50  # the session's own UTC day and later
    after = ml.build_features(ml.attach_attention(frame, changed)).set_index("full_date")
    assert base.loc[t, "log_attention_ratio"] == after.loc[t, "log_attention_ratio"]
    assert base.loc[sessions[41], "log_attention_ratio"] != after.loc[sessions[41], "log_attention_ratio"]


def test_attention_flag_and_buckets():
    from mst_pipeline.analysis import attention_correlations
    from mst_pipeline.decision import attention_table, attention_vs_move
    from tests.test_ml import synthetic

    frame = synthetic(days=200)
    rng = np.random.default_rng(5)
    frame["views_same_day"] = rng.integers(800, 1200, len(frame)).astype(float)
    # Attention ratio tracks the size of the same-day move, so the association must show up.
    frame["attention_ratio_same_day"] = 1 + frame["ret"].abs().fillna(0)
    frame["attention_pre"] = frame["views_same_day"]
    day = frame["full_date"].sort_values().unique()[150]
    hot = (frame["ticker"] == "AAA") & (frame["full_date"] == day)
    frame.loc[hot, "attention_ratio_same_day"] = 3.5
    table = attention_table(frame, day).set_index("ticker")
    assert "Wikipedia views 3.5x normal" in table.loc["AAA", "flag"]
    assert table.loc["AAA", "wiki_attention_ratio"] == 3.5

    data = ml.build_features(frame)
    buckets = attention_vs_move(data)
    assert set(buckets["attention"]) == {"same UTC day", "days before session"}
    same = buckets[buckets["attention"] == "same UTC day"].set_index("bucket")
    assert same.loc["5 highest", "mean_abs_return_same_pct"] > same.loc["1 lowest", "mean_abs_return_same_pct"]
    corr = attention_correlations(data).set_index("stock")
    assert corr.loc["ALL (pooled)", "rho_same_day_abs_return"] > 0.9


def test_keep_listed_skips_titles_that_no_longer_redirect():
    found = wikipedia.Titles("Meta Platforms", ("Facebook, Inc.", "Move fast and break things (motto)"))
    kept, gone = wikipedia.keep_listed(found, ["Facebook, Inc.", "Facebook Inc."])
    assert kept.redirects == ("Facebook, Inc.",) and gone == ["Facebook Inc."]


def test_unlisted_stage_rows_are_not_counted(migrated_db):
    """Rows of a title loaded earlier but not on the list stay in STAGE and are left out of the DWH."""
    wikipedia.run(migrated_db, DAYS[0], DAYS[-1], ["META"], client=apple_and_meta())
    with psycopg.connect(migrated_db) as conn:
        run_id, raw_id = conn.execute("SELECT run_id, raw_id FROM stage.wikipedia_pageviews_daily LIMIT 1").fetchone()
        conn.execute("""INSERT INTO stage.wikipedia_pageviews_daily
                            (ticker, article_title, view_date, views, title_role, raw_id, run_id)
                        VALUES ('META', 'Move fast and break things (motto)', %s, 5000, 'redirect', %s, %s)""",
                     (DAYS[0], raw_id, run_id))
    assert dwh.run(migrated_db) == "succeeded"
    assert _scalar(migrated_db, """SELECT a.page_views FROM dwh.fact_daily_attention a
                                     JOIN dwh.dim_stock s USING (stock_key) WHERE s.ticker = 'META'
                                      AND a.date_key = %s""", (int(DAYS[0].strftime("%Y%m%d")),)) == 1000
    warning = _scalar(migrated_db, """SELECT parameters->>'warnings' FROM etl.run
                                       WHERE pipeline = 'attention' ORDER BY run_id DESC LIMIT 1""")
    assert "listed titles no longer redirect" in warning and "Facebook Inc." in warning
