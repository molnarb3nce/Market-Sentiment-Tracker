"""Direction experiment: leakage, fold construction and a run on synthetic data."""

import numpy as np
import pandas as pd
import psycopg
import pytest

from mst_pipeline import ml


def synthetic(days=750, tickers=("AAA", "BBB"), signal=True, seed=0):
    """Random-walk prices; when signal is set, news sentiment at t predicts the sign of the t+1 return."""
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range("2021-01-04", periods=days)
    rows = []
    for k, t in enumerate(tickers, start=1):
        score = rng.uniform(-1, 1, days)
        news = rng.integers(0, 4, days)
        noise = rng.normal(0, 1, days)
        ret = noise.copy()
        if signal:
            ret[1:] = np.where(news[:-1] > 0, 2.0 * np.sign(score[:-1]) + 0.5 * noise[1:], noise[1:])
        price = 100 * np.cumprod(1 + ret / 100)
        for i, d in enumerate(dates):
            rows.append({"ticker": t, "stock_key": k, "date_key": int(d.strftime("%Y%m%d")), "full_date": d,
                         "adj_close": price[i], "volume": float(rng.integers(1e6, 2e6)),
                         "ret": np.nan if i == 0 else ret[i], "news_count": int(news[i]),
                         "sum_score": float(score[i] * news[i]),
                         "positive_count": int(news[i] if score[i] > 0.3 else 0),
                         "negative_count": int(news[i] if score[i] < -0.3 else 0)})
    return pd.DataFrame(rows)


def test_features_do_not_look_ahead():
    frame = synthetic(days=80)
    base = ml.build_features(frame)
    cutoff = frame["full_date"].sort_values().unique()[50]
    changed = frame.copy()
    future = changed["full_date"] > cutoff
    changed.loc[future, ["ret", "volume", "news_count", "sum_score", "positive_count", "negative_count"]] = \
        [5.0, 9e9, 7, -7.0, 0, 7]
    after = ml.build_features(changed)
    cols = ml.PRICE_FEATURES + ml.SENTIMENT_FEATURES
    left = base[base["full_date"] <= cutoff].set_index(["ticker", "full_date"])[cols]
    right = after[after["full_date"] <= cutoff].set_index(["ticker", "full_date"])[cols]
    pd.testing.assert_frame_equal(left, right)
    # ...while the target of the cutoff day does see the next day, as it must.
    t = (base["full_date"] == cutoff) & (base["ticker"] == "AAA")
    assert base.loc[t, "target_return"].iloc[0] != after.loc[t, "target_return"].iloc[0]


def test_target_is_next_row_of_same_stock():
    data = ml.build_features(synthetic(days=40))
    aaa = data[data["ticker"] == "AAA"].reset_index(drop=True)
    assert (aaa["target_date"].iloc[:-1].to_numpy() == aaa["full_date"].iloc[1:].to_numpy()).all()
    assert (aaa["target_return"].iloc[:-1].to_numpy() == aaa["ret_0"].iloc[1:].to_numpy()).all()
    assert set(data["up"]) <= {0, 1}


def test_no_news_is_not_neutral():
    frame = synthetic(days=40)
    frame.loc[30, ["news_count", "sum_score"]] = [0, 0.0]
    data = ml.build_features(frame).set_index(["ticker", "full_date"])
    row = data.loc[("AAA", frame.loc[30, "full_date"])]
    assert row["has_news"] == 0 and row["avg_score"] == 0 and row["log_news_count"] == 0


def test_folds_train_strictly_before_test():
    data = ml.build_features(synthetic(days=500))
    folds = ml.make_folds(data["full_date"], "Q", 4)
    assert folds[0].test_start == pd.Timestamp("2022-01-01")
    for fold in folds:
        train, test = ml.split(data, fold)
        assert train["target_date"].max() < fold.test_start
        assert test["full_date"].min() >= fold.test_start and test["full_date"].max() < fold.test_end


def test_sentiment_signal_is_found_and_absent_signal_is_not():
    data = ml.build_features(synthetic(days=750))
    folds = ml.make_folds(data["full_date"], "Q", 4)
    _, scores = ml.evaluate(data, folds)
    acc = {(n, f): v for n, f, _, fold, _, _, m, v in scores if fold == 0 and m == "accuracy"}
    assert acc[("logreg", "price_sentiment")] > acc[("logreg", "price")] + 0.1

    noise = ml.build_features(synthetic(days=750, signal=False, seed=1))
    _, scores = ml.evaluate(noise, ml.make_folds(noise["full_date"], "Q", 4))
    acc = {(n, f): v for n, f, _, fold, _, _, m, v in scores if fold == 0 and m == "accuracy"}
    assert abs(acc[("logreg", "price_sentiment")] - 0.5) < 0.06


def test_run_against_database(migrated_db):
    frame = synthetic(days=780, tickers=("AAPL", "MSFT"))
    frame = frame[frame["full_date"] <= "2023-12-29"]
    with psycopg.connect(migrated_db) as conn:
        keys = dict(conn.execute("SELECT ticker, stock_key FROM dwh.dim_stock").fetchall())
        conn.execute("""INSERT INTO etl.run (pipeline, step) VALUES ('test', 'seed')""")
        model = conn.execute("""INSERT INTO dwh.dim_sentiment_model (model_id, model_revision, text_variant,
                                score_formula) VALUES (%s, %s, 'title', 'p_positive - p_negative')
                                RETURNING model_key""", (ml.MODEL_ID, ml.MODEL_REVISION)).fetchone()[0]
        src = conn.execute("SELECT source_key FROM dwh.dim_source WHERE source_code = 'yfinance'").fetchone()[0]
        news_src = conn.execute("SELECT source_key FROM dwh.dim_source "
                                "WHERE source_code = 'hf_fnspid_news'").fetchone()[0]
        for r in frame.itertuples():
            sk = keys[r.ticker]
            conn.execute("""INSERT INTO dwh.fact_stock_price VALUES (%s, %s, %s, 1, 1, 1, 1, %s, %s, %s)""",
                         (r.date_key, sk, src, r.adj_close, int(r.volume), None if np.isnan(r.ret) else r.ret))
            if r.news_count:
                neu = r.news_count - r.positive_count - r.negative_count
                avg = r.sum_score / r.news_count
                conn.execute("""INSERT INTO dwh.fact_daily_sentiment VALUES
                                (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 0.3, 0.3, 0.4)""",
                             (sk, r.date_key, news_src, model, r.news_count, r.positive_count,
                              r.negative_count, neu, r.sum_score, round(avg, 8)))
    assert ml.run(migrated_db) == "succeeded"
    with psycopg.connect(migrated_db) as conn:
        n_models = conn.execute("SELECT count(*) FROM dwh.dim_ml_model").fetchone()[0]
        pooled = conn.execute("""SELECT count(*) FROM dwh.v_latest_model_metric
                                  WHERE fold = 0 AND metric_name = 'accuracy'""").fetchone()[0]
        bad = conn.execute("SELECT count(*) FROM dwh.fact_prediction WHERE target_date_key <= date_key").fetchone()[0]
        preds = conn.execute("SELECT count(*) FROM dwh.v_latest_prediction").fetchone()[0]
    assert n_models == 5 and pooled == 5 and bad == 0 and preds > 0


def test_run_without_sentiment_model_explains(migrated_db):
    with pytest.raises(SystemExit, match="run mst_pipeline.sentiment"):
        ml.run(migrated_db)


def test_correlations_report_shape():
    from mst_pipeline.analysis import correlations

    data = ml.build_features(synthetic(days=300))
    corr = correlations(data).set_index("stock")
    assert list(corr.index) == ["ALL (pooled)", "AAA", "BBB"]
    assert corr.loc["ALL (pooled)", "days_with_news"] == (data["has_news"] > 0).sum()
    # Synthetic signal lives in the next-session return, not the same session.
    assert corr.loc["ALL (pooled)", "rho_next_session"] > 0.3
    assert abs(corr.loc["ALL (pooled)", "rho_same_session"]) < corr.loc["ALL (pooled)", "band_95"] * 1.5


def test_attention_table_flags_unusual_day_without_look_ahead():
    from mst_pipeline.decision import attention_table

    frame = synthetic(days=120)
    frame.loc[:, "news_count"] = 2
    frame.loc[:, "sum_score"] = 0.2 + 0.05 * np.sin(np.arange(len(frame)))
    day = frame["full_date"].sort_values().unique()[100]
    hot = (frame["ticker"] == "AAA") & (frame["full_date"] == day)
    frame.loc[hot, ["news_count", "sum_score"]] = [10, -8.0]  # 5x volume, sentiment -0.8
    future = frame["full_date"] > day
    before = attention_table(frame, day).set_index("ticker")
    frame.loc[future, ["news_count", "sum_score"]] = [99, 50.0]
    after = attention_table(frame, day).set_index("ticker")
    pd.testing.assert_frame_equal(before, after)
    assert before.loc["AAA", "needs_attention"] and "news volume 5.0x" in before.loc["AAA", "flag"]
    assert before.loc["AAA", "sentiment_z"] < -2
    assert not before.loc["BBB", "needs_attention"]


def test_volume_vs_move_buckets():
    from mst_pipeline.decision import volume_vs_move

    data = ml.build_features(synthetic(days=300))
    out = volume_vs_move(data).set_index("bucket")
    assert "0 no news" in out.index and "5 highest" in out.index and "1 lowest" in out.index
    assert out["stock_days"].sum() <= len(data)
