"""Next-day direction experiment: does news sentiment add predictive information
over price history alone?

Question (analytical question 5): using only what is known at the close of
trading session t, predict whether the stock's adjusted close rises from t to
the next trading day. This measures association and predictive value, never
causation.

Design
- Target: up = adj-close return from t to the next trading day > 0. A zero
  return counts as "not up" (spec section 6); it is rare for these stocks.
- Features at t: price/volume history up to t, and news assigned to sessions up
  to t. Session rule v1 assigns an article to session t only if it was
  published before the 16:00 close of t (or, for day-level history news, dated
  before t), so all features are known at the close of t.
- One pooled model across the ten stocks.
- Walk-forward evaluation with an expanding training window: each test period
  (a quarter for the history window, a month for the live window) is predicted
  by a model trained only on earlier rows, and training rows whose target day
  falls inside the test period are purged.
- Models: majority-class and previous-day-direction baselines, logistic
  regression on price features, logistic regression on price + sentiment
  features, random forest on price + sentiment, and logistic regressions with
  Wikipedia attention (price + attention, price + sentiment + attention).
  Comparing each logistic regression with the price-only one isolates what
  sentiment or attention adds.
- Attention at t: mean daily Wikipedia views over the UTC days after the
  previous session up to the day before t (a UTC day ends at 19:00/20:00 New
  York, after the close, so day t itself is not known at the close of t),
  relative to the previous 20 sessions. Missing attention counts as normal (0).
- Days without news get news_count 0, has_news 0 and sentiment features 0; the
  has_news flag lets the model tell "no news" from "neutral news".

Results are appended to dwh.ml_experiment / fact_prediction / fact_model_metric
and printed. Run from the pipeline folder:
  python -m mst_pipeline.ml [--window history_2021_2023|live_alpaca|all_2021_today] [--variant title]
"""

from __future__ import annotations

import argparse
import logging
import math
from dataclasses import dataclass

import numpy as np
import pandas as pd
import psycopg

from mst_pipeline.env import database_conninfo, load_env_file
from mst_pipeline.run_log import RunCounts, finish_run, start_run
from mst_pipeline.sentiment import MODEL_ID, MODEL_REVISION

log = logging.getLogger(__name__)

WINDOWS = {
    # window -> (first feature date, last feature date, test period, training periods before first test)
    "history_2021_2023": ("2021-01-01", "2023-12-31", "Q", 4),
    "live_alpaca": ("2026-04-29", "2027-12-31", "M", 3),
    # Attention covers the news gap too. Sentiment features are 0 (has_news 0)
    # on gap days, so read sentiment results only in the two news windows.
    "all_2021_today": ("2021-01-01", "2027-12-31", "Q", 4),
}
PRICE_FEATURES = ["ret_0", "ret_1", "ret_2", "ret_5d", "volatility_10d", "volume_ratio_20d"]
SENTIMENT_FEATURES = ["has_news", "log_news_count", "avg_score", "pos_share", "neg_share",
                      "avg_score_3d", "log_news_count_3d"]
ATTENTION_FEATURES = ["log_attention_ratio"]
TARGET_RULE = "up = adj_close return from session t to the next trading day > 0 (zero counts as not up)"
SEED = 42


def load_frame(conn, model_key: int) -> pd.DataFrame:
    """Every stock-day with price and news summed over sources (no date filter:
    rolling features need history before the window)."""
    cur = conn.execute(
        """SELECT s.ticker, s.stock_key, p.date_key, d.full_date, p.adj_close_price::float8 AS adj_close,
                  p.volume::float8 AS volume, p.daily_return_pct::float8 AS ret,
                  coalesce(n.news_count, 0) AS news_count, coalesce(n.sum_score, 0)::float8 AS sum_score,
                  coalesce(n.pos, 0) AS positive_count, coalesce(n.neg, 0) AS negative_count
             FROM dwh.fact_stock_price p
             JOIN dwh.dim_stock s USING (stock_key)
             JOIN dwh.dim_date d USING (date_key)
             LEFT JOIN (SELECT stock_key, date_key, sum(news_count) AS news_count,
                               sum(sum_sentiment_score) AS sum_score, sum(positive_count) AS pos,
                               sum(negative_count) AS neg
                          FROM dwh.fact_daily_sentiment WHERE model_key = %s
                         GROUP BY stock_key, date_key) n USING (stock_key, date_key)
            ORDER BY s.ticker, p.date_key""",
        (model_key,),
    )
    frame = pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])
    frame["full_date"] = pd.to_datetime(frame["full_date"])
    return attach_attention(frame, load_attention(conn))


def load_attention(conn) -> pd.DataFrame:
    """Wikipedia views per stock and UTC calendar day."""
    cur = conn.execute(
        """SELECT s.ticker, d.full_date AS view_date, a.page_views::float8 AS page_views,
                  a.attention_ratio::float8 AS attention_ratio
             FROM dwh.fact_daily_attention a
             JOIN dwh.dim_stock s USING (stock_key)
             JOIN dwh.dim_date d USING (date_key)""")
    attention = pd.DataFrame(cur.fetchall(), columns=["ticker", "view_date", "page_views", "attention_ratio"])
    attention["view_date"] = pd.to_datetime(attention["view_date"])
    return attention


def attach_attention(frame: pd.DataFrame, attention: pd.DataFrame) -> pd.DataFrame:
    """Add to each stock-session row
    - attention_pre: mean daily views of the UTC days strictly before the
      session and after the previous one (weekend days go to Monday). Known
      before the session opens, so usable as a feature at the close.
    - views_same_day / attention_ratio_same_day: the UTC day with the session's
      date. It ends after the close, so it is for monitoring and association
      only, never a prediction feature."""
    frame = frame.copy()
    if attention.empty:
        frame["attention_pre"] = np.nan
        frame["views_same_day"] = np.nan
        frame["attention_ratio_same_day"] = np.nan
        return frame
    parts = []
    for ticker, g in frame.sort_values("full_date").groupby("ticker", sort=False):
        a = attention[attention["ticker"] == ticker].sort_values("view_date")
        sessions = g[["full_date"]].rename(columns={"full_date": "session"})
        mapped = pd.merge_asof(a, sessions, left_on="view_date", right_on="session",
                               direction="forward", allow_exact_matches=False)
        pre = mapped.dropna(subset=["session"]).groupby("session")["page_views"].mean()
        same = a.set_index("view_date")
        g = g.copy()
        g["attention_pre"] = g["full_date"].map(pre)
        g["views_same_day"] = g["full_date"].map(same["page_views"])
        g["attention_ratio_same_day"] = g["full_date"].map(same["attention_ratio"])
        parts.append(g)
    return pd.concat(parts, ignore_index=True)


def build_features(frame: pd.DataFrame) -> pd.DataFrame:
    """Features at t and the t -> next-day target, per stock. Every feature is a
    function of rows at or before t only (backward-looking windows)."""
    parts = []
    for _, g in frame.sort_values(["ticker", "full_date"]).groupby("ticker", sort=False):
        g = g.copy()
        r = g["ret"]
        g["ret_0"] = r
        g["ret_1"] = r.shift(1)
        g["ret_2"] = r.shift(2)
        g["ret_5d"] = r.rolling(5).sum()
        g["volatility_10d"] = r.rolling(10).std()
        g["volume_ratio_20d"] = np.log(g["volume"] / g["volume"].shift(1).rolling(20).mean())
        n = g["news_count"].astype(float)
        g["has_news"] = (n > 0).astype(float)
        g["log_news_count"] = np.log1p(n)
        g["avg_score"] = np.where(n > 0, g["sum_score"] / n.where(n > 0, 1), 0.0)
        g["pos_share"] = np.where(n > 0, g["positive_count"] / n.where(n > 0, 1), 0.0)
        g["neg_share"] = np.where(n > 0, g["negative_count"] / n.where(n > 0, 1), 0.0)
        n3 = n.rolling(3, min_periods=1).sum()
        s3 = g["sum_score"].rolling(3, min_periods=1).sum()
        g["avg_score_3d"] = np.where(n3 > 0, s3 / n3.where(n3 > 0, 1), 0.0)
        g["log_news_count_3d"] = np.log1p(n3)
        att = g["attention_pre"] if "attention_pre" in g else pd.Series(np.nan, index=g.index)
        normal = att.shift(1).rolling(20, min_periods=10).mean()
        g["log_attention_ratio"] = np.log(att / normal.where(normal > 0)).fillna(0.0)
        # Target: the next row of the same stock is the next trading day with a price.
        g["target_return"] = r.shift(-1)
        g["target_date"] = g["full_date"].shift(-1)
        g["target_date_key"] = g["date_key"].shift(-1)
        parts.append(g)
    out = pd.concat(parts, ignore_index=True).replace([np.inf, -np.inf], np.nan)
    out = out.dropna(subset=PRICE_FEATURES + ["target_return"])
    out["up"] = (out["target_return"] > 0).astype(int)
    out["target_date_key"] = out["target_date_key"].astype(int)
    return out


@dataclass(frozen=True)
class Fold:
    number: int
    test_start: pd.Timestamp
    test_end: pd.Timestamp  # exclusive


def make_folds(dates: pd.Series, period: str, min_train_periods: int) -> list[Fold]:
    periods = dates.dt.to_period(period).drop_duplicates().sort_values().tolist()
    folds = []
    for i, p in enumerate(periods[min_train_periods:], start=1):
        folds.append(Fold(i, p.start_time, (p + 1).start_time))
    return folds


def split(data: pd.DataFrame, fold: Fold) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Train on rows whose target is known before the test period starts."""
    train = data[data["target_date"] < fold.test_start]
    test = data[(data["full_date"] >= fold.test_start) & (data["full_date"] < fold.test_end)]
    return train, test


def model_specs():
    from sklearn.ensemble import RandomForestClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    def logreg():
        return make_pipeline(StandardScaler(), LogisticRegression(C=1.0, max_iter=2000))

    return [
        ("baseline_majority", "none", "Predicts the majority class of the training rows.", None),
        ("baseline_previous_day", "ret_0", "Predicts up when session t itself closed up.", None),
        ("logreg", "price", "Logistic regression on price and volume features.", (logreg, PRICE_FEATURES)),
        ("logreg", "price_sentiment", "Logistic regression on price, volume and sentiment features.",
         (logreg, PRICE_FEATURES + SENTIMENT_FEATURES)),
        ("random_forest", "price_sentiment", "Random forest (300 trees, depth 5, leaf 50) on price, volume "
         "and sentiment features.",
         (lambda: RandomForestClassifier(n_estimators=300, max_depth=5, min_samples_leaf=50,
                                         random_state=SEED, n_jobs=-1),
          PRICE_FEATURES + SENTIMENT_FEATURES)),
        ("logreg", "price_attention", "Logistic regression on price, volume and Wikipedia attention features.",
         (logreg, PRICE_FEATURES + ATTENTION_FEATURES)),
        ("logreg", "price_sentiment_attention",
         "Logistic regression on price, volume, sentiment and Wikipedia attention features.",
         (logreg, PRICE_FEATURES + SENTIMENT_FEATURES + ATTENTION_FEATURES)),
    ]


def predict(name: str, spec, train: pd.DataFrame, test: pd.DataFrame) -> np.ndarray:
    """Probability of up for each test row, fitted on train only."""
    if name == "baseline_majority":
        share = train["up"].mean()
        return np.full(len(test), 1.0 if share >= 0.5 else 0.0)
    if name == "baseline_previous_day":
        return (test["ret_0"] > 0).astype(float).to_numpy()
    factory, features = spec
    model = factory()
    model.fit(train[features], train["up"])
    return model.predict_proba(test[features])[:, 1]


def metrics(y: np.ndarray, prob: np.ndarray) -> dict[str, float | None]:
    from sklearn.metrics import accuracy_score, f1_score, precision_score, recall_score, roc_auc_score

    pred = (prob >= 0.5).astype(int)
    both = len(set(y.tolist())) == 2
    return {
        "accuracy": accuracy_score(y, pred),
        "precision": precision_score(y, pred, zero_division=0),
        "recall": recall_score(y, pred, zero_division=0),
        "f1": f1_score(y, pred, zero_division=0),
        # Undefined for one-class folds and meaningless for constant predictions.
        "roc_auc": roc_auc_score(y, prob) if both and len(set(prob.tolist())) > 1 else None,
        "n_test": float(len(y)),
        "share_up": float(y.mean()) if len(y) else None,
    }


def evaluate(data: pd.DataFrame, folds: list[Fold]):
    """Walk-forward predictions and metrics for every model. Pure: no database."""
    predictions, scores = [], []
    for name, feature_set, description, spec in model_specs():
        pooled_y, pooled_p = [], []
        for fold in folds:
            train, test = split(data, fold)
            if test.empty or train["up"].nunique() < 2:
                continue
            prob = predict(name, spec, train, test)
            pooled_y.append(test["up"].to_numpy())
            pooled_p.append(prob)
            predictions.append(pd.DataFrame({
                "model_name": name, "feature_set": feature_set, "stock_key": test["stock_key"].to_numpy(),
                "date_key": test["date_key"].to_numpy(), "target_date_key": test["target_date_key"].to_numpy(),
                "fold": fold.number, "prob_up": prob, "actual_up": test["up"].to_numpy().astype(bool),
                "actual_return_pct": test["target_return"].to_numpy()}))
            for metric, value in metrics(test["up"].to_numpy(), prob).items():
                scores.append((name, feature_set, description, fold.number, fold.test_start.date(),
                               (fold.test_end - pd.Timedelta(days=1)).date(), metric, value))
        if pooled_y:
            y, p = np.concatenate(pooled_y), np.concatenate(pooled_p)
            first, last = folds[0], folds[-1]
            for metric, value in metrics(y, p).items():
                scores.append((name, feature_set, description, 0, first.test_start.date(),
                               (last.test_end - pd.Timedelta(days=1)).date(), metric, value))
    preds = pd.concat(predictions, ignore_index=True) if predictions else pd.DataFrame()
    return preds, scores


def sentiment_model_key(conn, variant: str) -> int:
    row = conn.execute(
        """SELECT model_key FROM dwh.dim_sentiment_model
            WHERE model_id = %s AND model_revision = %s AND text_variant = %s""",
        (MODEL_ID, MODEL_REVISION, variant)).fetchone()
    if not row:
        raise SystemExit(f"No sentiment model {MODEL_ID}@{MODEL_REVISION[:8]} variant {variant!r} in the DWH: "
                         "run mst_pipeline.sentiment and mst_pipeline.dwh first")
    return row[0]


def summary_table(scores) -> str:
    pooled = {(n, f, m): v for n, f, _, fold, _, _, m, v in scores if fold == 0}
    models = sorted({(n, f) for n, f, _ in pooled})
    n_test = next((v for (_, _, m), v in pooled.items() if m == "n_test"), 0) or 0
    se = math.sqrt(0.25 / n_test) if n_test else float("nan")
    lines = [f"Pooled walk-forward results, {int(n_test)} test rows "
             f"(standard error of an accuracy near 0.5: {se:.3f})",
             f"{'model':<24}{'features':<18}{'accuracy':>9}{'f1':>7}{'roc_auc':>9}"]
    for n, f in models:
        auc = pooled.get((n, f, "roc_auc"))
        lines.append(f"{n:<24}{f:<18}{pooled[(n, f, 'accuracy')]:>9.3f}{pooled[(n, f, 'f1')]:>7.3f}"
                     f"{(f'{auc:.3f}' if auc is not None else '-'):>9}")
    return "\n".join(lines)


def store(conn, run_id: int, window: str, model_key: int, period: str, preds: pd.DataFrame, scores) -> int:
    experiment_key = conn.execute(
        """INSERT INTO dwh.ml_experiment (run_id, news_window, sentiment_model_key, target_rule, split_rule,
                                          feature_notes)
           VALUES (%s, %s, %s, %s, %s, %s) RETURNING experiment_key""",
        (run_id, window, model_key, TARGET_RULE,
         f"walk-forward, expanding window, test period {period}, training rows with target in the test "
         f"period purged",
         f"price: {', '.join(PRICE_FEATURES)}; sentiment: {', '.join(SENTIMENT_FEATURES)}; "
         f"attention: {', '.join(ATTENTION_FEATURES)} (UTC days before session t vs previous 20 sessions, "
         f"0 when unknown); no-news days have sentiment features 0 and has_news 0"),
    ).fetchone()[0]
    keys = {}
    for name, feature_set, description, *_ in scores:
        if (name, feature_set) not in keys:
            keys[(name, feature_set)] = conn.execute(
                """INSERT INTO dwh.dim_ml_model (model_name, feature_set, description) VALUES (%s, %s, %s)
                   ON CONFLICT ON CONSTRAINT dim_ml_model_uq DO UPDATE SET description = EXCLUDED.description
                   RETURNING ml_model_key""", (name, feature_set, description)).fetchone()[0]
    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO dwh.fact_model_metric
                   (experiment_key, ml_model_key, fold, test_start, test_end, metric_name, metric_value)
               VALUES (%s, %s, %s, %s, %s, %s, %s)""",
            [(experiment_key, keys[(n, f)], fold, start, end, m, None if v is None else round(float(v), 6))
             for n, f, _, fold, start, end, m, v in scores])
        cur.executemany(
            """INSERT INTO dwh.fact_prediction
                   (experiment_key, ml_model_key, stock_key, date_key, target_date_key, fold, prob_up,
                    predicted_up, actual_up, actual_return_pct)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            [(experiment_key, keys[(r.model_name, r.feature_set)], int(r.stock_key), int(r.date_key),
              int(r.target_date_key), int(r.fold), round(float(r.prob_up), 8), bool(r.prob_up >= 0.5),
              bool(r.actual_up), round(float(r.actual_return_pct), 6))
             for r in preds.itertuples()])
    return experiment_key


def run(conninfo: str, window: str = "history_2021_2023", variant: str = "title") -> str:
    if window not in WINDOWS:
        raise SystemExit(f"--window must be one of {list(WINDOWS)}")
    first, last, period, min_train = WINDOWS[window]
    with psycopg.connect(conninfo) as conn:
        model_key = sentiment_model_key(conn, variant)
    run_id = start_run(conninfo, "ml", "direction_experiment", None,
                       {"window": window, "text_variant": variant, "seed": SEED})
    counts = RunCounts()
    try:
        with psycopg.connect(conninfo) as conn:
            data = build_features(load_frame(conn, model_key))
            data = data[(data["full_date"] >= first) & (data["full_date"] <= last)].reset_index(drop=True)
            counts.read = len(data)
            folds = make_folds(data["full_date"], period, min_train)
            if not folds:
                raise RuntimeError(f"not enough data in {window} for walk-forward evaluation "
                                   f"({len(data)} rows, need more than {min_train} {period} periods)")
            preds, scores = evaluate(data, folds)
            with conn.transaction():
                experiment_key = store(conn, run_id, window, model_key, period, preds, scores)
            counts.written = len(preds)
    except Exception as exc:
        finish_run(conninfo, run_id, "failed", counts, f"{type(exc).__name__}: {exc}")
        raise
    table = summary_table(scores)
    counts.warnings.append(f"experiment {experiment_key}")
    finish_run(conninfo, run_id, "succeeded", counts)
    print(f"Experiment {experiment_key} ({window}, {len(folds)} folds)\n{table}")
    return "succeeded"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--window", default="history_2021_2023", choices=list(WINDOWS))
    parser.add_argument("--variant", default="title")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    load_env_file()
    run(database_conninfo(), args.window, args.variant)


if __name__ == "__main__":
    main()
