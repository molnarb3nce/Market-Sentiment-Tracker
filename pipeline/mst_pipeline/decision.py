"""Decision-support calculations shared by the viewer and the analysis report.

Decision maker: an analyst or risk manager covering the ten stocks. Questions:
  1. Which stocks have unusual news flow or sentiment today (attention list)?
  2. Do heavy-news days come with bigger price moves (volatility), even if the
     direction is not predictable?
All functions take the stock-day frame from mst_pipeline.ml.load_frame and use
only data up to the as-of session for "today" figures (no look-ahead).
"""

from __future__ import annotations

import numpy as np
import pandas as pd

LOOKBACK = 60          # sessions used as each stock's own "normal"
VOLUME_FLAG = 2.0      # articles today >= 2x the stock's average -> unusual
SENTIMENT_FLAG = 2.0   # |z| of today's sentiment vs the stock's own days with news
ATTENTION_FLAG = 2.0   # Wikipedia views on the session's UTC day >= 2x the previous 60 days' mean


def attention_table(frame: pd.DataFrame, as_of, lookback: int = LOOKBACK) -> pd.DataFrame:
    """One row per stock for session `as_of`: today's news and sentiment against
    the stock's previous `lookback` sessions. Baselines exclude today."""
    as_of = pd.Timestamp(as_of)
    rows = []
    for ticker, g in frame[frame["full_date"] <= as_of].sort_values("full_date").groupby("ticker"):
        if g.empty or g["full_date"].iloc[-1] != as_of:
            continue
        today, past = g.iloc[-1], g.iloc[-lookback - 1:-1]
        n = int(today["news_count"])
        avg_n = past["news_count"].mean() if len(past) else np.nan
        with_news = past[past["news_count"] > 0]
        daily = with_news["sum_score"] / with_news["news_count"]
        score = today["sum_score"] / n if n else np.nan
        z = (score - daily.mean()) / daily.std() if n and len(daily) >= 10 and daily.std() > 0 else np.nan
        volume_ratio = n / avg_n if avg_n and avg_n > 0 else np.nan
        reasons = []
        if volume_ratio >= VOLUME_FLAG:
            reasons.append(f"news volume {volume_ratio:.1f}x normal")
        if abs(z) >= SENTIMENT_FLAG:
            reasons.append(f"sentiment {'well above' if z > 0 else 'well below'} normal (z={z:+.1f})")
        views = today.get("views_same_day", np.nan)
        attention = today.get("attention_ratio_same_day", np.nan)
        if pd.notna(attention) and attention >= ATTENTION_FLAG:
            reasons.append(f"Wikipedia views {attention:.1f}x normal")
        rows.append({"ticker": ticker, "articles_today": n, "avg_articles": round(avg_n, 2),
                     "volume_ratio": round(volume_ratio, 2) if pd.notna(volume_ratio) else None,
                     "sentiment_today": round(score, 3) if pd.notna(score) else None,
                     "sentiment_normal": round(daily.mean(), 3) if len(daily) else None,
                     "sentiment_z": round(z, 2) if pd.notna(z) else None,
                     "return_today_pct": round(today["ret"], 2) if pd.notna(today["ret"]) else None,
                     "wiki_views_today": int(views) if pd.notna(views) else None,
                     "wiki_attention_ratio": round(attention, 2) if pd.notna(attention) else None,
                     "flag": "; ".join(reasons)})
    out = pd.DataFrame(rows)
    if out.empty:
        return out
    out["needs_attention"] = out["flag"] != ""
    return out.sort_values(["needs_attention", "volume_ratio"], ascending=False, na_position="last")


def volume_vs_move(features: pd.DataFrame, buckets: int = 5) -> pd.DataFrame:
    """Mean absolute same-session and next-session return by news-volume bucket.

    Volume is relative to each stock's own trailing 20-session average (computed
    from earlier sessions only), so a heavily covered stock is not always "high".
    Bucket 0 holds days without news."""
    columns = ["bucket", "stock_days", "avg_rel_volume", "mean_abs_return_same_pct", "mean_abs_return_next_pct"]
    parts = []
    for _, g in features.sort_values("full_date").groupby("ticker"):
        g = g.copy()
        normal = g["news_count"].shift(1).rolling(20, min_periods=10).mean()
        g["rel_volume"] = g["news_count"] / normal.where(normal > 0)
        parts.append(g)
    if not parts:
        return pd.DataFrame(columns=columns)
    data = pd.concat(parts).dropna(subset=["rel_volume", "target_return", "ret_0"])
    if data.empty:
        return pd.DataFrame(columns=columns)
    has_news = data["news_count"] > 0
    data["bucket"] = "0 no news"
    if has_news.sum() >= buckets:
        ranks = pd.qcut(data.loc[has_news, "rel_volume"].rank(method="first"), buckets, labels=False)
        data.loc[has_news, "bucket"] = [f"{int(b) + 1} {'lowest' if b == 0 else 'highest' if b == buckets - 1 else ''}"
                                        .strip() for b in ranks]
    return (data.assign(abs_same=data["ret_0"].abs(), abs_next=data["target_return"].abs())
            .groupby("bucket")
            .agg(stock_days=("abs_same", "size"), avg_rel_volume=("rel_volume", "mean"),
                 mean_abs_return_same_pct=("abs_same", "mean"), mean_abs_return_next_pct=("abs_next", "mean"))
            .round(3).reset_index())


def attention_vs_move(features: pd.DataFrame, buckets: int = 5) -> pd.DataFrame:
    """Mean absolute same-session return by Wikipedia attention bucket.

    Two views of attention: the session's own UTC day (contemporaneous: it ends
    after the close, so views can be a reaction to the move) and the UTC days
    before the session (known before the open). Buckets are quintiles of the
    attention ratio pooled over stocks; the ratio is relative to each stock's
    own recent normal, so a heavily viewed company is not always "high"."""
    columns = ["attention", "bucket", "stock_days", "avg_ratio", "mean_abs_return_same_pct"]
    data = features.assign(prior=np.exp(features["log_attention_ratio"]).where(features["log_attention_ratio"] != 0))
    out = []
    for label, col in [("same UTC day", "attention_ratio_same_day"), ("days before session", "prior")]:
        part = data.dropna(subset=[col, "ret_0"])
        if len(part) < buckets:
            continue
        ranks = pd.qcut(part[col].rank(method="first"), buckets, labels=False)
        grouped = (part.assign(bucket=[f"{int(b) + 1} {'lowest' if b == 0 else 'highest' if b == buckets - 1 else ''}"
                                       .strip() for b in ranks], abs_ret=part["ret_0"].abs())
                   .groupby("bucket")
                   .agg(stock_days=("abs_ret", "size"), avg_ratio=(col, "mean"),
                        mean_abs_return_same_pct=("abs_ret", "mean"))
                   .round(3).reset_index())
        grouped.insert(0, "attention", label)
        out.append(grouped)
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame(columns=columns)
