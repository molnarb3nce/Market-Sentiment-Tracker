"""Descriptive association report: news volume and sentiment vs returns.

Writes reports/association_<window>.md (git-ignored output folder) with
- article counts per source and stock;
- Spearman rank correlation between a stock-day's average sentiment and
  (a) the return of the same session t and (b) the next session's return.

(a) is association only: news assigned to session t can be a reaction to
price moves earlier that day. (b) uses only information known at the close of
t. Neither says anything about causation. Only stock-days with at least one
article are used, so the sample is days with news coverage, not all days.

Run from the pipeline folder:  python -m mst_pipeline.analysis [--window history_2021_2023]
"""

from __future__ import annotations

import argparse
import math
from pathlib import Path

import pandas as pd
import psycopg

from mst_pipeline.env import REPO_ROOT, database_conninfo, load_env_file
from mst_pipeline.decision import attention_vs_move, volume_vs_move
from mst_pipeline.ml import WINDOWS, build_features, load_frame, sentiment_model_key

REPORT_DIR = REPO_ROOT / "reports"


def correlations(data: pd.DataFrame) -> pd.DataFrame:
    rows = []
    with_news = data[data["has_news"] > 0]
    for ticker, g in [("ALL (pooled)", with_news), *with_news.groupby("ticker")]:
        n = len(g)
        same = g["avg_score"].corr(g["ret_0"], method="spearman") if n > 2 else float("nan")
        nxt = g["avg_score"].corr(g["target_return"], method="spearman") if n > 2 else float("nan")
        rows.append({"stock": ticker, "days_with_news": n, "rho_same_session": same, "rho_next_session": nxt,
                     # Rough 95 % band for rho = 0 (large-sample approximation).
                     "band_95": 1.96 / math.sqrt(n - 1) if n > 1 else float("nan")})
    return pd.DataFrame(rows)


def attention_correlations(data: pd.DataFrame) -> pd.DataFrame:
    """Spearman rho of Wikipedia attention with the size (absolute value) of the
    session's return, on all stock-days with attention data (news or not)."""
    rows = []
    usable = data.dropna(subset=["attention_ratio_same_day"])
    for ticker, g in [("ALL (pooled)", usable), *usable.groupby("ticker")]:
        n = len(g)
        abs_ret = g["ret_0"].abs()
        prior = g["log_attention_ratio"].where(g["log_attention_ratio"] != 0)
        rows.append({"stock": ticker, "stock_days": n,
                     "rho_same_day_abs_return": g["attention_ratio_same_day"].corr(abs_ret, method="spearman")
                     if n > 2 else float("nan"),
                     "rho_prior_days_abs_return": prior.corr(abs_ret, method="spearman") if n > 2 else float("nan"),
                     "rho_same_day_news_count": g["attention_ratio_same_day"].corr(g["news_count"], method="spearman")
                     if n > 2 else float("nan"),
                     "band_95": 1.96 / math.sqrt(n - 1) if n > 1 else float("nan")})
    return pd.DataFrame(rows)


def article_counts(conn, model_key: int, first: str, last: str) -> pd.DataFrame:
    cur = conn.execute(
        """SELECT src.source_code, s.ticker, count(*) AS articles, round(avg(f.sentiment_score), 3) AS avg_score
             FROM dwh.fact_news_sentiment f
             JOIN dwh.dim_source src USING (source_key) JOIN dwh.dim_stock s USING (stock_key)
             JOIN dwh.dim_date d USING (date_key)
            WHERE f.model_key = %s AND d.full_date BETWEEN %s AND %s
            GROUP BY 1, 2 ORDER BY 1, 2""", (model_key, first, last))
    return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])


def _md(frame: pd.DataFrame) -> str:
    if frame.empty:
        return "_no rows_"
    cols = list(frame.columns)
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for row in frame.itertuples(index=False):
        lines.append("| " + " | ".join(f"{v:.3f}" if isinstance(v, float) else str(v) for v in row) + " |")
    return "\n".join(lines)


def run(conninfo: str, window: str, variant: str = "title", out_dir: Path = REPORT_DIR) -> Path:
    first, last, *_ = WINDOWS[window]
    with psycopg.connect(conninfo) as conn:
        model_key = sentiment_model_key(conn, variant)
        data = build_features(load_frame(conn, model_key))
        counts = article_counts(conn, model_key, first, last)
    data = data[(data["full_date"] >= first) & (data["full_date"] <= last)]
    corr = correlations(data)
    moves = volume_vs_move(data)
    attention_corr = attention_correlations(data)
    attention_moves = attention_vs_move(data)
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"association_{window}.md"
    path.write_text(
        f"# Sentiment vs returns, {window}\n\n"
        f"Sentiment model variant `{variant}`. Spearman rank correlation on stock-days with at least one "
        f"relevant article. |rho| below `band_95` is indistinguishable from zero at roughly 95 %. "
        f"Association only, not causation.\n\n"
        f"## Correlations\n\n{_md(corr)}\n\n"
        f"## News volume vs size of the move\n\nMean absolute return (%) by news volume relative to each "
        f"stock's own trailing 20-session average (earlier sessions only). Bucket 0 = no news; 1-5 = "
        f"quintiles of days with news.\n\n{_md(moves)}\n\n"
        f"## Wikipedia attention vs size of the move\n\nSpearman rho of attention with the absolute return of "
        f"the session. `same_day` = views on the session's UTC day relative to the previous 60 days; that day "
        f"ends after the close, so views can be a reaction to the move. `prior_days` = views on the UTC days "
        f"before the session relative to the previous 20 sessions, known before the open. "
        f"`news_count` shows whether attention and news volume move together. Association only.\n\n"
        f"{_md(attention_corr)}\n\nMean absolute return (%) by attention quintile.\n\n"
        f"{_md(attention_moves)}\n\n## Articles per source and stock\n\n{_md(counts)}\n",
        encoding="utf-8")
    print(path.read_text(encoding="utf-8"))
    return path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--window", default="history_2021_2023", choices=list(WINDOWS))
    parser.add_argument("--variant", default="title")
    args = parser.parse_args()
    load_env_file()
    run(database_conninfo(), args.window, args.variant)


if __name__ == "__main__":
    main()
