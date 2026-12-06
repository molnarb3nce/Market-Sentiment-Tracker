"""Export a random sample of (article, company) pairs for manual relevance labelling.

Open item 1 of docs/phase1-requirements.md: measure the precision of relevance
rule v1. Writes reports/relevance_sample.csv with an empty `label_relevant`
column to fill in (1 = the article is about the company, 0 = it is not). The
sample is stratified by source and by the rule's decision, with a fixed seed so
it is reproducible for the same data.

Run from the pipeline folder:  python -m mst_pipeline.relevance_sample [--per-group 50]
"""

from __future__ import annotations

import argparse
import csv

import psycopg

from mst_pipeline.env import REPO_ROOT, database_conninfo, load_env_file

OUT = REPO_ROOT / "reports" / "relevance_sample.csv"


def sample(conn, per_group: int) -> list[tuple]:
    conn.execute("SELECT setseed(0.42)")
    return conn.execute(
        """SELECT source_code, is_relevant, article_id, ticker, is_provider_tagged, name_in_title, name_in_lead,
                  title, lead, ''
             FROM (SELECT n.source_code, c.is_relevant, n.article_id, c.ticker, c.is_provider_tagged,
                          c.name_in_title, c.name_in_lead, n.title,
                          left(coalesce(n.summary, n.body, ''), 300) AS lead,
                          row_number() OVER (PARTITION BY n.source_code, c.is_relevant ORDER BY random()) AS k
                     FROM stage.article_company c JOIN stage.news_article n USING (article_id)
                    WHERE n.duplicate_of_article_id IS NULL
                    ORDER BY n.article_id, c.ticker) s
            WHERE k <= %s
            ORDER BY source_code, is_relevant DESC, article_id, ticker""", (per_group,)).fetchall()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--per-group", type=int, default=50, help="pairs per source and rule decision")
    args = parser.parse_args()
    load_env_file()
    with psycopg.connect(database_conninfo()) as conn:
        rows = sample(conn, args.per_group)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with OUT.open("w", newline="", encoding="utf-8-sig") as fh:
        writer = csv.writer(fh)
        writer.writerow(["source_code", "rule_relevant", "article_id", "ticker", "provider_tagged", "name_in_title",
                         "name_in_lead", "title", "lead", "label_relevant"])
        writer.writerows(rows)
    print(f"wrote {len(rows)} pairs to {OUT}")


if __name__ == "__main__":
    main()
