"""Score news with FinBERT into stage.article_sentiment.

Scores each canonical (non-duplicate) article that has at least one relevant
company link and no score yet for this model, revision and text variant. The
score is per article, not per company: FinBERT reads the text, it does not know
which company the reader cares about. Multi-company articles therefore give the
same score to each company (documented limitation).

Output is an estimate from a model, not ground truth. All three class
probabilities are kept; sentiment_score = P(positive) - P(negative) is computed
by the database.

Text variants:
  title       the headline only (default). The one field every source has, so
              scores are comparable across sources.
  title_lead  headline + ". " + summary, or the first 500 characters of the body.

Work is committed in chunks, so an interrupted run resumes where it stopped.

Run from the pipeline folder:  python -m mst_pipeline.sentiment [--variant title] [--limit N]
"""

from __future__ import annotations

import argparse
import logging
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import ROUND_HALF_EVEN, Decimal

import psycopg

from mst_pipeline.env import database_conninfo, load_env_file
from mst_pipeline.run_log import RunCounts, finish_run, quarantine, start_run

log = logging.getLogger(__name__)

MODEL_ID = "ProsusAI/finbert"
# Pinned in Phase 0: the exact weights used, recorded with every score.
MODEL_REVISION = "0bc2ac10dda6929bcb1f77ccc43c7ec5c424f031"
TEXT_VARIANTS = ("title", "title_lead")
LEAD_CHARS = 500
MAX_TOKENS = 512
CHUNK = 256
LABELS = ("positive", "negative", "neutral")
EIGHT_PLACES = Decimal("0.00000001")


@dataclass(frozen=True)
class Scored:
    probs: dict[str, float]
    truncated: bool


class FinbertScorer:
    """The model boundary: texts in, class probabilities out. Tests pass a fake."""

    def __init__(self, model_id: str = MODEL_ID, revision: str = MODEL_REVISION, batch_size: int = 32):
        import torch
        from transformers import AutoModelForSequenceClassification, AutoTokenizer

        self._torch = torch
        self.tokenizer = AutoTokenizer.from_pretrained(model_id, revision=revision)
        self.model = AutoModelForSequenceClassification.from_pretrained(model_id, revision=revision)
        self.model.eval()
        self.batch_size = batch_size
        self.labels = [self.model.config.id2label[i].lower() for i in range(self.model.config.num_labels)]
        if sorted(self.labels) != sorted(LABELS):
            raise RuntimeError(f"unexpected model labels {self.labels}")

    def __call__(self, texts: list[str]) -> list[Scored]:
        out: list[Scored] = []
        for i in range(0, len(texts), self.batch_size):
            batch = texts[i:i + self.batch_size]
            lengths = [len(ids) for ids in self.tokenizer(batch, truncation=False)["input_ids"]]
            enc = self.tokenizer(batch, truncation=True, max_length=MAX_TOKENS, padding=True, return_tensors="pt")
            with self._torch.no_grad():
                probs = self._torch.softmax(self.model(**enc).logits, dim=-1).tolist()
            for p, n in zip(probs, lengths, strict=True):
                out.append(Scored(dict(zip(self.labels, p, strict=True)), n > MAX_TOKENS))
        return out


def input_text(variant: str, title: str, summary: str | None, body: str | None) -> str:
    title = " ".join((title or "").split())
    if variant == "title":
        return title
    if variant == "title_lead":
        lead = " ".join((summary or (body or "")[:LEAD_CHARS]).split())
        return f"{title}. {lead}" if lead else title
    raise ValueError(f"unknown text variant {variant!r}")


class InvalidScore(ValueError):
    pass


def to_row(probs: dict[str, float]) -> tuple[Decimal, Decimal, Decimal, str]:
    """Round to the stored precision and pick the label from the rounded values,
    so the stored label is always the stored argmax."""
    if set(probs) != set(LABELS):
        raise InvalidScore(f"expected classes {LABELS}, got {sorted(probs)}")
    values = []
    for label in LABELS:
        v = probs[label]
        if not isinstance(v, (int, float)) or not math.isfinite(v) or v < 0 or v > 1:
            raise InvalidScore(f"P({label}) = {v!r} is not a probability")
        values.append(Decimal(repr(float(v))).quantize(EIGHT_PLACES, rounding=ROUND_HALF_EVEN))
    if abs(sum(values) - 1) > Decimal("0.00001"):
        raise InvalidScore(f"probabilities sum to {sum(values)}")
    pos, neg, neu = values
    label = max(zip(values, LABELS, strict=True), key=lambda x: x[0])[1]  # ties resolve to the first in LABELS
    return pos, neg, neu, label


def pending(conn, variant: str, limit: int) -> list[tuple]:
    return conn.execute(
        """SELECT n.article_id, n.title, n.summary, n.body
             FROM stage.news_article n
            WHERE n.duplicate_of_article_id IS NULL
              AND EXISTS (SELECT 1 FROM stage.article_company c
                           WHERE c.article_id = n.article_id AND c.is_relevant)
              AND NOT EXISTS (SELECT 1 FROM stage.article_sentiment s
                               WHERE s.article_id = n.article_id AND s.model_id = %s
                                 AND s.model_revision = %s AND s.text_variant = %s)
              AND NOT EXISTS (SELECT 1 FROM etl.rejected_record r
                               WHERE r.target_table = 'stage.article_sentiment'
                                 AND r.source_ref = n.article_id::text || '|' || %s)
            ORDER BY n.article_id
            LIMIT %s""",
        (MODEL_ID, MODEL_REVISION, variant, variant, limit),
    ).fetchall()


def score_chunk(conn, run_id: int, variant: str, rows: list[tuple], scorer) -> RunCounts:
    counts = RunCounts(read=len(rows))
    texts = [input_text(variant, title, summary, body) for _, title, summary, body in rows]
    results = scorer(texts)
    if len(results) != len(texts):
        raise RuntimeError(f"scorer returned {len(results)} results for {len(texts)} texts")
    inferred_at = datetime.now(timezone.utc)
    for (article_id, *_), text, result in zip(rows, texts, results, strict=True):
        try:
            pos, neg, neu, label = to_row(result.probs)
        except InvalidScore as exc:
            quarantine(conn, run_id, "stage.article_sentiment", "finbert", f"{article_id}|{variant}",
                       "invalid_probabilities", str(exc), {"article_id": article_id, "text": text[:300]})
            counts.rejected += 1
            continue
        conn.execute(
            """INSERT INTO stage.article_sentiment
                   (article_id, model_id, model_revision, text_variant, p_positive, p_negative, p_neutral,
                    predicted_label, input_chars, was_truncated, inferred_at, run_id)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            (article_id, MODEL_ID, MODEL_REVISION, variant, pos, neg, neu, label, len(text),
             result.truncated, inferred_at, run_id),
        )
        counts.written += 1
    return counts


def run(conninfo: str, variant: str = "title", limit: int | None = None, scorer=None) -> str:
    if variant not in TEXT_VARIANTS:
        raise SystemExit(f"--variant must be one of {TEXT_VARIANTS}")
    run_id = start_run(conninfo, "news", "finbert_score", "finbert",
                       {"model_id": MODEL_ID, "model_revision": MODEL_REVISION, "text_variant": variant,
                        "limit": limit})
    total = RunCounts()
    try:
        with psycopg.connect(conninfo, autocommit=True) as conn:
            while limit is None or total.read < limit:
                size = CHUNK if limit is None else min(CHUNK, limit - total.read)
                rows = pending(conn, variant, size)
                if not rows:
                    break
                scorer = scorer or FinbertScorer()
                with conn.transaction():
                    c = score_chunk(conn, run_id, variant, rows, scorer)
                total.read += c.read
                total.written += c.written
                total.rejected += c.rejected
                log.info("scored %s articles so far", total.written)
    except Exception as exc:
        finish_run(conninfo, run_id, "failed", total, f"{type(exc).__name__}: {exc}")
        raise
    status = "partial" if total.rejected else "succeeded"
    error = f"{total.rejected} scores quarantined in etl.rejected_record" if total.rejected else None
    finish_run(conninfo, run_id, status, total, error)
    log.info("run %s %s: read %s, written %s, rejected %s", run_id, status, total.read, total.written,
             total.rejected)
    return status


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--variant", default="title", choices=TEXT_VARIANTS)
    parser.add_argument("--limit", type=int, help="score at most this many articles")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    load_env_file()
    status = run(database_conninfo(), args.variant, args.limit)
    raise SystemExit(0 if status == "succeeded" else 1)


if __name__ == "__main__":
    main()
