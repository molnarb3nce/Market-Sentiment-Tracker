"""Single entry point for schedulers (NiFi ExecuteStreamCommand) and manual runs.

  python -m mst_pipeline daily        prices -> alpaca -> attention -> sentiment -> dwh
  python -m mst_pipeline <step> ...   one step with its own options, e.g. `hf --max-files 2`

Exit code: 0 only when every step finished with status 'succeeded'; 1 when a
step finished 'partial' (data loaded, some records quarantined or a
data-quality error check failed); 2 when a step failed. NiFi routes on it.
"""

from __future__ import annotations

import importlib
import logging
import sys

from mst_pipeline.env import database_conninfo, load_env_file

STEPS = {
    "prices": "mst_pipeline.prices",
    "alpaca": "mst_pipeline.alpaca",
    "attention": "mst_pipeline.wikipedia",
    "hf": "mst_pipeline.hf_news",
    "sentiment": "mst_pipeline.sentiment",
    "dwh": "mst_pipeline.dwh",
    "ml": "mst_pipeline.ml",
    "analysis": "mst_pipeline.analysis",
    "relevance-sample": "mst_pipeline.relevance_sample",
}

log = logging.getLogger("mst_pipeline")


def daily() -> int:
    from mst_pipeline import alpaca, dwh, prices, sentiment, wikipedia

    conninfo = database_conninfo()
    worst = 0
    for name, step in [("prices", lambda: prices.run(conninfo, "2021-01-01", None)),
                       ("alpaca", lambda: alpaca.run(conninfo, None, None)),
                       ("attention", lambda: wikipedia.run(conninfo, None, None)),
                       ("sentiment", lambda: sentiment.run(conninfo)),
                       ("dwh", lambda: dwh.run(conninfo))]:
        try:
            status = step()
        except Exception:
            # Each step has already recorded the failure in etl.run; later steps still
            # run on the data that is there, and the exit code reports the failure.
            log.exception("step %s failed", name)
            worst = 2
            continue
        if status != "succeeded":
            worst = max(worst, 1)
        log.info("step %s: %s", name, status)
    return worst


def main() -> None:
    if len(sys.argv) < 2 or sys.argv[1] not in (*STEPS, "daily"):
        raise SystemExit(f"usage: python -m mst_pipeline {{daily|{'|'.join(STEPS)}}} [options]")
    step = sys.argv.pop(1)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    if step == "daily":
        load_env_file()
        raise SystemExit(daily())
    try:
        importlib.import_module(STEPS[step]).main()
    except Exception:
        log.exception("step %s failed", step)
        raise SystemExit(2) from None


if __name__ == "__main__":
    main()
