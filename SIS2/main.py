"""
End-to-end pipeline runner.

    API  ->  Kafka producer  ->  Kafka topic  ->  Kafka consumer  ->  Pandera validation
         ->  pandas/NumPy cleaning  ->  SQLite (loaded twice: idempotency)  ->  EDA  ->  verification

Usage
    python main.py                      # full pipeline (Kafka must be running)
    python main.py --skip-collect       # reuse data/raw_artworks.json instead of calling the API
    python main.py --records-per-era 100
    python main.py --from-stage validate   # re-run only the later stages
"""
from __future__ import annotations

import argparse
import sys
import time

from src import config

STAGES = ["collect", "produce", "consume", "validate", "clean", "load", "analyze", "verify"]
logger = None  # created in main() after the log file of the previous run is archived


def start_fresh_log() -> None:
    """Keep one log per full pipeline run: the previous log becomes pipeline_previous.log."""
    config.ensure_directories()
    current = config.LOGS_DIR / "pipeline.log"
    if current.exists():
        current.replace(config.LOGS_DIR / "pipeline_previous.log")


def run(args: argparse.Namespace) -> int:
    start_index = STAGES.index(args.from_stage)
    selected = STAGES[start_index:]
    if args.skip_collect and "collect" in selected:
        selected.remove("collect")
    logger.info("Pipeline started - stages: %s", " -> ".join(selected))
    timings: dict[str, float] = {}
    producer_summary: dict = {}

    def stage(name: str):
        logger.info("-" * 70)
        logger.info("STAGE: %s", name.upper())
        return time.perf_counter()

    try:
        if "collect" in selected:
            t = stage("collect")
            from src.api_client import collect
            collect(args.records_per_era)
            timings["collect"] = time.perf_counter() - t

        if "produce" in selected:
            t = stage("produce")
            from src.producer import produce
            producer_summary = produce()
            timings["produce"] = time.perf_counter() - t

        if "consume" in selected:
            t = stage("consume")
            from src.consumer import consume
            consume(
                expected=producer_summary.get("messages_published"),
                run_id=producer_summary.get("run_id"),
            )
            timings["consume"] = time.perf_counter() - t

        if "validate" in selected:
            t = stage("validate")
            from src.validator import validate
            validate()
            timings["validate"] = time.perf_counter() - t

        if "clean" in selected:
            t = stage("clean")
            from src.cleaner import clean
            clean()
            timings["clean"] = time.perf_counter() - t

        if "load" in selected:
            t = stage("load + idempotency test")
            from src.loader import run_idempotency_test, run_verification_queries
            run_idempotency_test()  # executes the loading stage twice
            run_verification_queries()
            timings["load"] = time.perf_counter() - t

        if "analyze" in selected:
            t = stage("analyze")
            from src.analysis import analyze
            analyze()
            timings["analyze"] = time.perf_counter() - t

        if "verify" in selected:
            t = stage("verify")
            from src.verify import verify
            result = verify()
            timings["verify"] = time.perf_counter() - t
            if not result["all_checks_passed"]:
                logger.warning("Some verification checks failed - see outputs/pipeline_verification.md")
    except Exception as exc:  # report any failure clearly and stop
        logger.exception("Pipeline FAILED: %s", exc)
        return 1

    logger.info("-" * 70)
    logger.info("Pipeline finished. Stage durations: %s",
                ", ".join(f"{k}={v:.1f}s" for k, v in timings.items()))
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the AIC Kafka + Pandera pipeline")
    parser.add_argument("--skip-collect", action="store_true",
                        help="do not call the API; reuse data/raw_artworks.json")
    parser.add_argument("--records-per-era", type=int, default=config.API_RECORDS_PER_ERA,
                        help="max paintings collected per era (default: %(default)s)")
    parser.add_argument("--from-stage", choices=STAGES, default="collect",
                        help="start the pipeline from this stage")
    args = parser.parse_args()
    global logger
    start_fresh_log()
    logger = config.get_logger("main")
    sys.exit(run(args))


if __name__ == "__main__":
    main()
