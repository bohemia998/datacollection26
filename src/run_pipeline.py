"""Run all steps once (scrape, clean, load, validate, analyze) without Airflow.

    python -m src.run_pipeline
"""
import logging

from src import analysis, cleaner, config, loader, scraper

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    raw = scraper.scrape(config.RAW_DIR / "anime_raw.json")
    clean = cleaner.run(raw, config.PROCESSED_DIR / "anime_clean.csv")
    loader.load(clean)
    loader.validate()
    analysis.run()
