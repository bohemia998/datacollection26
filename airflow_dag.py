"""Airflow DAG for the AniList pipeline.

Tasks in order: scrape_anilist, clean_data, load_to_sqlite, validate_db, analyze_results.

* runs once a day (@daily), never more often
* catchup=False: no backfill of past days on first start
* max_active_runs=1: two runs never write to the database at the same time
* retries=2 with a 5 minute pause: a slow site or a network error does not
  fail the run immediately
* every step logs what it did (counts, files, cleaning report, validation)
* file names contain the run timestamp, so every run keeps its own raw and
  clean files; each task passes its output path to the next one via XCom
"""
import logging
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG

try:  # Airflow 3
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2
    from airflow.operators.python import PythonOperator

PROJECT_DIR = os.getenv("ANILIST_PROJECT_DIR", str(Path(__file__).resolve().parent))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

log = logging.getLogger("anilist_pipeline")


def scrape_task(**_):
    from src import scraper  # imported inside the task: keeps DAG parsing fast
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    output_path = f"{PROJECT_DIR}/data/raw/anime_raw_{stamp}.json"
    log.info("START scrape, output file: %s", output_path)
    return scraper.scrape(output_path)


def clean_task(ti, **_):
    from src import cleaner
    raw_path = ti.xcom_pull(task_ids="scrape_anilist")
    output_path = raw_path.replace("/raw/anime_raw_", "/processed/anime_clean_").replace(".json", ".csv")
    log.info("START clean, input: %s, output: %s", raw_path, output_path)
    return cleaner.run(raw_path, output_path)


def load_task(ti, run_id, **_):
    from src import loader
    clean_path = ti.xcom_pull(task_ids="clean_data")
    log.info("START load, input: %s, database: %s", clean_path, loader.config.DB_PATH)
    return loader.load(clean_path, airflow_run_id=run_id)


def validate_task(**_):
    from src import loader
    return loader.validate()


def analyze_task(**_):
    from src import analysis
    return analysis.run()


default_args = {
    "owner": "anilist_team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=60),
}

with DAG(
    dag_id="anilist_pipeline",
    description="Scrape anilist.co with Playwright, clean with pandas, load into SQLite",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["scraping", "playwright", "sqlite", "final-project"],
) as dag:
    scrape = PythonOperator(
        task_id="scrape_anilist",
        python_callable=scrape_task,
    )
    clean = PythonOperator(
        task_id="clean_data",
        python_callable=clean_task,
    )
    load = PythonOperator(
        task_id="load_to_sqlite",
        python_callable=load_task,
    )
    validate = PythonOperator(
        task_id="validate_db",
        python_callable=validate_task,
    )
    analyze = PythonOperator(
        task_id="analyze_results",
        python_callable=analyze_task,
    )

    scrape >> clean >> load >> validate >> analyze
