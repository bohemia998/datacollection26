# AniList Data Pipeline

Final project for the Data Collection & Preparation course (KBTU).

Team: Mubarakova Danelya, Imangali Kaisar, Kairzhanova Tomiris, Tursunbekov Mukhit

In this project we scrape anime data from anilist.co, clean it, save it to a SQLite database and run everything every day with Apache Airflow.

## Website

We chose [AniList](https://anilist.co), a website where people track and rate anime.

The site is built with Vue.js, so the page you get from the server is almost empty. All anime cards are added by JavaScript after the page loads, and the search page uses infinite scroll (new cards appear only when you scroll down). Because of this we can't use requests + BeautifulSoup, so we use Playwright with a real Chromium browser.

We take titles from the Popular anime page (`/search/anime/popular`) and then open the page of each anime to get the details.

For every anime we collect: titles (English, Romaji, Japanese), format, number of episodes, episode length, status, start and end date, season and year, average and mean score, popularity, favorites, studios, source, genres, tags and description.

Note: AniList limits its API to about 30 requests per minute, so the scraper waits 2.5 to 4 seconds between pages. Scraping 240 titles takes around 15 to 20 minutes.

## Project structure

```
anilist-pipeline/
├── README.md
├── requirements.txt
├── airflow_dag.py          Airflow DAG
├── docker-compose.yaml     runs Airflow in Docker
├── docker/Dockerfile       Airflow image with Playwright and Chromium
├── sql/schema.sql          table creation script
├── src/
│   ├── config.py           paths and settings
│   ├── scraper.py          scraping with Playwright
│   ├── cleaner.py          cleaning with pandas
│   ├── loader.py           saving to SQLite and checking the data
│   ├── analysis.py         charts from the database
│   └── run_pipeline.py     runs all steps once without Airflow
├── tests/
│   ├── test_cleaner.py     tests for the cleaning functions
│   └── test_loader.py      tests for loading into SQLite
├── data/
│   ├── raw/                raw JSON from the scraper
│   ├── processed/          clean CSV
│   └── output.db           SQLite database
├── reports/                charts, summary and cleaning_report.json
└── logs/successful_run/    logs of a successful DAG run
```

## Installation

```bash
python -m venv .venv
source .venv/bin/activate        # on Windows: .venv\Scripts\activate
pip install -r requirements.txt
playwright install chromium
```

## How to run scraping

Run the commands from the project folder.

All steps at once:

```bash
python -m src.run_pipeline
```

Or step by step:

```bash
python -m src.scraper --output data/raw/anime_raw.json --target 240
python -m src.cleaner --input data/raw/anime_raw.json --output data/processed/anime_clean.csv
python -m src.loader --input data/processed/anime_clean.csv --db data/output.db
python -m src.analysis --db data/output.db
```

To create only the empty tables:

```bash
sqlite3 data/output.db < sql/schema.sql
```

Settings can be changed with environment variables, for example `ANILIST_TARGET` (how many titles to scrape, default 240) or `ANILIST_HEADLESS=false` (shows the browser window).

## How to run Airflow

We run Airflow in Docker, so it works the same on Mac, Windows and Linux.

1. Start Docker Desktop.
2. In the project folder run:

   ```bash
   docker compose up --build
   ```

   The first build takes a few minutes.
3. Open http://localhost:8080 (no login needed).
4. Open the DAG `anilist_pipeline` and press Trigger.
5. Wait until all 5 tasks are green.

The `data/` and `logs/` folders are shared with the container, so `data/output.db` and the logs appear on your computer.

After a successful run we copy the logs into the repository:

```bash
cp -R "logs/dag_id=anilist_pipeline" logs/successful_run/
```

Without Docker (Linux, macOS or WSL, Python 3.10 to 3.13):

```bash
pip install "apache-airflow==3.1.8" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.1.8/constraints-3.12.txt"
export AIRFLOW_HOME=$(pwd)/airflow_home
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)
export ANILIST_PROJECT_DIR=$(pwd)
airflow standalone
```

### DAG

Tasks: `scrape_anilist`, `clean_data`, `load_to_sqlite`, `validate_db`, `analyze_results`.

- runs once a day (`@daily`), `catchup=False`
- only one run at a time (`max_active_runs=1`)
- 2 retries with 5 minutes between them
- every task writes what it did to the log (number of records, file names, cleaning report)
- `validate_db` checks that there are at least 200 rows, no duplicate ids and no empty titles, otherwise the task fails
- failure alert: if a task still fails after the retries, an ERROR line with the task, run and error goes to the task log and to `logs/failures.log`; every retry is logged as a warning

## Cleaning

- duplicates: removed by `anilist_id`, the latest version is kept
- numbers like "84%" or "1,234,567" are converted to integers
- "1 hour, 30 mins" is converted to 90 minutes
- dates like "Apr 7, 2013" are converted to 2013-04-07
- "Spring 2013" is split into season and year
- text is normalized (Unicode NFKC, extra spaces removed)
- categories are written the same way, for example "TV Short" becomes `TV_SHORT`
- if there is no English title we use the Romaji title
- missing format or status becomes `UNKNOWN`
- missing episodes or score stay empty (NULL), because putting 0 would make the averages wrong
- impossible values (score above 100, episodes 0 or less) become NULL
- movies use "Release Date" instead of "Start Date", both are mapped to `start_date`
- new columns: `is_finished` (1 if status is FINISHED) and `total_minutes` (episodes x episode length, NULL if unknown)
- producers and synonyms are cleaned and saved as separate lists
- cleaning report: `reports/cleaning_report.json` (and a copy next to every clean CSV) shows how many duplicates were removed, how many values could not be parsed, how many invalid values became NULL, and the NULL count of every column

## Database

The schema is in `sql/schema.sql`. Tables:

- `anime`: one row per anime, `anilist_id` is the primary key
- `genres` and `anime_genres`: genres of each anime (many to many)
- `anime_history`: popularity and scores of each anime for every day the DAG runs
- `tags` and `anime_tags`: tags of each anime (many to many)
- `producers` and `anime_producers`: producers of each anime (many to many)
- `anime_synonyms`: alternative titles, one row per synonym
- `pipeline_runs`: one row for every load

An older `output.db` is updated automatically: the loader adds the new columns (`is_finished`, `total_minutes`) with `ALTER TABLE` and creates the new tables.

Data is loaded with `INSERT ... ON CONFLICT DO UPDATE`, so running the DAG again does not create duplicates, it only updates the numbers.

## Extra features

1. Daily history. The `anime` table keeps the newest numbers, and `anime_history` saves a copy for each day. This way the daily DAG makes sense: after a few days we can see which anime grow faster. The `validate_db` log shows the titles that gained the most popularity since the previous day.
2. Analysis. The last task reads the database and saves up to 9 charts to `reports/`: top 10 genres, average score by format, anime by release year, score vs popularity, top studios, average score by source material, episodes vs popularity, top tags, and the biggest popularity gain between the last two daily snapshots (this one appears when the database has at least 2 days of history). It also writes `reports/summary.md` and `summary.json` with the main numbers.
3. Cleaning report. Every cleaning run saves `reports/cleaning_report.json` with the counts of all fixes.
4. Tests. Unit tests for the cleaning functions and the loader. Install pytest and run from the project folder:

   ```bash
   pip install -r requirements.txt
   python -m pytest -v
   ```

## Expected output

- `data/raw/anime_raw_<time>.json`, around 240 records
- `data/processed/anime_clean_<time>.csv`, at least 200 rows
- `data/output.db` with at least 200 rows in `anime`
- charts, `summary.md` and `cleaning_report.json` in `reports/`
- in Airflow all 5 tasks are green, the `validate_db` log ends with `VALIDATION PASSED`

Some queries to check the database:

```sql
SELECT COUNT(*) FROM anime;
SELECT format, COUNT(*), ROUND(AVG(average_score), 1) FROM anime GROUP BY format;
SELECT g.name, COUNT(*) FROM anime_genres JOIN genres g USING(genre_id) GROUP BY g.name ORDER BY 2 DESC LIMIT 10;
SELECT t.name, COUNT(*) FROM anime_tags JOIN tags t USING(tag_id) GROUP BY t.name ORDER BY 2 DESC LIMIT 10;
SELECT main_studio, COUNT(*), ROUND(AVG(average_score), 1) FROM anime GROUP BY main_studio ORDER BY 2 DESC LIMIT 10;
SELECT title, total_minutes FROM anime WHERE total_minutes IS NOT NULL ORDER BY total_minutes DESC LIMIT 5;
SELECT snapshot_date, COUNT(*) FROM anime_history GROUP BY snapshot_date;
SELECT * FROM pipeline_runs;
```

## Team

| Member | Part |
|---|---|
| Mubarakova Danelya | scraper (`src/scraper.py`) |
| Imangali Kaisar | cleaning (`src/cleaner.py`) |
| Kairzhanova Tomiris | database and loading (`sql/schema.sql`, `src/loader.py`) |
| Tursunbekov Mukhit | Airflow DAG, Docker and charts (`airflow_dag.py`, `src/analysis.py`) |

## Problems

- 0 records or timeouts: run with `ANILIST_HEADLESS=false` to watch the browser. Pages that failed are saved to `data/debug/`.
- `ModuleNotFoundError: src`: run the commands with `python -m` from the project folder.
- `Executable doesn't exist`: run `playwright install chromium`.
